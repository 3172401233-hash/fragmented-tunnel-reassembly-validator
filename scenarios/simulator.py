"""Deterministic adversarial traffic simulator.

The generator reproduces every hazard named in the task brief on top of the
real engine, rather than mocking them away:

* batched policy updates and rollbacks, with different generations live in
  the two tunnel directions at the same time;
* an intermediate node that re-splits large fragments, so the same data
  arrives interleaved in native and sub-split encapsulations;
* flows engineered to share a stream-hash bucket (they still keep distinct
  five-tuples, which the engine must rely on);
* overlapping fragments and delayed retransmissions;
* a pathological flow that never completes a message and tries to fill every
  reassembly buffer.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field, replace

from reassembly.config import ManualClock, ReassemblyConfig
from reassembly.engine import ReassemblyEngine
from reassembly.normalizer import WirePacket
from reassembly.policy import Direction, PolicyController
from reassembly.types import FlowId


def make_flow(
    flow_index: int, *, tunnel_id: int = 1, hash_bucket: int = 0
) -> FlowId:
    # Distinct five-tuples that a naive hash-based table could map to one
    # bucket; the engine keys on the tuple, never on this bucket.
    return FlowId(
        tunnel_id=tunnel_id,
        src_ip=f"10.0.{hash_bucket}.{flow_index & 0xFF}",
        dst_ip=f"10.1.{hash_bucket}.{(flow_index >> 8) & 0xFF}",
        src_port=1000 + flow_index,
        dst_port=2000 + (flow_index % 7),
        protocol=6,
    )


def fragment_payload(
    payload: bytes, fragment_size: int
) -> list[tuple[int, bytes]]:
    return [
        (offset, payload[offset : offset + fragment_size])
        for offset in range(0, len(payload), fragment_size)
    ]


@dataclass
class FlowTraffic:
    flow: FlowId
    message_payloads: list[bytes]
    direction: Direction
    # Optional map message_id -> alternate fragment size used by the sender.
    fragment_sizes: dict[int, int] = field(default_factory=dict)
    default_fragment_size: int = 512


class TraceSimulator:
    """Drives the engine through a scripted, reproducible sequence."""

    def __init__(
        self,
        config: ReassemblyConfig | None = None,
        seed: int = 1234,
    ) -> None:
        self.clock = ManualClock()
        self.config = config or ReassemblyConfig()
        self.engine = ReassemblyEngine(self.config, self.clock)
        self.rng = random.Random(seed)
        self.policies = {
            Direction.FORWARD: PolicyController(Direction.FORWARD, self.clock),
            Direction.REVERSE: PolicyController(Direction.REVERSE, self.clock),
        }
        # message ids are unique per flow.
        self._next_message = {}

    # ------------------------------------------------------------------
    # Policy events
    # ------------------------------------------------------------------
    def switch(self, direction: Direction, generation: int, flows: list[FlowId]):
        policy = self.policies[direction].switch(generation)
        for flow in flows:
            self.engine.note_policy(flow, policy.generation, policy.epoch)
        return policy

    def rollback(self, direction: Direction, generation: int, flows: list[FlowId]):
        policy = self.policies[direction].rollback(generation)
        for flow in flows:
            self.engine.note_policy(flow, policy.generation, policy.epoch)
        return policy

    # ------------------------------------------------------------------
    # Message generation
    # ------------------------------------------------------------------
    def _message_id(self, flow: FlowId) -> int:
        key = flow.key()
        value = self._next_message.get(key, 0)
        self._next_message[key] = value + 1
        return value

    def make_packets(
        self,
        flow: FlowId,
        payload: bytes,
        *,
        generation: int,
        epoch: int,
        fragment_size: int,
        subsplit: bool = False,
    ) -> list[WirePacket]:
        message_id = self._message_id(flow)
        pieces = fragment_payload(payload, fragment_size)
        packets: list[WirePacket] = []
        last_index = len(pieces) - 1
        for index, (offset, piece) in enumerate(pieces):
            is_last = index == last_index
            if subsplit and len(piece) > 1:
                # An intermediate node cuts the fragment in half again.
                mid = len(piece) // 2
                outer_id = 10_000 + offset
                packets.append(
                    WirePacket(
                        flow, message_id, generation, epoch, offset,
                        piece[:mid], False, self.clock.now(),
                        outer_fragment_id=outer_id, relative_offset=0,
                    )
                )
                packets.append(
                    WirePacket(
                        flow, message_id, generation, epoch, offset,
                        piece[mid:], is_last, self.clock.now(),
                        outer_fragment_id=outer_id, relative_offset=mid,
                    )
                )
            else:
                packets.append(
                    WirePacket(
                        flow, message_id, generation, epoch, offset,
                        piece, is_last, self.clock.now(),
                    )
                )
        return packets

    def send(
        self,
        flow: FlowId,
        payload: bytes,
        *,
        direction: Direction = Direction.FORWARD,
        fragment_size: int | None = None,
        subsplit: bool = False,
        reorder: bool = False,
        retransmit: int = 0,
        overlapping_extra: int = 0,
    ):
        policy = self.policies[direction].current
        size = fragment_size or 512
        packets = self.make_packets(
            flow,
            payload,
            generation=policy.generation,
            epoch=policy.epoch,
            fragment_size=size,
            subsplit=subsplit,
        )
        if reorder:
            self.rng.shuffle(packets)

        results = []
        for packet in packets:
            results.append(self.engine.ingest(_normalize(packet)))

        # Delayed retransmissions: identical canonical fragments repeated.
        for _ in range(retransmit):
            self.clock.advance(0.05)
            for packet in packets[: max(1, len(packets) // 3)]:
                delayed = replace(packet, received_at=self.clock.now())
                results.append(self.engine.ingest(_normalize(delayed)))

        # Overlapping fragments: re-send an interior range with a different
        # packetization but the same bytes.
        for offset in range(0, max(0, len(payload) - size), size)[
            :overlapping_extra
        ]:
            overlap_len = min(size // 2, len(payload) - offset)
            overlap = WirePacket(
                flow,
                packets[0].message_id,
                policy.generation,
                policy.epoch,
                offset,
                payload[offset : offset + overlap_len],
                False,
                self.clock.now(),
            )
            results.append(self.engine.ingest(_normalize(overlap)))

        return results

    # ------------------------------------------------------------------
    # Pathological load
    # ------------------------------------------------------------------
    def flood_incomplete(
        self,
        flow: FlowId,
        *,
        direction: Direction = Direction.FORWARD,
        total_bytes: int,
        fragment_size: int = 256,
    ) -> int:
        """Stream never-completed fragments from one abusive flow.

        No terminal fragment is ever sent, so the flow cannot deliver and
        attempts to consume as much buffer as its quotas allow.
        """
        policy = self.policies[direction].current
        message_id = self._message_id(flow)
        sent = 0
        offset = 0
        dropped = 0
        while sent < total_bytes:
            piece = bytes((self.rng.randrange(256),)) * fragment_size
            packet = WirePacket(
                flow, message_id, policy.generation, policy.epoch,
                offset, piece, False, self.clock.now(),
            )
            result = self.engine.ingest(_normalize(packet))
            if not result.accepted:
                dropped += 1
            sent += fragment_size
            offset += fragment_size
        return dropped

    def advance(self, seconds: float) -> None:
        self.clock.advance(seconds)
        self.engine.force_sweep()


def _normalize(packet: WirePacket):
    from reassembly.normalizer import normalize

    return normalize(packet)
