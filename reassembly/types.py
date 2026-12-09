"""Canonical value objects shared by the reassembly pipeline.

A tunnel packet may arrive in several encapsulation shapes (plain fragment,
or a large fragment that an intermediate node split again). Every shape is
normalised into a :class:`CanonicalFragment` *before* it touches the
reassembly state, so the engine itself only ever sees one representation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from enum import auto


class Encapsulation(Enum):
    """How the fragment was wrapped on the wire.

    The value is retained for observability but never participates in
    reassembly identity: the same byte range must be treated identically no
    matter which encapsulation carried it.
    """

    NATIVE = auto()
    SUBSPLIT = auto()


@dataclass(frozen=True, slots=True)
class FlowId:
    """Full flow identity.

    Using the complete five-tuple (plus tunnel id) instead of a hash bucket
    means colliding hash values never share a reassembly context, which is
    the structural guarantee against cross-flow byte pollution.
    """

    tunnel_id: int
    src_ip: str
    dst_ip: str
    src_port: int
    dst_port: int
    protocol: int

    def key(self) -> tuple:
        return (
            self.tunnel_id,
            self.src_ip,
            self.dst_ip,
            self.src_port,
            self.dst_port,
            self.protocol,
        )


@dataclass(frozen=True, slots=True)
class ReassemblyKey:
    """Identity of one reassembly unit.

    The policy generation is part of the key: fragments belonging to
    different generations can never be merged into the same message, so a
    single message is always reassembled under exactly one generation.
    """

    flow: FlowId
    message_id: int
    generation: int

    def key(self) -> tuple:
        return (self.flow.key(), self.message_id, self.generation)


@dataclass(frozen=True, slots=True)
class CanonicalFragment:
    """A byte-range fragment expressed against the original message.

    ``offset`` / ``length`` address the *inner* payload coordinate space,
    which is why re-split fragments reconcile cleanly with native ones.
    ``epoch`` is the policy fencing token described in
    :mod:`reassembly.policy`; ``encap`` is diagnostic only.
    """

    flow: FlowId
    message_id: int
    generation: int
    epoch: int
    offset: int
    payload: bytes
    is_last: bool = False
    encapsulation: Encapsulation = Encapsulation.NATIVE
    received_at: float = 0.0
    # Provenance chain for sub-split fragments (outer fragment ids). Useful
    # when tracing why two encapsulations cover the same range.
    ancestry: tuple[int, ...] = field(default_factory=tuple)

    @property
    def length(self) -> int:
        return len(self.payload)

    @property
    def end(self) -> int:
        return self.offset + len(self.payload)

    @property
    def reassembly_key(self) -> ReassemblyKey:
        return ReassemblyKey(self.flow, self.message_id, self.generation)


@dataclass(frozen=True, slots=True)
class DeliveredMessage:
    """A fully reassembled, generation-consistent payload."""

    flow: FlowId
    message_id: int
    generation: int
    epoch: int
    payload: bytes
    fragment_count: int
    # Every overlap conflict observed while building the message.
    conflicts: tuple[tuple[int, bytes, bytes], ...]

