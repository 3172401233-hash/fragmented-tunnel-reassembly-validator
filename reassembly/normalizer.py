"""Normalise every wire encapsulation into canonical inner-coordinate fragments.

An intermediate node is allowed to split an already-large fragment again.
Such a *sub-split* packet carries the outer fragment's base offset plus a
relative offset inside that fragment. Flattening it here means the rest of
the engine never has to know encapsulations exist: native and sub-split
pieces covering the same inner range become identical canonical fragments.
"""

from __future__ import annotations

from dataclasses import dataclass

from .types import CanonicalFragment, Encapsulation, FlowId


@dataclass(frozen=True, slots=True)
class WirePacket:
    """A packet as observed on the wire, before normalisation."""

    flow: FlowId
    message_id: int
    generation: int
    epoch: int
    inner_offset: int
    payload: bytes
    is_last: bool
    received_at: float
    # Non-empty only for packets produced by re-splitting an outer fragment.
    outer_fragment_id: int | None = None
    # Relative offset within the outer fragment.
    relative_offset: int = 0


def normalize(packet: WirePacket) -> CanonicalFragment:
    """Map one wire packet to its canonical inner-coordinate fragment."""
    if packet.relative_offset < 0:
        raise ValueError("relative_offset must be non-negative")

    absolute_offset = packet.inner_offset + packet.relative_offset
    encapsulation = (
        Encapsulation.SUBSPLIT
        if packet.outer_fragment_id is not None
        else Encapsulation.NATIVE
    )
    ancestry = (
        (packet.outer_fragment_id,)
        if packet.outer_fragment_id is not None
        else ()
    )
    return CanonicalFragment(
        flow=packet.flow,
        message_id=packet.message_id,
        generation=packet.generation,
        epoch=packet.epoch,
        offset=absolute_offset,
        payload=packet.payload,
        is_last=packet.is_last,
        encapsulation=encapsulation,
        received_at=packet.received_at,
        ancestry=ancestry,
    )


def normalize_all(packets: list[WirePacket]) -> list[CanonicalFragment]:
    return [normalize(packet) for packet in packets]
