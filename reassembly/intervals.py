"""Deterministic byte-range reconciliation.

The reassembly state for one message is a list of disjoint, non-adjacent
``[start, end)`` intervals stored in ascending order. Inserting a fragment
splits the new range against existing coverage:

* already-covered bytes are never overwritten (position-stable
  first-writer-wins), but any byte-value mismatch is recorded as a conflict;
* genuinely new bytes are appended;
* the final ordering depends only on ``offset``, never on arrival order.

Because content is a pure function of the *set* of accepted fragments, the
same overlapping fragment set always yields the same bytes and the same
conflict list, even under retransmission and re-ordering.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class IntervalMap:
    """Disjoint intervals backed by parallel lists for cache locality."""

    starts: list[int]
    ends: list[int]
    chunks: list[bytes]

    @classmethod
    def empty(cls) -> "IntervalMap":
        return cls(starts=[], ends=[], chunks=[])

    def covered_length(self) -> int:
        return sum(self.ends[i] - self.starts[i] for i in range(len(self.starts)))

    def is_contiguous(self) -> bool:
        """True when coverage is exactly ``[0, total)`` with no holes."""
        if not self.starts:
            return False
        if self.starts[0] != 0:
            return False
        for i in range(1, len(self.starts)):
            if self.starts[i] != self.ends[i - 1]:
                return False
        return True

    def contiguous_bytes(self) -> bytes:
        assert self.is_contiguous(), "contiguous_bytes called with gaps present"
        return b"".join(self.chunks)

    def _mismatches(self, offset: int, payload: bytes) -> list[tuple[int, bytes, bytes]]:
        """Return conflicts where this range overlaps existing content."""
        conflicts: list[tuple[int, bytes, bytes]] = []
        lo, hi = offset, offset + len(payload)
        for i in range(len(self.starts)):
            overlap_start = max(lo, self.starts[i])
            overlap_end = min(hi, self.ends[i])
            if overlap_start >= overlap_end:
                continue
            existing = self.chunks[i][
                overlap_start - self.starts[i] : overlap_end - self.starts[i]
            ]
            incoming = payload[overlap_start - lo : overlap_end - lo]
            if existing != incoming:
                conflicts.append((overlap_start, existing, incoming))
        return conflicts

    def insert(
        self, offset: int, payload: bytes
    ) -> tuple[int, list[tuple[int, bytes, bytes]]]:
        """Insert a range, returning ``(new_bytes_added, conflicts)``.

        Existing bytes are immutable. New bytes are inserted in offset order
        so the resulting structure is independent of arrival order.
        """
        if offset < 0:
            raise ValueError("fragment offset must be non-negative")
        if not payload:
            return 0, []

        conflicts = self._mismatches(offset, payload)
        added = 0
        cursor = offset
        remaining = payload

        # Walk existing intervals; split the incoming range around them.
        i = 0
        new_starts: list[int] = []
        new_ends: list[int] = []
        new_chunks: list[bytes] = []

        while i < len(self.starts) and cursor < offset + len(payload):
            start, end = self.starts[i], self.ends[i]
            if end <= cursor:
                # Existing interval fully before the remaining cursor.
                new_starts.append(start)
                new_ends.append(end)
                new_chunks.append(self.chunks[i])
                i += 1
                continue
            if start > cursor:
                # A gap before the next interval: emit fresh bytes.
                piece_end = min(start, offset + len(payload))
                piece_len = piece_end - cursor
                new_starts.append(cursor)
                new_ends.append(piece_end)
                new_chunks.append(remaining[:piece_len])
                remaining = remaining[piece_len:]
                cursor = piece_end
                added += piece_len
                continue
            # Overlapping region: keep the existing bytes, skip the incoming
            # bytes that cover the same positions.
            skip = min(end, offset + len(payload)) - cursor
            remaining = remaining[skip:]
            cursor += skip
            new_starts.append(start)
            new_ends.append(end)
            new_chunks.append(self.chunks[i])
            i += 1

        # Trailing new bytes after the last existing interval.
        if cursor < offset + len(payload):
            piece_len = (offset + len(payload)) - cursor
            new_starts.append(cursor)
            new_ends.append(cursor + piece_len)
            new_chunks.append(remaining[:piece_len])
            added += piece_len

        # Any intervals strictly beyond the inserted range.
        while i < len(self.starts):
            new_starts.append(self.starts[i])
            new_ends.append(self.ends[i])
            new_chunks.append(self.chunks[i])
            i += 1

        self.starts = new_starts
        self.ends = new_ends
        self.chunks = new_chunks
        return added, conflicts
