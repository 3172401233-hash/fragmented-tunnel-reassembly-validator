"""A single (flow, message, generation) reassembly unit."""

from __future__ import annotations

from dataclasses import dataclass, field

from .intervals import IntervalMap
from .types import CanonicalFragment, DeliveredMessage, FlowId


class MessageState:
    OPEN = "open"
    COMPLETE = "complete"
    DELIVERED = "delivered"
    EXPIRED = "expired"


@dataclass(slots=True)
class ReassemblyMessage:
    """Holds the mutable state needed to rebuild one inner message.

    The object never mixes generations: it is keyed by a
    :class:`~reassembly.types.ReassemblyKey` that already pins the generation,
    and the engine never routes two generations into the same instance.
    """

    flow: FlowId
    message_id: int
    generation: int
    epoch: int
    created_at: float
    last_activity: float
    # When the message's epoch was retired by a policy switch (None while
    # the epoch stays active). Drives the absolute grace-window deadline.
    epoch_retired_at: float | None = None
    coverage: IntervalMap = field(default_factory=IntervalMap.empty)
    declared_length: int | None = None
    state: str = MessageState.OPEN
    fragment_count: int = 0
    # Deduplicate identical (offset, length) receipts so a pure retransmit
    # does not inflate fragment_count or the conflict list.
    _seen_ranges: set[tuple[int, int]] = field(default_factory=set)
    _conflicts: list[tuple[int, bytes, bytes]] = field(default_factory=list)

    @property
    def flow_key(self) -> tuple:
        return self.flow.key()

    @property
    def buffered_bytes(self) -> int:
        return self.coverage.covered_length()

    def is_expired(self, now: float, ttl: float) -> bool:
        return now - self.last_activity > ttl

    def accept(
        self, fragment: CanonicalFragment
    ) -> tuple[int, bool]:
        """Apply a fragment.

        Returns ``(new_bytes, completed)``. ``new_bytes`` is zero for a pure
        duplicate / retransmission. Completion is evaluated atomically so a
        message can never be delivered partially.
        """
        if self.state != MessageState.OPEN:
            return 0, False

        if fragment.is_last:
            # The terminal fragment authoritatively fixes the message size.
            terminal_length = fragment.end
            if self.declared_length is not None:
                if self.declared_length != terminal_length:
                    # Two disagreeing terminal fragments: keep the first
                    # declaration (deterministic) and flag a conflict.
                    self._conflicts.append(
                        (
                            fragment.offset,
                            str(self.declared_length).encode(),
                            str(terminal_length).encode(),
                        )
                    )
            else:
                self.declared_length = terminal_length

        range_id = (fragment.offset, fragment.length)
        is_duplicate = range_id in self._seen_ranges
        if not is_duplicate:
            self._seen_ranges.add(range_id)
            self.fragment_count += 1

        added, conflicts = self.coverage.insert(fragment.offset, fragment.payload)
        # Conflicts are recorded in a position-sorted, de-duplicated manner so
        # the final list is stable regardless of arrival order.
        for conflict in conflicts:
            if conflict not in self._conflicts:
                self._conflicts.append(conflict)
        self._conflicts.sort(key=lambda item: item[0])

        self.last_activity = fragment.received_at

        completed = self._evaluate_completion()
        if completed:
            self.state = MessageState.COMPLETE
        return added, completed

    def _evaluate_completion(self) -> bool:
        if self.declared_length is None:
            return False
        if not self.coverage.is_contiguous():
            return False
        return self.coverage.covered_length() == self.declared_length

    def deliver(self) -> DeliveredMessage:
        if self.state != MessageState.COMPLETE:
            raise InvalidDelivery("cannot deliver a message that is not complete")
        self.state = MessageState.DELIVERED
        return DeliveredMessage(
            flow=self.flow,
            message_id=self.message_id,
            generation=self.generation,
            epoch=self.epoch,
            payload=self.coverage.contiguous_bytes(),
            fragment_count=self.fragment_count,
            conflicts=tuple(self._conflicts),
        )


class InvalidDelivery(RuntimeError):
    """Raised when delivery is attempted without full, verified coverage."""
