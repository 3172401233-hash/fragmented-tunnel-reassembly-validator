"""Per-flow reassembly state with generation fencing and a hard quota."""

from __future__ import annotations

from dataclasses import dataclass, field

from .config import ReassemblyConfig
from .message import MessageState, ReassemblyMessage
from .types import CanonicalFragment, DeliveredMessage, FlowId


class Drop:
    EPOCH_FENCED = "epoch_fenced"
    FLOW_QUOTA = "flow_quota_exceeded"
    STALE_GENERATION = "generation_outside_grace"
    MESSAGE_LIMIT = "flow_message_limit_exceeded"
    ALREADY_DELIVERED = "already_delivered"


@dataclass(slots=True)
class FlowReassembly:
    """All reassembly state belonging to one five-tuple flow."""

    flow: FlowId
    config: ReassemblyConfig
    created_at: float
    # generation -> epoch that most recently carried it. The active
    # generation's entry is the one whose epoch has no deactivation time.
    generation_epochs: dict[int, int] = field(default_factory=dict)
    # Every observed generation, with the epoch active for it.
    active_generation: int | None = None
    # epoch -> deactivation time; an active epoch is absent from this map.
    epoch_deactivated_at: dict[int, float] = field(default_factory=dict)
    # Epochs permanently fenced off by a rollback (no grace window).
    fenced_epochs: set[int] = field(default_factory=set)
    # Epochs that were active once and then retired. They can only be readded
    # through an explicit policy event, never via fragment bootstrap.
    retired_epochs: set[int] = field(default_factory=set)
    messages: dict[tuple[int, int], ReassemblyMessage] = field(default_factory=dict)
    # Tombstones for (message_id, generation) that have already been handed
    # off, so a late retransmission cannot resurrect a delivered message.
    delivered_keys: set[tuple[int, int]] = field(default_factory=set)
    buffered_bytes: int = 0
    counters: dict[str, int] = field(default_factory=dict)

    def _count(self, name: str) -> None:
        self.counters[name] = self.counters.get(name, 0) + 1

    def note_policy(self, generation: int, epoch: int, now: float) -> int:
        """Record a switch/rollback observed on this flow's direction."""
        purged_bytes = 0
        is_return = (
            generation in self.generation_epochs
            and self.generation_epochs[generation] != epoch
        )
        if is_return:
            # Rollback: the epoch that previously carried this generation can
            # never touch the fresh state, not even inside the grace window.
            retired_epoch = self.generation_epochs[generation]
            self.fenced_epochs.add(retired_epoch)
            # Close any open message still owned by the abandoned epoch so
            # new-epoch fragments cannot merge into stale rollback state.
            retired = [
                key
                for key, message in self.messages.items()
                if message.generation == generation and message.epoch == retired_epoch
            ]
            for key in retired:
                message = self.messages.pop(key)
                self.buffered_bytes -= message.buffered_bytes
                message.state = MessageState.EXPIRED
                self._count("rollback_purged")
                purged_bytes += message.buffered_bytes
        # Retire whatever epoch is currently live before installing the new
        # one. A rollback reuses the generation number but never the epoch.
        if self.active_generation is not None:
            retiring_epoch = self.generation_epochs[self.active_generation]
            if retiring_epoch != epoch:
                # Keep the original retirement time even if the event is
                # replayed; it must never be refreshed by later activity.
                self.epoch_deactivated_at.setdefault(retiring_epoch, now)
                self.retired_epochs.add(retiring_epoch)
                for message in self.messages.values():
                    if message.epoch == retiring_epoch:
                        message.epoch_retired_at = now
        self.generation_epochs[generation] = epoch
        self.active_generation = generation
        self.epoch_deactivated_at.pop(epoch, None)
        self.fenced_epochs.discard(epoch)
        self.retired_epochs.discard(epoch)
        return purged_bytes

    def _epoch_rejection(
        self, fragment: CanonicalFragment, now: float
    ) -> str | None:
        """Return a drop reason if the fragment's epoch is not admissible."""
        if fragment.epoch in self.fenced_epochs:
            return Drop.EPOCH_FENCED
        if fragment.epoch in self.retired_epochs:
            deactivated = self.epoch_deactivated_at[fragment.epoch]
            if now > deactivated + self.config.generation_grace_seconds:
                return Drop.STALE_GENERATION
            return None
        active_epoch = self.generation_epochs.get(fragment.generation)
        if active_epoch is None:
            if self.generation_epochs:
                # The generation is unknown while other policies are already
                # tracked: this is an unauthorised epoch, not a bootstrap.
                return Drop.EPOCH_FENCED
            # Bootstrap before any policy feed has arrived: trust and
            # register the first epoch observed on the flow.
            self.generation_epochs[fragment.generation] = fragment.epoch
            self.active_generation = fragment.generation
            return None
        if fragment.epoch == active_epoch:
            return None
        deactivated = self.epoch_deactivated_at.get(fragment.epoch)
        if deactivated is None:
            return Drop.EPOCH_FENCED
        if now > deactivated + self.config.generation_grace_seconds:
            return Drop.STALE_GENERATION
        return None

    def admit(
        self, fragment: CanonicalFragment, now: float
    ) -> tuple[ReassemblyMessage | None, str | None, bool]:
        """Validate and store a fragment.

        Returns ``(message, drop_reason, completed)``. A non-``None`` drop
        reason means the fragment was rejected before any state changed.
        """
        rejection = self._epoch_rejection(fragment, now)
        if rejection is not None:
            self._count(rejection)
            return None, rejection, False

        key = (fragment.message_id, fragment.generation)
        if key in self.delivered_keys:
            self._count(Drop.ALREADY_DELIVERED)
            return None, Drop.ALREADY_DELIVERED, False
        message = self.messages.get(key)
        if message is None:
            if len(self.messages) >= self.config.per_flow_message_limit:
                self._count(Drop.MESSAGE_LIMIT)
                return None, Drop.MESSAGE_LIMIT, False
            message = ReassemblyMessage(
                flow=self.flow,
                message_id=fragment.message_id,
                generation=fragment.generation,
                epoch=fragment.epoch,
                created_at=now,
                last_activity=now,
                epoch_retired_at=self.epoch_deactivated_at.get(fragment.epoch),
            )
            self.messages[key] = message

        # Per-flow byte ceiling. Existing open messages may continue to fill
        # (a half-built message must finish), but a brand-new range that would
        # breach the quota is rejected rather than growing the flow unbounded.
        projected = self.buffered_bytes + fragment.length
        if projected > self.config.per_flow_byte_limit and message.buffered_bytes == 0:
            self._count(Drop.FLOW_QUOTA)
            return None, Drop.FLOW_QUOTA, False

        added, completed = message.accept(fragment)
        self.buffered_bytes += added
        if completed:
            self._count("completed")
        return message, None, completed

    def release(self, message: ReassemblyMessage) -> DeliveredMessage:
        delivered = message.deliver()
        self.buffered_bytes -= message.buffered_bytes
        key = (message.message_id, message.generation)
        del self.messages[key]
        self.delivered_keys.add(key)
        self._count("delivered")
        return delivered

    def reap_expired(self, now: float) -> int:
        """Drop messages that exceeded the TTL; return bytes reclaimed.

        Messages still inside a generation grace window are preserved so a
        legitimate in-flight tail is not reaped before it can legally arrive.
        """
        dead = [
            key
            for key, message in self.messages.items()
            if self._is_reapable(message, now)
        ]
        reclaimed = 0
        for key in dead:
            message = self.messages.pop(key)
            reclaimed += message.buffered_bytes
            message.state = MessageState.EXPIRED
            self._count("expired")
        self.buffered_bytes -= reclaimed
        return reclaimed

    def _is_reapable(self, message, now: float) -> bool:
        if message.epoch_retired_at is not None:
            # Retired epochs get an absolute grace deadline, unaffected by
            # late fragments refreshing last_activity.
            grace_deadline = (
                message.epoch_retired_at + self.config.generation_grace_seconds
            )
            return now > grace_deadline
        return message.is_expired(now, self.config.message_ttl_seconds)

    def evict_oldest(self) -> int:
        """Force-evict the oldest open message to make room under pressure."""
        if not self.messages:
            return 0
        oldest_key = min(self.messages, key=lambda k: self.messages[k].created_at)
        message = self.messages.pop(oldest_key)
        reclaimed = message.buffered_bytes
        self.buffered_bytes -= reclaimed
        message.state = MessageState.EXPIRED
        self._count("evicted")
        return reclaimed
