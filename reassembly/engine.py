"""The global reassembly engine.

Responsibilities that span flows live here:

* the flow table is keyed by the full five-tuple (+ tunnel id), so flows whose
  stream hash collides still get independent state and can never exchange
  bytes;
* a global byte budget is enforced with *fair* reclaim: when the pool is full
  the engine reclaims memory from the flow that owns the fragment being
  rejected, never from unrelated healthy flows;
* completed messages are handed off through a delivery queue and are only
  marked delivered after the payload is fully and contiguously covered, so
  partial or speculative delivery is impossible;
* a periodic sweep expires dead messages, bounding how long an abnormal flow
  can hold buffers.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from .config import Clock, ReassemblyConfig
from .flow import Drop, FlowReassembly
from .types import CanonicalFragment, DeliveredMessage, FlowId


@dataclass(slots=True)
class ReassemblyResult:
    """Outcome of feeding one fragment to the engine."""

    accepted: bool
    delivered: DeliveredMessage | None = None
    drop_reason: str | None = None


@dataclass(slots=True)
class EngineStats:
    fragments_received: int = 0
    fragments_accepted: int = 0
    fragments_dropped: int = 0
    messages_delivered: int = 0
    bytes_delivered: int = 0
    drops_by_reason: dict[str, int] = field(default_factory=dict)

    def record_drop(self, reason: str) -> None:
        self.fragments_dropped += 1
        self.drops_by_reason[reason] = self.drops_by_reason.get(reason, 0) + 1


class ReassemblyEngine:
    def __init__(self, config: ReassemblyConfig, clock: Clock) -> None:
        self.config = config
        self.clock = clock
        self._flows: dict[tuple, FlowReassembly] = {}
        self._delivery: deque[DeliveredMessage] = deque()
        self._global_bytes = 0
        self._last_sweep = clock.now()
        self.stats = EngineStats()

    # ------------------------------------------------------------------
    # Flow management
    # ------------------------------------------------------------------
    @property
    def flow_count(self) -> int:
        return len(self._flows)

    @property
    def global_buffered_bytes(self) -> int:
        return self._global_bytes

    def flow_bytes(self, flow: FlowId) -> int:
        state = self._flows.get(flow.key())
        return state.buffered_bytes if state is not None else 0

    def _get_or_create_flow(self, flow: FlowId, now: float) -> FlowReassembly | None:
        state = self._flows.get(flow.key())
        if state is not None:
            return state
        if len(self._flows) >= self.config.global_flow_limit:
            return None
        state = FlowReassembly(
            flow=flow, config=self.config, created_at=now
        )
        self._flows[flow.key()] = state
        return state

    def note_policy(self, flow: FlowId, generation: int, epoch: int) -> None:
        """Forward a policy switch/rollback event to a flow's fence state."""
        now = self.clock.now()
        state = self._get_or_create_flow(flow, now)
        if state is not None:
            purged = state.note_policy(generation, epoch, now)
            self._global_bytes -= purged

    def _global_usage(self) -> int:
        """Authoritative global usage; used only for assertions and reclaims."""
        return sum(state.buffered_bytes for state in self._flows.values())

    def _reconcile_global_bytes(self) -> None:
        """Resync the cached global counter against per-flow authority."""
        self._global_bytes = self._global_usage()

    # ------------------------------------------------------------------
    # Fragment ingress
    # ------------------------------------------------------------------
    def ingest(self, fragment: CanonicalFragment) -> ReassemblyResult:
        self._maybe_sweep()
        now = self.clock.now()
        self.stats.fragments_received += 1

        state = self._get_or_create_flow(fragment.flow, now)
        if state is None:
            self.stats.record_drop(Drop.MESSAGE_LIMIT)
            return ReassemblyResult(False, drop_reason=Drop.MESSAGE_LIMIT)

        flow_bytes_before = state.buffered_bytes
        message, drop_reason, completed = state.admit(fragment, now)
        if drop_reason is not None:
            self.stats.record_drop(drop_reason)
            return ReassemblyResult(False, drop_reason=drop_reason)

        assert message is not None
        self._global_bytes += state.buffered_bytes - flow_bytes_before

        if self._global_bytes > self.config.global_byte_limit:
            # Fair reclaim: only the owning flow gives up memory, by expiring
            # its own oldest unfinished message. Healthy flows are untouched.
            self._reclaim_from(state)
            if message.state not in {"open", "complete"}:
                self.stats.record_drop(Drop.FLOW_QUOTA)
                return ReassemblyResult(False, drop_reason=Drop.FLOW_QUOTA)

        self.stats.fragments_accepted += 1
        delivered: DeliveredMessage | None = None
        if completed:
            before = state.buffered_bytes
            delivered = state.release(message)
            self._global_bytes -= before
            self._delivery.append(delivered)
            self.stats.messages_delivered += 1
            self.stats.bytes_delivered += len(delivered.payload)

        assert self._global_bytes >= 0
        return ReassemblyResult(True, delivered=delivered)

    def drain_deliveries(self) -> list[DeliveredMessage]:
        items = list(self._delivery)
        self._delivery.clear()
        return items

    # ------------------------------------------------------------------
    # Reclamation and reaping
    # ------------------------------------------------------------------
    def _reclaim_from(self, state: FlowReassembly) -> None:
        while self._global_bytes > self.config.global_byte_limit:
            reclaimed = state.evict_oldest()
            if reclaimed == 0:
                break
            self._global_bytes -= reclaimed

    def _maybe_sweep(self) -> None:
        now = self.clock.now()
        if now - self._last_sweep < self.config.sweep_interval_seconds:
            return
        self._last_sweep = now
        for state in list(self._flows.values()):
            before = state.buffered_bytes
            state.reap_expired(now)
            self._global_bytes -= before - state.buffered_bytes
        self._prune_empty_flows()
        self._reconcile_global_bytes()

    def force_sweep(self) -> None:
        """Run expiry immediately (used by tests and shutdown)."""
        now = self.clock.now()
        for state in list(self._flows.values()):
            before = state.buffered_bytes
            state.reap_expired(now)
            self._global_bytes -= before - state.buffered_bytes
        self._prune_empty_flows()
        self._reconcile_global_bytes()

    def _prune_empty_flows(self) -> None:
        """Remove idle flows while retaining any flow with policy bookkeeping.

        A flow that still remembers generations or retired epochs must stay so
        its fencing decisions cannot be silently reset by a re-bootstrap.
        """
        empty = [
            key
            for key, state in self._flows.items()
            if (
                not state.messages
                and state.buffered_bytes == 0
                and not state.generation_epochs
                and not state.retired_epochs
            )
        ]
        for key in empty:
            del self._flows[key]
