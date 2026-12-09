"""Hard limits and time configuration.

Two independent budgets protect the reassembly plane:

* a **per-flow** budget, so a single pathological flow cannot grow without
  bound even when the global pool still has room; and
* a **global** budget shared fairly across all flows.

Both budgets count *buffered payload bytes*. Accounting is integer exact and
is updated on every accepted / released fragment, which makes the limits
testable without sampling or approximations.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


class Clock(Protocol):
    """Monotonic time source in seconds."""

    def now(self) -> float: ...


class ManualClock:
    """Deterministic clock used by tests and adversarial traces."""

    def __init__(self, start: float = 0.0) -> None:
        self._t = float(start)

    def now(self) -> float:
        return self._t

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("time cannot move backwards")
        self._t += seconds


class SystemClock:
    """Wall-clock adapter backed by a monotonic system timer."""

    def now(self) -> float:
        import time

        return time.monotonic()


@dataclass(frozen=True)
class ReassemblyConfig:
    """All tunables for a reassembly engine.

    Defaults are intentionally conservative; the limits are expressed in
    payload bytes so callers can reason about real memory, not packet counts.
    """

    # Per-flow hard ceiling on buffered bytes.
    per_flow_byte_limit: int = 1 << 20  # 1 MiB
    # Global hard ceiling on buffered bytes across every flow.
    global_byte_limit: int = 64 << 20  # 64 MiB
    # Maximum number of partially reassembled messages for one flow.
    per_flow_message_limit: int = 256
    # Global cap on the number of live flows.
    global_flow_limit: int = 100_000
    # A fragment that never completes its message is reaped after this long.
    message_ttl_seconds: float = 30.0
    # Retired generation keeps accepting in-flight tails for this long.
    generation_grace_seconds: float = 5.0
    # Switch / rollback must converge within this bound (SLO, used by tests).
    convergence_seconds: float = 5.0
    # Reaper sweep granularity.
    sweep_interval_seconds: float = 0.25

    def __post_init__(self) -> None:
        if self.per_flow_byte_limit <= 0:
            raise ValueError("per_flow_byte_limit must be positive")
        if self.global_byte_limit < self.per_flow_byte_limit:
            raise ValueError(
                "global_byte_limit must be at least per_flow_byte_limit"
            )
        if self.per_flow_message_limit <= 0 or self.global_flow_limit <= 0:
            raise ValueError("message/flow limits must be positive")
        if self.message_ttl_seconds <= 0 or self.generation_grace_seconds <= 0:
            raise ValueError("timeouts must be positive")
        if self.generation_grace_seconds > self.convergence_seconds:
            raise ValueError("grace window must fit inside the convergence SLO")
