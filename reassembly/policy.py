"""Policy generation control for the two tunnel directions.

The tunnel ends update their fragmentation policy in batches and may roll
back, so at any instant the two directions can legitimately run different
generations. Each direction therefore owns an independent controller.

Two counters must not be confused:

* ``generation`` identifies the *policy contents*. A rollback reuses an old
  generation number, because the old policy is literally active again.
* ``epoch`` is a monotonically increasing fencing token allocated on every
  switch and every rollback. It never repeats, even when the generation
  number does.

Reassembly state is keyed by generation (so a message is rebuilt under one
  policy), while acceptance is fenced by epoch (so stale tails from an
  abandoned epoch can never overwrite state produced by the current one).
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Direction(Enum):
    FORWARD = "forward"
    REVERSE = "reverse"


@dataclass(frozen=True, slots=True)
class DirectionPolicy:
    """The policy currently advertised in one direction."""

    direction: Direction
    generation: int
    epoch: int
    activated_at: float
    # The generation that was active immediately before this one, if any.
    previous_generation: int | None = None
    rolled_back: bool = False


class PolicyController:
    """State machine for one direction's policy generations."""

    def __init__(self, direction: Direction, clock, initial_generation: int = 0):
        self.direction = direction
        self._clock = clock
        self._epoch = 0
        self._history: list[DirectionPolicy] = [
            DirectionPolicy(
                direction=direction,
                generation=initial_generation,
                epoch=self._epoch,
                activated_at=clock.now(),
            )
        ]

    @property
    def current(self) -> DirectionPolicy:
        return self._history[-1]

    @property
    def generation(self) -> int:
        return self.current.generation

    @property
    def epoch(self) -> int:
        return self.current.epoch

    def switch(self, new_generation: int) -> DirectionPolicy:
        """Activate a newer policy generation."""
        if new_generation == self.current.generation:
            return self.current
        if new_generation < self.current.generation:
            raise ValueError(
                "forward switch cannot target an older generation; use rollback()"
            )
        return self._activate(new_generation, rolled_back=False)

    def rollback(self, target_generation: int) -> DirectionPolicy:
        """Revert to an older policy.

        The generation number is reused, but a fresh, larger epoch is issued
        so in-flight fragments from the abandoned epoch remain fenced out.
        """
        if target_generation >= self.current.generation:
            raise ValueError("rollback must target an older generation")
        return self._activate(target_generation, rolled_back=True)

    def _activate(self, generation: int, *, rolled_back: bool) -> DirectionPolicy:
        previous = self.current.generation
        self._epoch += 1
        policy = DirectionPolicy(
            direction=self.direction,
            generation=generation,
            epoch=self._epoch,
            activated_at=self._clock.now(),
            previous_generation=previous,
            rolled_back=rolled_back,
        )
        self._history.append(policy)
        return policy

    def is_current_epoch(self, epoch: int) -> bool:
        return epoch == self.current.epoch

    def grace_epochs(self, now: float, grace_seconds: float) -> frozenset[int]:
        """Epochs still allowed to deliver in-flight tails at ``now``.

        The current epoch is always accepted. A superseded epoch stays in the
        grace set until the grace window from its deactivation time elapses.
        """
        allowed = {self.current.epoch}
        # History entry i was deactivated when entry i+1 activated.
        for index in range(len(self._history) - 1):
            deactivated_at = self._history[index + 1].activated_at
            if now - deactivated_at <= grace_seconds:
                allowed.add(self._history[index].epoch)
        return frozenset(allowed)
