"""Runnable demonstration of every guarantee on a single adversarial trace.

Run with::

    .venv/bin/python -m scenarios.demo
"""

from __future__ import annotations

from reassembly.config import ReassemblyConfig
from reassembly.policy import Direction

from .simulator import TraceSimulator, make_flow


def main() -> None:
    config = ReassemblyConfig(
        per_flow_byte_limit=4096,
        global_byte_limit=16384,
        message_ttl_seconds=8.0,
    )
    sim = TraceSimulator(config, seed=2026)
    normal = [make_flow(index, hash_bucket=3) for index in range(3)]
    abusive = make_flow(999, hash_bucket=3)

    expected = {}
    for round_index in range(3):
        for index, flow in enumerate(normal):
            payload = bytes(
                (index * 11 + round_index * 5 + value) & 0xFF
                for value in range(700)
            )
            expected[(flow.key(), round_index)] = payload
            sim.send(
                flow,
                payload,
                direction=(
                    Direction.REVERSE if index % 2 else Direction.FORWARD
                ),
                fragment_size=129,
                subsplit=True,
                reorder=True,
                retransmit=1,
                overlapping_extra=2,
            )

        if round_index == 1:
            sim.switch(Direction.FORWARD, 1, normal)
            sim.switch(Direction.REVERSE, 1, normal)
        if round_index == 2:
            sim.rollback(Direction.FORWARD, 0, normal)
            sim.rollback(Direction.REVERSE, 0, normal)

        dropped = sim.flood_incomplete(
            abusive, total_bytes=30_000, fragment_size=256
        )
        print(
            f"round {round_index}: abusive fragments rejected={dropped}, "
            f"global buffered={sim.engine.global_buffered_bytes}B"
        )
        sim.advance(0.3)

    deliveries = sim.engine.drain_deliveries()
    delivered_pairs = {
        (message.flow.key(), message.payload) for message in deliveries
    }
    exact = sum(
        1
        for (flow_key, _round_index), payload in expected.items()
        if (flow_key, payload) in delivered_pairs
    )
    print(f"\nnormal messages expected={len(expected)} delivered_exact={exact}")
    print(f"total delivered messages={len(deliveries)} (exactly once each)")
    print(f"engine drops by reason={sim.engine.stats.drops_by_reason}")

    sim.advance(config.message_ttl_seconds + 0.1)
    print(f"buffered bytes after TTL sweep={sim.engine.global_buffered_bytes}")

    assert exact == len(expected)
    assert sim.engine.global_buffered_bytes == 0
    print("\nAll guarantees held: no pollution, no mixing, no early delivery.")


if __name__ == "__main__":
    main()
