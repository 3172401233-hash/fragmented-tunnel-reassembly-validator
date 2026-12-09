"""Invariants that must hold after every single operation."""

from reassembly.policy import Direction

from conftest import make_flow, make_fragment
from scenarios.simulator import TraceSimulator


def test_global_counter_matches_sum_of_flow_counters_under_churn(config):
    sim = TraceSimulator(config, seed=5)
    flows = [make_flow(index) for index in range(6)]

    for round_index in range(4):
        for index, flow in enumerate(flows):
            payload = bytes(((index + round_index) * 17 + b) & 0xFF for b in range(600))
            sim.send(
                flow,
                payload,
                fragment_size=97,
                subsplit=(round_index % 2 == 1),
                reorder=True,
                retransmit=1,
            )
            assert sim.engine.global_buffered_bytes == sim.engine._global_usage()

        if round_index == 1:
            sim.switch(Direction.FORWARD, 1, flows)
        if round_index == 2:
            sim.rollback(Direction.FORWARD, 0, flows)
        assert sim.engine.global_buffered_bytes == sim.engine._global_usage()

        sim.advance(0.2)
        assert sim.engine.global_buffered_bytes == sim.engine._global_usage()


def test_buffered_bytes_never_negative_and_within_limits(config, clock, engine):
    flows = [make_flow(index) for index in range(5)]
    for round_index in range(10):
        for flow in flows:
            for message_id in range(4):
                engine.ingest(
                    make_fragment(
                        flow,
                        round_index * 10 + message_id,
                        1,
                        0,
                        0,
                        b"p" * 300,
                        received_at=clock.now(),
                    )
                )
        assert engine.global_buffered_bytes >= 0
        assert engine.global_buffered_bytes <= config.global_byte_limit
        for state in engine._flows.values():
            assert state.buffered_bytes >= 0
            assert state.buffered_bytes <= config.per_flow_byte_limit
        clock.advance(config.message_ttl_seconds + 0.1)
        engine.force_sweep()
        assert engine.global_buffered_bytes == 0
