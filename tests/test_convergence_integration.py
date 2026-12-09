"""End-to-end convergence and the full adversarial trace."""

from reassembly.policy import Direction

from conftest import make_flow
from scenarios.simulator import TraceSimulator


def test_switch_and_rollback_converge_within_slo(config):
    sim = TraceSimulator(config)
    flow = make_flow(1)
    payloads = [bytes((i,)) * 128 for i in range(8)]

    # Baseline traffic on generation 0.
    for payload in payloads[:2]:
        sim.send(flow, payload, fragment_size=64)

    # Batched forward updates on both directions at different generations.
    sim.switch(Direction.FORWARD, 1, [flow])
    sim.clock.advance(0.5)
    sim.switch(Direction.REVERSE, 2, [flow])
    sim.send(flow, payloads[2], fragment_size=40)

    # Rollback the forward direction to the original generation.
    sim.rollback(Direction.FORWARD, 0, [flow])
    rollback_start = sim.clock.now()
    sim.send(flow, payloads[3], fragment_size=64)

    deliveries = sim.engine.drain_deliveries()
    assert len(deliveries) == 4
    for delivered, payload in zip(deliveries, payloads[:4]):
        assert delivered.payload == payload

    # Everything delivered well before the 5 second convergence deadline.
    assert sim.clock.now() - rollback_start < config.convergence_seconds


def test_full_adversarial_trace_maintains_invariants(config):
    sim = TraceSimulator(config, seed=99)
    normal_flows = [make_flow(index, bucket=7) for index in range(4)]
    abusive = make_flow(900, bucket=7)

    expected = {}
    for round_index in range(3):
        for flow_index, flow in enumerate(normal_flows):
            payload = bytes(
                (flow_index * 31 + round_index * 7 + byte_index) & 0xFF
                for byte_index in range(900)
            )
            expected[(flow.key(), round_index)] = payload
            sim.send(
                flow,
                payload,
                direction=(
                    Direction.REVERSE if flow_index % 2 else Direction.FORWARD
                ),
                fragment_size=137,
                subsplit=(round_index == 1),
                reorder=True,
                retransmit=1,
                overlapping_extra=2,
            )

        # Policy churn interleaved with data in both directions.
        if round_index == 1:
            sim.switch(Direction.FORWARD, 1, normal_flows)
            sim.switch(Direction.REVERSE, 1, normal_flows)
        if round_index == 2:
            sim.rollback(Direction.FORWARD, 0, normal_flows)
            sim.rollback(Direction.REVERSE, 0, normal_flows)

        # The abusive flow tries to exhaust every buffer each round.
        sim.flood_incomplete(abusive, total_bytes=20_000, fragment_size=256)
        sim.advance(0.3)

    deliveries = sim.engine.drain_deliveries()

    # Every normal message is delivered exactly once, byte-exact, on its flow.
    delivered_pairs = {
        (message.flow.key(), message.payload) for message in deliveries
    }
    expected_pairs = {
        (flow_key, payload) for (flow_key, _round), payload in expected.items()
    }
    assert delivered_pairs == expected_pairs
    assert len(deliveries) == len(expected)

    # No flow may hold more than its quota; global pool stays bounded.
    for state in sim.engine._flows.values():
        assert state.buffered_bytes <= config.per_flow_byte_limit
    assert sim.engine.global_buffered_bytes <= config.global_byte_limit

    # After TTL expiry the abusive flow holds nothing and healthy flows drain.
    sim.advance(config.message_ttl_seconds + 0.1)
    assert sim.engine.global_buffered_bytes == 0


def test_overlapping_fragment_set_is_stable_across_runs(config):
    payload = bytes((index * 13) & 0xFF for index in range(777))
    outputs = []

    for seed in (1, 2, 3):
        sim = TraceSimulator(config, seed=seed)
        flow = make_flow(5)
        sim.send(
            flow,
            payload,
            fragment_size=99,
            subsplit=True,
            reorder=True,
            retransmit=2,
            overlapping_extra=3,
        )
        delivered = sim.engine.drain_deliveries()
        assert len(delivered) == 1
        outputs.append((delivered[0].payload, delivered[0].conflicts))

    assert all(output == outputs[0] for output in outputs)
    assert outputs[0][0] == payload
