"""Bounded per-flow/global memory and abnormal-flow containment."""

from reassembly.flow import Drop

from conftest import make_flow, make_fragment


def test_per_flow_byte_limit_is_hard(engine, config, clock):
    flow = make_flow(1)
    engine.note_policy(flow, 1, 0)

    # Send fragments for distinct never-completed messages so each starts at
    # buffered_bytes == 0 and can be independently rejected.
    message_id = 0
    offset = 0
    while True:
        fragment = make_fragment(
            flow, message_id, 1, 0, 0, b"x" * 2048,
            received_at=clock.now(),
        )
        result = engine.ingest(fragment)
        if not result.accepted:
            assert result.drop_reason == Drop.FLOW_QUOTA
            break
        message_id += 1
        offset += 1
        if message_id > 100:
            raise AssertionError("per-flow limit was not enforced")

    assert engine.flow_bytes(flow) <= config.per_flow_byte_limit


def test_per_flow_limit_never_exceeded_even_under_continuous_load(engine, config):
    flow = make_flow(7)
    engine.note_policy(flow, 1, 0)
    for message_id in range(500):
        engine.ingest(
            make_fragment(
                flow, message_id, 1, 0, 0, b"a" * 1024,
                received_at=engine.clock.now(),
            )
        )
        assert engine.flow_bytes(flow) <= config.per_flow_byte_limit

    # The global pool cannot be exceeded either.
    assert engine.global_buffered_bytes <= config.global_byte_limit


def test_global_limit_reclaims_only_offending_flow(engine, config, clock):
    healthy = make_flow(1)
    abusive = make_flow(2)
    engine.note_policy(healthy, 1, 0)
    engine.note_policy(abusive, 1, 0)

    # Healthy flow holds an open message.
    engine.ingest(make_fragment(healthy, 0, 1, 0, 0, b"good",
                                received_at=clock.now()))
    healthy_bytes_before = engine.flow_bytes(healthy)

    # Abusive flow floods distinct incomplete messages up to the global cap.
    message_id = 0
    observed_drop = False
    for _ in range(200):
        result = engine.ingest(
            make_fragment(abusive, message_id, 1, 0, 0, b"y" * 512,
                          received_at=clock.now())
        )
        message_id += 1
        if not result.accepted:
            observed_drop = True
            break

    assert observed_drop
    assert engine.global_buffered_bytes <= config.global_byte_limit
    # The healthy flow's bytes are untouched by the abusive flow's reclaims.
    assert engine.flow_bytes(healthy) == healthy_bytes_before


def test_expired_messages_reclaim_buffers(engine, config, clock):
    flow = make_flow(1)
    engine.note_policy(flow, 1, 0)
    engine.ingest(make_fragment(flow, 0, 1, 0, 0, b"abc",
                                received_at=clock.now()))
    assert engine.flow_bytes(flow) == 3

    clock.advance(config.message_ttl_seconds + 0.1)
    engine.force_sweep()
    assert engine.flow_bytes(flow) == 0
    # The flow shell may linger for fencing, but it holds no buffers.
    assert engine._flows[flow.key()].messages == {}


def test_abnormal_flow_does_not_reduce_healthy_throughput(engine, clock):
    healthy = make_flow(1)
    abusive = make_flow(2)
    engine.note_policy(healthy, 1, 0)
    engine.note_policy(abusive, 1, 0)

    # The abusive flow fires a large burst of incomplete fragments first.
    for message_id in range(60):
        engine.ingest(
            make_fragment(abusive, message_id, 1, 0, 0, b"z" * 512,
                          received_at=clock.now())
        )

    # The healthy flow must still complete messages normally.
    payload = bytes(range(256)) * 2
    half = len(payload) // 2
    engine.ingest(make_fragment(healthy, 0, 1, 0, 0, payload[:half],
                                received_at=clock.now()))
    result = engine.ingest(
        make_fragment(healthy, 0, 1, 0, half, payload[half:],
                      is_last=True, received_at=clock.now())
    )
    assert result.delivered is not None
    assert result.delivered.payload == payload


def test_flow_table_is_bounded(engine, config, clock):
    for index in range(config.global_flow_limit + 5):
        flow = make_flow(1000 + index)
        result = engine.ingest(
            make_fragment(flow, 0, 1, 0, 0, b"q", received_at=clock.now())
        )
        if index >= config.global_flow_limit:
            assert not result.accepted
    assert engine.flow_count <= config.global_flow_limit
