"""Grace-window messages must still be reaped once the window closes."""

from reassembly.flow import Drop

from conftest import make_flow, make_fragment


def test_grace_rebuilt_message_is_reaped_after_window(engine, clock, config):
    flow = make_flow(1)
    engine.note_policy(flow, generation=1, epoch=0)

    # A generation-1 message starts but never finishes and is TTL-reaped.
    engine.ingest(
        make_fragment(flow, 0, 1, 0, 0, b"ab", received_at=clock.now())
    )
    clock.advance(1.0)
    engine.note_policy(flow, generation=2, epoch=1)

    # Long enough for the original message to exceed its normal TTL, but the
    # retired epoch still sits inside its grace window.
    clock.advance(config.generation_grace_seconds - 0.5)
    engine.force_sweep()

    # A late grace fragment rebuilds the message under the retired epoch.
    result = engine.ingest(
        make_fragment(flow, 0, 1, 0, 2, b"cd", received_at=clock.now())
    )
    assert result.accepted
    assert engine.flow_bytes(flow) > 0

    # Once the grace deadline passes, the rebuilt message is reaped even
    # though fragments just refreshed its activity timestamp.
    clock.advance(1.0)
    engine.force_sweep()
    assert engine.flow_bytes(flow) == 0

    # And any still-later fragment is now refused at the fence.
    clock.advance(0.1)
    refused = engine.ingest(
        make_fragment(flow, 1, 1, 0, 0, b"zz", received_at=clock.now())
    )
    assert not refused.accepted
    assert refused.drop_reason == Drop.STALE_GENERATION
