"""Generation consistency, rollback fencing, and cross-flow isolation."""

from reassembly.flow import Drop
from reassembly.policy import Direction, PolicyController
from reassembly.types import ReassemblyKey

from conftest import make_flow, make_fragment


def test_rollback_reuses_generation_but_issues_new_epoch(clock):
    controller = PolicyController(Direction.FORWARD, clock, initial_generation=1)
    controller.switch(2)
    rolled_back = controller.rollback(1)

    assert rolled_back.generation == 1
    assert rolled_back.epoch == 2
    assert rolled_back.rolled_back is True
    # Epochs are strictly monotonic even though the generation number repeats.
    assert controller.epoch == 2


def test_forward_switch_cannot_target_older_generation(clock):
    controller = PolicyController(Direction.FORWARD, clock, initial_generation=3)
    import pytest

    with pytest.raises(ValueError):
        controller.switch(2)


def test_directions_evolve_independently(clock):
    forward = PolicyController(Direction.FORWARD, clock)
    reverse = PolicyController(Direction.REVERSE, clock)
    forward.switch(5)
    assert forward.generation == 5
    assert reverse.generation == 0


def test_reassembly_key_pins_generation():
    flow = make_flow(1)
    old = ReassemblyKey(flow, message_id=7, generation=1)
    new = ReassemblyKey(flow, message_id=7, generation=2)
    assert old.key() != new.key()


def test_stale_epoch_tail_is_fenced_after_rollback(engine, clock, config):
    flow = make_flow(1)
    # Generation 1 / epoch 0 starts a message.
    engine.note_policy(flow, generation=1, epoch=0)
    engine.ingest(make_fragment(flow, 0, 1, 0, 0, b"ab", received_at=0.0))

    # Move to generation 2, then roll back to generation 1 with a fresh epoch.
    clock.advance(1.0)
    engine.note_policy(flow, generation=2, epoch=1)
    clock.advance(1.0)
    engine.note_policy(flow, generation=1, epoch=2)

    # A tail carrying the *abandoned* epoch 0 must never update new state.
    stale = make_fragment(flow, 0, 1, 0, 2, b"cd", received_at=clock.now())
    result = engine.ingest(stale)
    assert not result.accepted
    assert result.drop_reason == Drop.EPOCH_FENCED

    # Rollback starts fresh state: the whole message is rebuilt under the
    # new epoch, and the abandoned tail can never overwrite it.
    engine.ingest(
        make_fragment(flow, 0, 1, 2, 0, b"ab", received_at=clock.now())
    )
    result = engine.ingest(
        make_fragment(flow, 0, 1, 2, 2, b"cd", is_last=True,
                      received_at=clock.now())
    )
    assert result.accepted and result.delivered is not None
    assert result.delivered.payload == b"abcd"
    assert result.delivered.epoch == 2


def test_grace_window_allows_inflight_tail_then_closes(engine, clock, config):
    flow = make_flow(1)
    engine.note_policy(flow, generation=1, epoch=0)
    engine.ingest(make_fragment(flow, 0, 1, 0, 0, b"ab", received_at=0.0))

    clock.advance(1.0)
    engine.note_policy(flow, generation=2, epoch=1)

    # Inside the 5s grace window the old epoch still lands.
    clock.advance(4.0)
    graceful = make_fragment(flow, 0, 1, 0, 2, b"cd",
                             is_last=True, received_at=clock.now())
    result = engine.ingest(graceful)
    assert result.accepted
    assert result.delivered is not None

    # Another old-epoch fragment arriving after the window is rejected.
    clock.advance(2.0)  # now 7s after the switch, beyond the 5s grace
    late = make_fragment(flow, 5, 1, 0, 0, b"zz", received_at=clock.now())
    result = engine.ingest(late)
    assert not result.accepted
    assert result.drop_reason == Drop.STALE_GENERATION


def test_hash_colliding_flows_never_share_state(engine, clock):
    flow_a = make_flow(1, bucket=42)
    flow_b = make_flow(2, bucket=42)  # same nominal hash bucket

    engine.ingest(make_fragment(flow_a, 0, 1, 0, 0, b"AA", received_at=0.0))
    engine.ingest(make_fragment(flow_b, 0, 1, 0, 0, b"BB", received_at=0.0))

    state_a = engine._flows[flow_a.key()]
    state_b = engine._flows[flow_b.key()]
    assert state_a is not state_b

    # Complete each flow independently and verify payloads cannot cross.
    result_a = engine.ingest(
        make_fragment(flow_a, 0, 1, 0, 2, b"AA2", is_last=True,
                      received_at=0.0)
    )
    result_b = engine.ingest(
        make_fragment(flow_b, 0, 1, 0, 2, b"BB2", is_last=True,
                      received_at=0.0)
    )
    assert result_a.delivered.payload == b"AAAA2"
    assert result_b.delivered.payload == b"BBBB2"


def test_generations_never_mix_in_one_message(engine, clock):
    flow = make_flow(1)
    engine.note_policy(flow, generation=1, epoch=0)
    engine.ingest(make_fragment(flow, 0, 1, 0, 0, b"ab", received_at=0.0))

    clock.advance(1.0)
    engine.note_policy(flow, generation=2, epoch=1)
    # New generation starts its own message even with the same message id.
    result = engine.ingest(
        make_fragment(flow, 0, 2, 1, 0, b"xy", is_last=True,
                      received_at=clock.now())
    )
    assert result.delivered.generation == 2
    assert result.delivered.payload == b"xy"

    # The generation-1 message remains open and isolated.
    state = engine._flows[flow.key()]
    assert (0, 1) in state.messages
