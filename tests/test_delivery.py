"""Atomic, exactly-once delivery and encapsulation independence."""

import pytest

from reassembly.message import InvalidDelivery, ReassemblyMessage
from reassembly.message import MessageState
from reassembly.normalizer import WirePacket, normalize
from reassembly.types import Encapsulation

from conftest import make_flow, make_fragment


def test_cannot_deliver_before_terminal_fragment(clock):
    flow = make_flow(1)
    message = ReassemblyMessage(
        flow=flow, message_id=0, generation=0, epoch=0,
        created_at=0.0, last_activity=0.0,
    )
    message.accept(make_fragment(flow, 0, 0, 0, 0, b"abc"))
    assert message.state == MessageState.OPEN
    with pytest.raises(InvalidDelivery):
        message.deliver()


def test_cannot_deliver_with_hole_even_with_terminal(clock):
    flow = make_flow(1)
    message = ReassemblyMessage(
        flow=flow, message_id=0, generation=0, epoch=0,
        created_at=0.0, last_activity=0.0,
    )
    message.accept(make_fragment(flow, 0, 0, 0, 0, b"ab"))
    message.accept(make_fragment(flow, 0, 0, 0, 4, b"ef", is_last=True))
    assert message.state == MessageState.OPEN


def test_full_coverage_then_exactly_once_delivery(clock):
    flow = make_flow(1)
    message = ReassemblyMessage(
        flow=flow, message_id=0, generation=0, epoch=0,
        created_at=0.0, last_activity=0.0,
    )
    _, complete_first = message.accept(
        make_fragment(flow, 0, 0, 0, 0, b"abc")
    )
    assert not complete_first
    _, complete_second = message.accept(
        make_fragment(flow, 0, 0, 0, 3, b"def", is_last=True)
    )
    assert complete_second
    delivered = message.deliver()
    assert delivered.payload == b"abcdef"
    with pytest.raises(InvalidDelivery):
        message.deliver()


def test_retransmit_does_not_inflate_fragment_count(clock):
    flow = make_flow(1)
    message = ReassemblyMessage(
        flow=flow, message_id=0, generation=0, epoch=0,
        created_at=0.0, last_activity=0.0,
    )
    fragment = make_fragment(flow, 0, 0, 0, 0, b"abc")
    message.accept(fragment)
    added, _ = message.accept(fragment)
    assert added == 0
    assert message.fragment_count == 1


def test_subsplit_and_native_normalise_to_same_coordinates():
    flow = make_flow(2)
    native = normalize(
        WirePacket(flow, 0, 1, 1, 10, b"abcd", False, 0.0)
    )
    head = normalize(
        WirePacket(flow, 0, 1, 1, 10, b"ab", False, 0.0,
                   outer_fragment_id=99, relative_offset=0)
    )
    tail = normalize(
        WirePacket(flow, 0, 1, 1, 10, b"cd", False, 0.0,
                   outer_fragment_id=99, relative_offset=2)
    )
    assert native.encapsulation == Encapsulation.NATIVE
    assert head.encapsulation == Encapsulation.SUBSPLIT
    assert head.offset == 10 and tail.offset == 12
    assert head.payload + tail.payload == native.payload
    assert head.ancestry == (99,)
