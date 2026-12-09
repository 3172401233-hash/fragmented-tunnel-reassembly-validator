"""Shared fixtures and builders for the reassembly test suite."""

import pytest

from reassembly.config import ManualClock, ReassemblyConfig
from reassembly.engine import ReassemblyEngine
from reassembly.types import FlowId


@pytest.fixture
def clock():
    return ManualClock()


@pytest.fixture
def config():
    # Small, explicit limits make quota behaviour easy to reason about.
    return ReassemblyConfig(
        per_flow_byte_limit=4096,
        global_byte_limit=16384,
        per_flow_message_limit=8,
        global_flow_limit=64,
        # TTL must outlast the grace window so legitimate tails survive.
        message_ttl_seconds=8.0,
        generation_grace_seconds=5.0,
        convergence_seconds=5.0,
        sweep_interval_seconds=0.25,
    )


@pytest.fixture
def engine(config, clock):
    return ReassemblyEngine(config, clock)


def make_flow(flow_index: int, *, tunnel_id: int = 1, bucket: int = 0) -> FlowId:
    return FlowId(
        tunnel_id=tunnel_id,
        src_ip=f"10.0.{bucket}.{flow_index & 0xFF}",
        dst_ip=f"10.1.{bucket}.1",
        src_port=1000 + flow_index,
        dst_port=2000,
        protocol=6,
    )


def make_fragment(
    flow,
    message_id,
    generation,
    epoch,
    offset,
    payload,
    *,
    is_last=False,
    received_at=0.0,
):
    from reassembly.types import CanonicalFragment

    return CanonicalFragment(
        flow=flow,
        message_id=message_id,
        generation=generation,
        epoch=epoch,
        offset=offset,
        payload=payload,
        is_last=is_last,
        received_at=received_at,
    )
