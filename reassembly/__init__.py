"""Generation-fenced, bounded reassembly for fragmented tunnel traffic.

The package is deliberately split into small, independently testable pieces:

* :mod:`reassembly.config`   - tunable limits and the clock protocol
* :mod:`reassembly.types`    - canonical fragment / packet value objects
* :mod:`reassembly.intervals`- deterministic overlap reconciliation
* :mod:`reassembly.message`  - one (flow, message, generation) reassembly unit
* :mod:`reassembly.flow`     - per-flow generation fencing and quota enforcement
* :mod:`reassembly.engine`   - the global, fair-shared reassembly engine
* :mod:`reassembly.policy`   - the two-sided policy-generation controller

Every correctness guarantee maps to a test under ``tests/`` and an adversarial
trace under ``scenarios/``.
"""

from .config import ReassemblyConfig
from .engine import ReassemblyEngine, ReassemblyResult
from .policy import DirectionPolicy, PolicyController
from .types import CanonicalFragment, FlowId, ReassemblyKey

__all__ = [
    "CanonicalFragment",
    "DirectionPolicy",
    "FlowId",
    "PolicyController",
    "ReassemblyConfig",
    "ReassemblyEngine",
    "ReassemblyKey",
    "ReassemblyResult",
]
