# fragmented-tunnel-reassembly-validator

Starting snapshot for the fragmented tunnel reassembly task.

## What is here

A generation-fenced, bounded reassembly engine for fragmented tunnel traffic.
It handles batched policy updates and rollbacks, re-split encapsulations,
hash-colliding flows, overlapping fragments, delayed retransmissions, and an
abusive flow that tries to exhaust the reassembly buffers.

* `reassembly/` - engine, per-flow fencing, deterministic interval merge,
  policy controller and encapsulation normaliser
* `scenarios/` - deterministic adversarial simulator and runnable demo
* `tests/` - invariant, fencing, resource, convergence and performance tests
* `docs/design.md` - architecture and the requirement traceability matrix

## Run

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest -q
.venv/bin/python -m scenarios.demo
```
