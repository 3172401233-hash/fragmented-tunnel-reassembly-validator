# Generation-Fenced Tunnel Reassembly — Design

## 1. Problem restatement

The two ends of a tunnel update their fragmentation policy in batches and may
roll back, so the two directions can simultaneously run different policy
generations. An intermediate node may split a large fragment again, which
interleaves several encapsulation shapes for the same bytes. Stream-hash
collisions, overlapping fragments and delayed retransmissions then combine
with an abnormal flow that tries to consume every reassembly buffer.

The required outcomes are:

1. each tunnel flow is reassembled under exactly one consistent generation;
2. zero cross-flow byte pollution, zero policy mixing, zero early delivery;
3. the same overlapping fragment set always produces the same result;
4. after a rollback, an old-generation tail can never overwrite new state;
5. switch/rollback converges within 5 s;
6. reassembly throughput stays at or above 80% of baseline and healthy-flow
   P99 latency rises by at most 15%;
7. an abnormal flow must not reduce other flows' throughput;
8. both per-flow and global resource use have explicit hard ceilings.

## 2. Layered architecture

```
wire packets
   │
   ▼
normalizer.py      native + sub-split encapsulations → CanonicalFragment
   │
   ▼
engine.py          five-tuple flow table, global fair quota, delivery queue
   │
   ▼
flow.py            per-flow generation/epoch fencing, per-flow hard quota
   │
   ▼
message.py         one (flow, message, generation) reassembly unit
   │
   ▼
intervals.py       deterministic, position-stable byte-range reconciliation
```

`policy.py` is the independent per-direction state machine that supplies
generation and epoch tokens; `config.py` defines every limit and the clock.

## 3. Core mechanisms

### 3.1 Generation vs. epoch

These two counters are deliberately separated.

* **generation** identifies the policy contents. A rollback legitimately
  reuses an old generation number because that policy is active again.
* **epoch** is a monotonically increasing fencing token allocated on every
  switch and every rollback. It never repeats.

Reassembly state is keyed by `(flow, message_id, generation)`, so a message
can only ever be built under one generation. Acceptance is fenced by epoch,
so fragments from an epoch that rollback invalidated are rejected even when
the generation number returns.

### 3.2 Deterministic overlap reconciliation

Each message stores disjoint, ascending `[start, end)` intervals. Insertion
never overwrites already-covered bytes (position-stable first-writer-wins),
records byte-value mismatches as conflicts, and orders content purely by
offset. Reconstructed bytes are therefore a pure function of the accepted
fragment set; arrival order, retransmission and re-splitting cannot change
them. Pure duplicates add zero bytes and do not inflate the fragment count.

### 3.3 Encapsulation normalisation

Sub-split packets carry an outer base offset plus a relative offset. The
normaliser converts every packet to inner-coordinate
`CanonicalFragment` values before any state is touched, so native and
sub-split pieces covering the same range are indistinguishable downstream.
The encapsulation is retained only for diagnostics.

### 3.4 Fencing, grace window and rollback

A `FlowReassembly` tracks the active generation, the deactivation time of
every retired epoch, and a permanently fenced epoch set produced by rollback.

* active epoch fragments are always accepted;
* a retired epoch is accepted only inside an absolute
  `deactivated_at + grace` window (default 5 s) so legitimate in-flight tails
  converge, and is rejected with `generation_outside_grace` afterwards;
* a rollback fences the epoch that previously carried the returning
  generation and purges that epoch's half-built messages, so the fresh epoch
  starts clean state and an old tail can never overwrite it;
* retired epochs are remembered even when the flow currently holds no
  buffers, preventing a late fragment from re-bootstrapping stale policy
  state.

### 3.5 Exactly-once, atomic delivery

A message only becomes `complete` when a terminal fragment has declared its
length and coverage is contiguous from byte zero with no holes. Delivery is
an atomic state transition and a tombstone records the delivered
`(message_id, generation)`, so a delayed retransmission cannot resurrect a
delivered message or deliver it twice.

### 3.6 Bounded, fair resources

Two independent budgets are enforced on buffered payload bytes.

* **per flow**: `per_flow_byte_limit`, `per_flow_message_limit`;
* **global**: `global_byte_limit`, `global_flow_limit`.

When the global pool is full, reclaim is performed only on the flow that owns
the offending fragment by expiring its own oldest unfinished message. Healthy
flows are never touched, which is the structural reason an abnormal flow
cannot reduce other flows' throughput. A periodic sweep plus a message TTL
bounds how long dead state can live; retired-epoch messages use an absolute
grace deadline rather than activity-refreshed TTL.

### 3.7 Hot-path cost

Fragment insertion is linear in the fragment count of one message and global
byte accounting is incremental. The O(number of flows) authoritative
reconciliation runs only on the periodic sweep, not per fragment, which keeps
the data-plane overhead small enough for the throughput/P99 SLOs.

## 4. Requirement traceability matrix

| Requirement | Mechanism | Primary test |
| --- | --- | --- |
| One consistent generation per flow | generation pinned in `ReassemblyKey`; per-generation messages | `test_generations_never_mix_in_one_message` |
| Zero cross-flow pollution | full five-tuple flow table, never hash buckets | `test_hash_colliding_flows_never_share_state` |
| Zero policy mixing | epoch fencing + per-generation state | `test_reassembly_key_pins_generation` |
| Zero early delivery | terminal-length + contiguous-coverage gate, atomic delivery | `test_cannot_deliver_*` |
| Stable overlap result | position-stable interval merge, order-independent | `test_same_fragment_set_stable_under_all_arrival_orders` |
| Old tail cannot overwrite after rollback | rollback epoch fence + state purge | `test_stale_epoch_tail_is_fenced_after_rollback` |
| Converge within 5 s | bounded grace window, SLO-checked trace | `test_switch_and_rollback_converge_within_slo` |
| Throughput ≥ 80% baseline | incremental accounting, normal-plane timing | `test_stressed_throughput_at_least_80_percent_of_baseline` |
| P99 increase ≤ 15% | O(message fragments) insert, no global scan per packet | `test_stressed_p99_increase_within_15_percent` |
| Abnormal flow isolation | fair reclaim limited to the offending flow + TTL | `test_abnormal_flow_does_not_reduce_healthy_throughput` |
| Per-flow/global caps | two explicit byte/message/flow budgets | `test_per_flow_byte_limit_is_hard`, `test_global_limit_reclaims_only_offending_flow` |
| Re-split encapsulation | inner-coordinate normalisation | `test_subsplit_and_native_normalise_to_same_coordinates` |
| Exact resource accounting | incremental counters + invariant checks | `tests/test_accounting_invariants.py` |

## 5. Drop reasons

| Reason | Meaning |
| --- | --- |
| `epoch_fenced` | epoch invalidated by rollback or never authorised |
| `generation_outside_grace` | retired epoch arrived after the grace window |
| `flow_quota_exceeded` | per-flow or global byte ceiling would be breached |
| `flow_message_limit_exceeded` | too many open messages on the flow |
| `already_delivered` | late fragment for a tombstoned (delivered) message |

## 6. Running

```bash
python3 -m venv .venv
.venv/bin/pip install pytest
.venv/bin/python -m pytest -q
.venv/bin/python -m scenarios.demo
```
