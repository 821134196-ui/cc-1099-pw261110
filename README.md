# Shared partitioned exchanges with late restrictions

A small, dependency-free Python model of the scheduler-facing part of a
parallel query engine.  It demonstrates one exchange operator feeding several
terminal (leaf) operators, each with its own filter, and what happens when a
terminal's filter is tightened *after the query has started*.

```
exchange_graph/
  partitioning.py   partitioning specs, layouts, and the compatibility check
  operators.py      SharedExchange, TerminalConsumer, Scheduler, comparisons
  spill.py          reference-counted on-disk bucket store
  filter.py         restrictions (conjuncts) and null-aware comparisons
  metrics.py        byte / row counters
demo/shared_exchange_demo.py   runnable walkthrough
tests/                          unittest suite (no third-party deps)
```

Run the tests and the demo with the standard library only:

```console
$ python3 -m unittest discover -s tests -v
$ python3 -m demo.shared_exchange_demo
```

## The model

* A `SharedExchange` scans its input once and materialises **one** partitioned
  result with its `base_spec`, e.g. `hash(user_id) x4`.
* Each `TerminalConsumer` reads from that exchange with its own restriction
  list.  All restrictions on a terminal are ANDed.
* `Scheduler.start()` materialises the exchange; `Scheduler.run(name)` lets one
  terminal return.
* `Scheduler.add_restriction(name, restriction, partition_requirement=...)`
  appends a restriction to a terminal **that has not produced output yet**.  It
  returns the scheduler's decision (reuse vs. reshuffle) without running the
  terminal.
* Appending a restriction after a terminal already returned raises
  `RestrictionTooLateError` -- the engine will not pretend it can retract rows.

A restriction changes only *which rows* a terminal keeps.  It changes the
partitioning requirement only when the caller says so (via
`partition_requirement`, or `TerminalConsumer.require_partitioning`).  That
separation is deliberate: whether a new predicate invalidates the hash layout
is a plan property, not something a filter can infer.

## Reuse or reshuffle?  (partitioning change)

`layout_compatibility(current, required)` answers "can the materialised layout
serve this requirement without moving a row?" and explains itself:

| change                                   | reusable | why |
|------------------------------------------|----------|-----|
| same keys, same count, same seed         | yes      | already correct |
| more partitions / different seed         | no       | every bucket assignment is invalid |
| keys → subset of existing keys           | no       | hash is not decomposable |
| keys → superset of existing keys         | no       | hash is not prefix-composable |
| keys → unrelated keys                    | no       | rows must be re-hashed |
| empty requirement                        | yes      | no distribution is demanded |

The hash is FNV-1a over the key tuple, so appending a key changes every hash
value.  That is why `hash(user_id)` cannot answer a requirement on
`(user_id, region)`: every existing bucket would be wrong, even though the new
key set is a superset.

When the layout is compatible, the terminal reuses it and adds **zero** bytes
of network traffic.  When it is not, *only that terminal* repartitions its own
surviving rows; the shared layout and every other terminal are untouched.

## Network accounting

* `exchange_bytes_initial` — the one shared up-front shuffle.
* `exchange_bytes_reshuffle` — bytes moved by terminals that had to
  repartition.
* A reused terminal adds nothing.

`run_independently(...)` runs each terminal with its own exchange and pushes
its filter below that exchange, so only matching rows move — the fair best case
for the non-shared plan.  `compare_shared_vs_independent(...)` reports, per
terminal, whether the rows are identical and what each plan moved.  With
several terminals over the same input, sharing usually wins because the input
is scanned and partitioned once instead of once per terminal.

## Spilling and shared references

Set `memory_budget_bytes` and a `spill_dir` (or pass a `BucketStore`).  When
the materialised result exceeds the budget, each partition is written to a
`jsonl` file instead of being held in memory.

Buckets in `BucketStore` are **reference counted by owner**:

* the exchange owns the shared buckets (`owner="exchange"`),
* a terminal reading one adds `read:<terminal>`,
* a terminal finishing drops only its own reference; the file is unlinked only
  when the last owner is gone,
* temporary reshuffle buckets are owned solely by the terminal that produced
  them, so they are removed when it finishes — without touching shared files.

The spill tests assert exactly this: while terminals run one by one, the set of
shared files never shrinks, and no shared file is unlinked until the exchange
closes.  Empty partitions are dropped at creation time (nobody would ever read
them, so nothing would ever release them).
