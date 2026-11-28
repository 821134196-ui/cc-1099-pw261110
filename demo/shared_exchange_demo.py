#!/usr/bin/env python3
"""Shared vs independent execution: late restrictions, layout reuse, network bytes.

Run:  python3 -m demo.shared_exchange_demo
"""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from exchange_graph import (
    ByteOp,
    PartitioningSpec,
    Restriction,
    Scheduler,
    SchedulerPolicy,
    SharedExchange,
    TerminalConsumer,
    TerminalSpec,
    build_terminals,
    compare_shared_vs_independent,
    layout_compatibility,
    run_independently,
)

SCHEMA = ["event_id", "user_id", "region", "amount"]
BASE = PartitioningSpec(("user_id",), 4)
BASE_FILTER = Restriction("amount", ByteOp.GE, 100)


def make_rows(n: int = 200) -> list[tuple]:
    return [
        (
            i,
            f"user-{i % 25}",
            ("eu", "us", "apac", "latam")[i % 4],
            (i * 37) % 1000,
        )
        for i in range(n)
    ]


def header(title: str) -> None:
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def main() -> None:
    rows = make_rows()

    # ------------------------------------------------------------------
    header("1. One exchange, two terminals with different filters")
    ex = SharedExchange(rows, SCHEMA, BASE)
    sched = Scheduler(ex, build_terminals([
        TerminalSpec("term_a", [BASE_FILTER], required_spec=BASE),
        TerminalSpec("term_b", [BASE_FILTER], required_spec=BASE),
    ]))
    sched.start()
    print(f"base layout: {BASE.describe()}")
    print(f"initial network bytes (one shared shuffle): "
          f"{ex.metrics.exchange_bytes_initial}")
    a = sched.run("term_a")
    print(f"term_a: {a.source:>9}, {len(a.rows):3d} rows, "
          f"{a.bytes_moved} extra network bytes")
    b = sched.run("term_b")
    print(f"term_b: {b.source:>9}, {len(b.rows):3d} rows, "
          f"{b.bytes_moved} extra network bytes")

    # ------------------------------------------------------------------
    header("2. Late restriction that keeps the partitioning (layout reused)")
    ex = SharedExchange(rows, SCHEMA, BASE)
    sched = Scheduler(ex, build_terminals([
        TerminalSpec("early", [BASE_FILTER], required_spec=BASE),
        TerminalSpec("late", [BASE_FILTER], required_spec=BASE),
    ]))
    sched.start()
    sched.run("early")
    compat = sched.add_restriction("late", Restriction("region", ByteOp.EQ, "eu"))
    print(f"layout usable: {compat.usable}")
    print(f"reason: {compat.reason}")
    late = sched.run("late")
    print(f"late terminal: {late.source}, {len(late.rows)} rows, "
          f"{late.bytes_moved} extra network bytes (no repartition)")

    # ------------------------------------------------------------------
    header("3. Late restriction that changes the partitioning (reshuffle)")
    ex = SharedExchange(rows, SCHEMA, BASE)
    sched = Scheduler(ex, build_terminals([
        TerminalSpec("early", [BASE_FILTER], required_spec=BASE),
        TerminalSpec("late", [BASE_FILTER], required_spec=BASE),
    ]))
    sched.start()
    sched.run("early")
    by_region = PartitioningSpec(("region",), 4)
    compat = sched.add_restriction(
        "late",
        Restriction("amount", ByteOp.LT, 800),
        partition_requirement=by_region,
    )
    print(f"layout usable: {compat.usable}")
    print(f"reason: {compat.reason}")
    late = sched.run("late")
    print(f"late terminal: {late.source}, {len(late.rows)} rows, "
          f"{late.bytes_moved} reshuffled bytes")
    print("the early terminal's layout was not disturbed; only 'late' repartitioned")

    print("\n  a superset of the existing keys is *still* not reusable:")
    compat = layout_compatibility(BASE, PartitioningSpec(("user_id", "region"), 4))
    print(f"  user_id -> (user_id, region): usable={compat.usable}")
    print(f"  reason: {compat.reason}")

    # ------------------------------------------------------------------
    header("4. Compare against independent execution (rows + network bytes)")
    final_specs = [
        TerminalSpec("term_a", [BASE_FILTER, Restriction("amount", ByteOp.LT, 500)],
                     required_spec=BASE),
        TerminalSpec("term_b", [BASE_FILTER, Restriction("region", ByteOp.EQ, "eu")],
                     required_spec=BASE),
        TerminalSpec("term_c", [BASE_FILTER, Restriction("region", ByteOp.NE, "latam")],
                     required_spec=BASE),
    ]
    ex = SharedExchange(rows, SCHEMA, BASE)
    sched = Scheduler(ex, build_terminals(final_specs))
    sched.start()
    shared_rows = {spec.name: sched.run(spec.name).rows for spec in final_specs}
    incremental = {
        name: sched.exchange.terminal_network_bytes(name) for name in sched.terminals
    }
    independent = run_independently(rows, SCHEMA, final_specs)
    report = compare_shared_vs_independent(
        shared_rows, independent, sched.total_network_bytes(),
        shared_incremental=incremental,
    )
    print(json.dumps(report, indent=2))

    # ------------------------------------------------------------------
    header("5. Scheduler policy: reuse vs. forced reshuffle")
    for policy in (SchedulerPolicy.REUSE, SchedulerPolicy.ALWAYS_RESHUFFLE):
        ex = SharedExchange(rows, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals(final_specs), policy=policy)
        sched.start()
        sched.run_pending()
        print(f"{policy.value:>18}: total network bytes = "
              f"{sched.total_network_bytes()}")

    # ------------------------------------------------------------------
    header("6. Low memory budget: spill + shared references")
    with TemporaryDirectory() as tmp:
        ex = SharedExchange(
            rows, SCHEMA, BASE,
            memory_budget_bytes=400,  # bytes; the input is far larger
            spill_dir=str(Path(tmp) / "spill"),
        )
        sched = Scheduler(ex, build_terminals(final_specs))
        sched.start()
        shared_files = ex.live_spill_files()
        print(f"spilled: {ex.spilled}")
        print(f"shared spill files after materialising: {len(shared_files)}")
        for spec in final_specs:
            result = sched.run(spec.name)
            live = ex.live_spill_files()
            assert set(shared_files) <= set(live), "a terminal deleted a shared file!"
            print(f"{spec.name}: {len(result.rows):3d} rows, "
                  f"{result.source:>9}, shared files still live: {len(live)}")
        print(f"spill bytes written: {ex.store.spill_bytes_written}")
        print(f"files unlinked while shared refs existed: "
              f"{ex.store.files_unlinked} (expected 0)")
        assert ex.store.files_unlinked == 0

        # A terminal that needs a different partitioning gets its own temp
        # buckets under the same budget; they must be cleaned up without
        # touching the shared ones.
        late = TerminalSpec(
            "term_region", [BASE_FILTER, Restriction("amount", ByteOp.LT, 500)],
            PartitioningSpec(("region",), 4),
        )
        sched.terminals[late.name] = TerminalConsumer(
            late.name, late.required_spec, list(late.restrictions)
        )
        result = sched.run("term_region")
        live = ex.live_spill_files()
        leftovers = [p for p in live if "terminal-term_region" in p]
        print(f"term_region: {len(result.rows)} rows, {result.source}, "
              f"{result.bytes_moved} reshuffled bytes")
        print(f"  shared files intact: {set(shared_files) <= set(live)}; "
              f"its temporary files removed: {not leftovers}")
        assert set(shared_files) <= set(live) and not leftovers

        ex.close()
        leftover = list(Path(tmp, "spill").rglob("*")) if Path(tmp, "spill").exists() else []
        print(f"after exchange close, leftover spill files: {len(leftover)}")
        assert not leftover


if __name__ == "__main__":
    main()
