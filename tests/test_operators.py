import unittest

from exchange_graph import (
    ByteOp,
    PartitioningSpec,
    Restriction,
    Scheduler,
    SchedulerPolicy,
    SharedExchange,
    TerminalSpec,
    build_terminals,
    compare_shared_vs_independent,
    layout_compatibility,
    run_independently,
)
from exchange_graph.errors import ExchangeError, QueryError
from exchange_graph.operators import RestrictionTooLateError
from exchange_graph.partitioning import row_size_bytes

SCHEMA = ["id", "user", "region", "amount"]
BASE = PartitioningSpec(("user",), 4)


def rows(n=120):
    return [
        (i, f"u{i % 12}", ("eu", "us", "apac", "latam")[i % 4], (i * 37) % 1000)
        for i in range(n)
    ]


def spec(name, restrictions=(), required=None):
    return TerminalSpec(name, list(restrictions), required or BASE)


class SharedBasicTests(unittest.TestCase):
    def test_one_exchange_feeds_two_terminals(self):
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([
            spec("a", [Restriction("amount", ByteOp.GE, 500)]),
            spec("b", [Restriction("region", ByteOp.EQ, "eu")]),
        ]))
        sched.start()
        a = sched.run("a")
        b = sched.run("b")
        self.assertEqual(a.source, "reused")
        self.assertEqual(b.source, "reused")
        self.assertEqual(a.bytes_moved, 0)
        self.assertEqual(b.bytes_moved, 0)
        self.assertEqual(
            ex.metrics.exchange_bytes_initial, sum(map(row_size_bytes, data))
        )
        self.assertEqual(ex.metrics.exchange_bytes_reshuffle, 0)
        self.assertEqual(ex.metrics.layout_reuses, 2)

    def test_filters_are_independent(self):
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([
            spec("a", [Restriction("amount", ByteOp.GE, 900)]),
            spec("b", [Restriction("amount", ByteOp.LT, 100)]),
        ]))
        sched.start()
        a = sched.run("a").rows
        b = sched.run("b").rows
        self.assertTrue(all(r[3] >= 900 for r in a))
        self.assertTrue(all(r[3] < 100 for r in b))
        self.assertFalse({r[0] for r in a} & {r[0] for r in b})

    def test_cannot_run_terminal_twice(self):
        ex = SharedExchange(rows(10), SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([spec("a")]))
        sched.start()
        sched.run("a")
        with self.assertRaises(ExchangeError):
            sched.run("a")

    def test_duplicate_terminal_names_rejected(self):
        ex = SharedExchange(rows(10), SCHEMA, BASE)
        with self.assertRaises(QueryError):
            Scheduler(ex, build_terminals([spec("a"), spec("a")]))

    def test_unknown_terminal_rejected(self):
        ex = SharedExchange(rows(10), SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([spec("a")]))
        sched.start()
        with self.assertRaises(QueryError):
            sched.run("nope")


class LateRestrictionTests(unittest.TestCase):
    def test_restriction_that_keeps_layout_is_reused(self):
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([
            spec("a", [Restriction("amount", ByteOp.GE, 100)]),
            spec("b", [Restriction("amount", ByteOp.GE, 100)]),
        ]))
        sched.start()
        sched.run("a")
        compat = sched.add_restriction("b", Restriction("region", ByteOp.EQ, "eu"))
        self.assertTrue(compat.usable)
        result = sched.run("b")
        self.assertEqual(result.source, "reused")
        self.assertEqual(result.bytes_moved, 0)
        self.assertTrue(all(r[2] == "eu" for r in result.rows))
        self.assertEqual(ex.metrics.exchange_bytes_reshuffle, 0)

    def test_restriction_requiring_new_partitioning_reshuffles_only_that_terminal(self):
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([
            spec("a", [Restriction("amount", ByteOp.GE, 100)]),
            spec("b", [Restriction("amount", ByteOp.GE, 100)]),
        ]))
        sched.start()
        a = sched.run("a")
        compat = sched.add_restriction(
            "b",
            Restriction("amount", ByteOp.LT, 800),
            partition_requirement=PartitioningSpec(("region",), 4),
        )
        self.assertFalse(compat.usable)
        b = sched.run("b")
        self.assertEqual(b.source, "reshuffled")
        b_expected = sum(row_size_bytes(r) for r in data if 100 <= r[3] < 800)
        self.assertEqual(b.bytes_moved, b_expected)
        self.assertEqual(ex.metrics.exchange_bytes_reshuffle, b_expected)
        self.assertTrue(all(r[3] >= 100 for r in a.rows))

    def test_restriction_after_output_is_rejected(self):
        ex = SharedExchange(rows(), SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([spec("a")]))
        sched.start()
        sched.run("a")
        with self.assertRaises(RestrictionTooLateError):
            sched.add_restriction("a", Restriction("region", ByteOp.EQ, "eu"))

    def test_preview_mentions_prefix_problem_for_superset(self):
        ex = SharedExchange(rows(), SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([spec("a")]))
        sched.start()
        compat = sched.add_restriction(
            "a",
            Restriction("region", ByteOp.EQ, "eu"),
            partition_requirement=PartitioningSpec(("user", "region"), 4),
        )
        self.assertFalse(compat.usable)
        self.assertIn("prefix-composable", compat.reason)

    def test_restrictions_accumulate_as_conjuncts(self):
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([spec("a")]))
        sched.start()
        sched.add_restriction("a", Restriction("amount", ByteOp.GE, 200))
        sched.add_restriction("a", Restriction("amount", ByteOp.LT, 600))
        sched.add_restriction("a", Restriction("region", ByteOp.EQ, "eu"))
        result = sched.run("a")
        self.assertTrue(result.rows)
        self.assertTrue(all(200 <= r[3] < 600 and r[2] == "eu" for r in result.rows))
        expected = sorted(
            r for r in data if 200 <= r[3] < 600 and r[2] == "eu"
        )
        self.assertEqual(sorted(result.rows), expected)


class PolicyTests(unittest.TestCase):
    def test_forced_reshuffle_costs_more_than_reuse(self):
        data = rows()
        terminal_specs = [
            spec("a", [Restriction("amount", ByteOp.GE, 200)]),
            spec("b", [Restriction("region", ByteOp.EQ, "eu")]),
        ]
        ex_reuse = SharedExchange(data, SCHEMA, BASE)
        sched_reuse = Scheduler(
            ex_reuse, build_terminals(terminal_specs), policy=SchedulerPolicy.REUSE
        )
        sched_reuse.start()
        sched_reuse.run_pending()

        ex_force = SharedExchange(data, SCHEMA, BASE)
        sched_force = Scheduler(
            ex_force,
            build_terminals(terminal_specs),
            policy=SchedulerPolicy.ALWAYS_RESHUFFLE,
        )
        sched_force.start()
        sched_force.run_pending()

        self.assertLess(
            sched_reuse.total_network_bytes(), sched_force.total_network_bytes()
        )
        for name in ("a", "b"):
            self.assertEqual(
                sorted(sched_reuse.results[name].rows),
                sorted(sched_force.results[name].rows),
            )
            self.assertEqual(sched_force.results[name].source, "reshuffled")


class ComparisonTests(unittest.TestCase):
    def test_shared_matches_independent_rows_and_uses_less_network(self):
        data = rows(200)
        terminal_specs = [
            spec("a", [Restriction("amount", ByteOp.GE, 200)]),
            spec("b", [Restriction("region", ByteOp.EQ, "eu")]),
            spec("c", [Restriction("amount", ByteOp.LT, 500)]),
        ]
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals(terminal_specs))
        sched.start()
        shared_rows = {s.name: sched.run(s.name).rows for s in terminal_specs}
        independent = run_independently(data, SCHEMA, terminal_specs)
        report = compare_shared_vs_independent(
            shared_rows, independent, sched.total_network_bytes()
        )
        self.assertTrue(report["all_results_match"])
        self.assertTrue(report["shared_cheaper"])
        self.assertGreater(report["saved_bytes"], 0)

    def test_adding_restriction_with_and_without_partition_change(self):
        """Add one restriction that keeps the partition need and one that changes it."""
        data = rows(150)
        base_filter = Restriction("amount", ByteOp.GE, 50)
        late_filter = Restriction("amount", ByteOp.LT, 400)
        for label, new_spec, expected_source in (
            ("keeps-partitioning", None, "reused"),
            ("changes-partitioning", PartitioningSpec(("region",), 4), "reshuffled"),
        ):
            with self.subTest(label=label):
                ex = SharedExchange(data, SCHEMA, BASE)
                # One base terminal runs first; a second terminal receives the
                # late restriction before it ever produces output.
                sched = Scheduler(
                    ex,
                    build_terminals([
                        spec("first", [base_filter]),
                        spec("late", [base_filter], new_spec),
                    ]),
                )
                sched.start()
                sched.run("first")
                compat = sched.add_restriction("late", late_filter)
                self.assertEqual(
                    compat.usable,
                    layout_compatibility(BASE, new_spec or BASE).usable,
                )
                result = sched.run("late")
                self.assertEqual(result.source, expected_source)

                independent = run_independently(
                    data,
                    SCHEMA,
                    [TerminalSpec("late", [base_filter, late_filter], new_spec or BASE)],
                )
                self.assertEqual(
                    sorted(result.rows), sorted(independent["late"].rows)
                )
                if expected_source == "reused":
                    # The late terminal moved nothing itself: the shared result
                    # was already partitioned correctly.
                    self.assertEqual(result.bytes_moved, 0)
                else:
                    # It had to repartition its own surviving rows once.
                    self.assertEqual(
                        result.bytes_moved, independent["late"].network_bytes
                    )
                    self.assertGreater(result.bytes_moved, 0)

    def test_restriction_arriving_while_terminal_pending_reshuffles_once(self):
        """A pending terminal can take several restrictions; only one reshuffle."""
        data = rows()
        ex = SharedExchange(data, SCHEMA, BASE)
        sched = Scheduler(ex, build_terminals([
            spec("early", [Restriction("amount", ByteOp.GE, 100)]),
            spec("late", [Restriction("amount", ByteOp.GE, 100)]),
        ]))
        sched.start()
        sched.run("early")
        sched.add_restriction("late", Restriction("amount", ByteOp.LT, 700))
        sched.add_restriction("late", Restriction("region", ByteOp.NE, "latam"))
        compat = sched.add_restriction(
            "late",
            Restriction("user", ByteOp.NE, "u1"),
            partition_requirement=PartitioningSpec(("region",), 4),
        )
        self.assertFalse(compat.usable)
        result = sched.run("late")
        self.assertEqual(result.source, "reshuffled")
        # Exactly one reshuffle, sized by all three restrictions together.
        expected_rows = [
            r for r in data
            if 100 <= r[3] < 700 and r[2] != "latam" and r[1] != "u1"
        ]
        expected_bytes = sum(row_size_bytes(r) for r in expected_rows)
        self.assertEqual(result.bytes_moved, expected_bytes)
        self.assertEqual(ex.metrics.layout_reshuffles, 1)
        self.assertEqual(sorted(result.rows), sorted(expected_rows))


if __name__ == "__main__":
    unittest.main()
