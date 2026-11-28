import unittest

from exchange_graph.filter import ByteOp, Restriction, apply_filter
from exchange_graph.partitioning import (
    PartitioningSpec,
    layout_compatibility,
    plan_layout,
)

SCHEMA = ["id", "user", "region", "amount"]


def spec(keys, n=4, seed=0):
    return PartitioningSpec(tuple(keys), n, seed)


class LayoutCompatibilityTests(unittest.TestCase):
    def test_identical_requirement_is_usable(self):
        compat = layout_compatibility(spec(["user"]), spec(["user"]))
        self.assertTrue(compat.usable)
        self.assertIn("already hashes", compat.reason)

    def test_superset_is_not_usable_and_explains_prefix_problem(self):
        compat = layout_compatibility(spec(["user"]), spec(["user", "region"]))
        self.assertFalse(compat.usable)
        self.assertIn("prefix-composable", compat.reason)

    def test_subset_is_not_usable(self):
        compat = layout_compatibility(spec(["user", "region"]), spec(["user"]))
        self.assertFalse(compat.usable)
        self.assertIn("subset", compat.reason)

    def test_partition_count_change_is_not_usable(self):
        compat = layout_compatibility(spec(["user"], 4), spec(["user"], 8))
        self.assertFalse(compat.usable)
        self.assertIn("partition count changed 4 -> 8", compat.reason)

    def test_seed_change_is_not_usable(self):
        compat = layout_compatibility(spec(["user"], seed=0), spec(["user"], seed=1))
        self.assertFalse(compat.usable)
        self.assertIn("seed", compat.reason)

    def test_empty_requirement_is_always_usable(self):
        compat = layout_compatibility(spec(["user"]), spec([]))
        self.assertTrue(compat.usable)

    def test_reordered_keys_are_not_usable(self):
        # hash(region, user) != hash(user, region); order is part of the contract
        compat = layout_compatibility(spec(["user", "region"]), spec(["region", "user"]))
        self.assertFalse(compat.usable)


class LayoutTests(unittest.TestCase):
    def test_partitioning_is_deterministic(self):
        rows = [(i, f"u{i % 5}", "eu", i) for i in range(50)]
        a = plan_layout(rows, spec(["user"]), SCHEMA)
        b = plan_layout(rows, spec(["user"]), SCHEMA)
        self.assertEqual(a.assignment, b.assignment)

    def test_every_row_lands_in_exactly_one_partition(self):
        rows = [(i, f"u{i % 5}", "eu", i) for i in range(50)]
        layout = plan_layout(rows, spec(["user"]), SCHEMA)
        self.assertEqual(sum(len(p) for p in layout.partitions), 50)
        self.assertEqual(sorted(r[0] for r in layout.iter_rows()), list(range(50)))

    def test_superset_repartition_changes_assignment(self):
        rows = [(i, f"u{i % 5}", f"r{i % 3}", i) for i in range(60)]
        base = plan_layout(rows, spec(["user"]), SCHEMA)
        more = plan_layout(rows, spec(["user", "region"]), SCHEMA)
        self.assertNotEqual(base.assignment, more.assignment)

    def test_unknown_key_raises(self):
        from exchange_graph.errors import QueryError

        with self.assertRaises(QueryError):
            plan_layout([(1, "u", "eu", 5)], spec(["nope"]), SCHEMA)


class FilterTests(unittest.TestCase):
    def test_and_semantics(self):
        rows = [(1, "u", "eu", 50), (2, "u", "eu", 500), (3, "v", "us", 500)]
        restrictions = [
            Restriction("region", ByteOp.EQ, "eu"),
            Restriction("amount", ByteOp.GT, 100),
        ]
        self.assertEqual(apply_filter(rows, restrictions, SCHEMA), [(2, "u", "eu", 500)])

    def test_null_comparison_is_never_true(self):
        rows = [(1, None, "eu", 50)]
        self.assertEqual(
            apply_filter(rows, [Restriction("user", ByteOp.EQ, "u")], SCHEMA), []
        )
        self.assertEqual(
            apply_filter(rows, [Restriction("user", ByteOp.IS_NULL)], SCHEMA), rows
        )


if __name__ == "__main__":
    unittest.main()
