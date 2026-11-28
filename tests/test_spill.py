import unittest
from tempfile import TemporaryDirectory

from exchange_graph import (
    ByteOp,
    BucketStore,
    PartitioningSpec,
    Restriction,
    Scheduler,
    SharedExchange,
    TerminalSpec,
    build_terminals,
)
from exchange_graph.errors import BudgetExceededError, QueryError
from exchange_graph.operators import RestrictionTooLateError

SCHEMA = ["id", "user", "region", "amount"]
BASE = PartitioningSpec(("user",), 4)


def rows(n=120):
    return [
        (i, f"u{i % 12}", ("eu", "us", "apac", "latam")[i % 4], (i * 37) % 1000)
        for i in range(n)
    ]


def spec(name, restrictions=(), required=None):
    return TerminalSpec(name, list(restrictions), required or BASE)


class BucketStoreTests(unittest.TestCase):
    def test_last_release_unlinks_file(self):
        with TemporaryDirectory() as tmp:
            store = BucketStore(tmp)
            store.create("b", [(1, "a"), (2, "b")], owner="exchange")
            self.assertTrue(store.exists("b"))
            self.assertEqual(store.refcount("b"), 1)
            self.assertTrue(store.release("b", "exchange"))
            self.assertFalse(store.exists("b"))
            self.assertEqual(store.files_unlinked, 1)

    def test_shared_owners_keep_file_until_last_release(self):
        with TemporaryDirectory() as tmp:
            store = BucketStore(tmp)
            store.create("b", [(1,), (2,)], owner="exchange")
            store.acquire("b", "read:t1")
            store.acquire("b", "read:t2")
            self.assertEqual(store.refcount("b"), 3)
            self.assertFalse(store.release("b", "read:t1"))
            self.assertTrue(store.exists("b"))
            self.assertFalse(store.release("b", "exchange"))
            self.assertTrue(store.exists("b"))  # t2 still reading
            self.assertTrue(store.release("b", "read:t2"))
            self.assertFalse(store.exists("b"))

    def test_release_unknown_owner_raises(self):
        with TemporaryDirectory() as tmp:
            store = BucketStore(tmp)
            store.create("b", [(1,)], owner="exchange")
            with self.assertRaises(QueryError):
                store.release("b", "intruder")

    def test_reading_after_last_release_raises(self):
        with TemporaryDirectory() as tmp:
            store = BucketStore(tmp)
            store.create("b", [(1,)], owner="exchange")
            store.release("b", "exchange")
            with self.assertRaises(QueryError):
                store.open("b", "late")

    def test_roundtrip_preserves_rows(self):
        with TemporaryDirectory() as tmp:
            store = BucketStore(tmp)
            data = [(1, "eu", None, 3.5), (2, "us", "x", 10)]
            store.create("b", data, owner="exchange")
            out = store.read_all("b", "reader")
            self.assertEqual(out, data)
            # the reader's release did not delete the exchange's bucket
            self.assertTrue(store.exists("b"))


class SpillTests(unittest.TestCase):
    def _shared_query(self, tmp, budget):
        ex = SharedExchange(
            rows(),
            SCHEMA,
            BASE,
            memory_budget_bytes=budget,
            spill_dir=tmp,
        )
        sched = Scheduler(
            ex,
            build_terminals([
                spec("a", [Restriction("amount", ByteOp.GE, 500)]),
                spec("b", [Restriction("region", ByteOp.EQ, "eu")]),
                spec("c", [Restriction("amount", ByteOp.LT, 200)]),
            ]),
        )
        sched.start()
        return ex, sched

    def test_low_budget_forces_spill(self):
        with TemporaryDirectory() as tmp:
            ex, sched = self._shared_query(tmp, budget=256)
            self.assertTrue(ex.spilled)
            self.assertEqual(len(ex.live_spill_files()), BASE.num_partitions)

    def test_terminal_finishing_does_not_delete_shared_files(self):
        with TemporaryDirectory() as tmp:
            ex, sched = self._shared_query(tmp, budget=256)
            shared_files = set(ex.live_spill_files())
            self.assertTrue(shared_files)

            sched.run("a")
            after_a = set(ex.live_spill_files())
            self.assertEqual(after_a, shared_files, "terminal a deleted shared buckets")

            sched.run("b")
            after_b = set(ex.live_spill_files())
            self.assertEqual(after_b, shared_files, "terminal b deleted shared buckets")

            sched.run("c")
            self.assertEqual(set(ex.live_spill_files()), shared_files)

    def test_spilled_results_match_in_memory_results(self):
        data = rows()
        with TemporaryDirectory() as tmp:
            ex_spill, sched_spill = self._shared_query(tmp, budget=256)
            spilled = {name: sched_spill.run(name).rows for name in ("a", "b", "c")}

        ex_mem = SharedExchange(data, SCHEMA, BASE)
        sched_mem = Scheduler(
            ex_mem,
            build_terminals([
                spec("a", [Restriction("amount", ByteOp.GE, 500)]),
                spec("b", [Restriction("region", ByteOp.EQ, "eu")]),
                spec("c", [Restriction("amount", ByteOp.LT, 200)]),
            ]),
        )
        sched_mem.start()
        in_memory = {name: sched_mem.run(name).rows for name in ("a", "b", "c")}

        for name in in_memory:
            self.assertEqual(sorted(spilled[name]), sorted(in_memory[name]))

    def test_reshuffle_with_late_restriction_under_spill_cleans_only_its_own_files(self):
        with TemporaryDirectory() as tmp:
            ex = SharedExchange(
                rows(), SCHEMA, BASE, memory_budget_bytes=256, spill_dir=tmp
            )
            sched = Scheduler(
                ex,
                build_terminals([
                    spec("first", [Restriction("amount", ByteOp.GE, 100)]),
                    spec("late", [Restriction("amount", ByteOp.GE, 100)]),
                ]),
            )
            sched.start()
            shared_files = set(ex.live_spill_files())
            sched.run("first")
            sched.add_restriction(
                "late",
                Restriction("amount", ByteOp.LT, 500),
                partition_requirement=PartitioningSpec(("region",), 4),
            )
            result = sched.run("late")
            self.assertEqual(result.source, "reshuffled")
            # The shared base buckets are still all present...
            for path in shared_files:
                self.assertIn(path, set(ex.live_spill_files()))
            # ...and the temporary reshuffle buckets are gone.
            leftovers = [p for p in ex.live_spill_files() if "terminal-late" in p]
            self.assertEqual(leftovers, [])

    def test_budget_without_spill_dir_raises(self):
        ex = SharedExchange(rows(), SCHEMA, BASE, memory_budget_bytes=10)
        with self.assertRaises(BudgetExceededError):
            ex.start()

    def test_close_removes_shared_references(self):
        with TemporaryDirectory() as tmp:
            ex, sched = self._shared_query(tmp, budget=256)
            sched.run("a")
            self.assertTrue(ex.live_spill_files())
            ex.close()
            self.assertEqual(ex.live_spill_files(), [])

    def test_late_restriction_after_spilled_output_rejected(self):
        with TemporaryDirectory() as tmp:
            ex, sched = self._shared_query(tmp, budget=256)
            sched.run("a")
            with self.assertRaises(RestrictionTooLateError):
                sched.add_restriction("a", Restriction("region", ByteOp.EQ, "eu"))


if __name__ == "__main__":
    unittest.main()
