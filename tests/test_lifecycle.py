import os
import tempfile
import unittest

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

SCHEMA = ["id", "user", "region", "amount"]
BASE = PartitioningSpec(("user",), 4)


def rows(n=120):
    return [
        (i, f"u{i % 12}", ("eu", "us", "apac", "latam")[i % 4], (i * 37) % 1000)
        for i in range(n)
    ]


def spec(name, restrictions=(), required=None):
    return TerminalSpec(name, list(restrictions), required or BASE)


def spilled_query(tmp, terminals, budget=256):
    ex = SharedExchange(rows(), SCHEMA, BASE, memory_budget_bytes=budget,
                        spill_dir=tmp)
    sched = Scheduler(ex, build_terminals(terminals))
    sched.start()
    return ex, sched


class ReleaseTests(unittest.TestCase):
    def test_release_terminal_drops_only_its_refs(self):
        with tempfile.TemporaryDirectory() as tmp:
            ex, sched = spilled_query(tmp, [spec("a"), spec("b")])
            names = ex.store.names()
            shared = set(ex.live_spill_files())
            handles = [ex.store.open(name, "read:a") for name in names]
            self.assertEqual(len(ex.store.names()), len(shared))
            ex.release_terminal("a")
            self.assertEqual(set(ex.live_spill_files()), shared)
            for handle in handles:  # release_terminal already dropped refs
                handle._closed = True

    def test_close_with_pending_terminal_keeps_files_while_reader_open(self):
        with tempfile.TemporaryDirectory() as tmp:
            ex, sched = spilled_query(tmp, [spec("a"), spec("b")])
            first = ex.store.names()[0]
            handle = ex.store.open(first, "read:a")
            next(iter(handle))  # start reading one row
            ex.close()
            # The reader's reference kept the one bucket alive.
            self.assertTrue(handle.store.exists(handle.name))
            handle.close()
            self.assertFalse(handle.store.exists(handle.name))

    def test_empty_partition_buckets_are_not_left_behind(self):
        with tempfile.TemporaryDirectory() as tmp:
            # 2 rows, 8 partitions: most buckets are empty
            data = [(0, "u0", "eu", 1), (1, "u1", "us", 2)]
            ex = SharedExchange(data, SCHEMA, PartitioningSpec(("user",), 8),
                                memory_budget_bytes=1, spill_dir=tmp)
            sched = Scheduler(ex, build_terminals([spec("a")]))
            sched.start()
            live = ex.live_spill_files()
            self.assertLessEqual(len(live), 2)  # only non-empty buckets exist
            sched.run("a")
            self.assertEqual(set(ex.live_spill_files()), set(live))

    def test_report_includes_live_file_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            ex, sched = spilled_query(tmp, [spec("a")])
            sched.run("a")
            report = sched.report()
            self.assertTrue(report["spilled"])
            self.assertGreater(report["spill"]["live_files"], 0)
            ex.close()
            self.assertEqual(sched.report()["spill"]["live_files"], 0)


if __name__ == "__main__":
    unittest.main()
