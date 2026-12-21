import itertools
import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from syncforge import HybridLogicalClock, Replica  # noqa: E402


def fake_clock(start=1_000):
    state = {"now": start}
    return state, lambda: state["now"]


class TestClock(unittest.TestCase):
    def test_hlc_monotonic_under_skew_and_regression(self):
        state, now = fake_clock()
        clock = HybridLogicalClock("a", now)
        t1 = clock.tick()
        state["now"] = 500  # wall clock jumps backwards
        t2 = clock.tick()
        self.assertGreater(t2, t1)
        # A remote timestamp far in the future pulls us past it, and the
        # next local event is causally after the remote one.
        clock.update((10_000, 3, "b"))
        self.assertGreater(clock.tick(), (10_000, 3, "b"))


class TestRegisters(unittest.TestCase):
    def test_mv_concurrent_writes_both_survive_then_resolve(self):
        a, b = Replica("a"), Replica("b")
        op_a = a.set_field("title", "from-a")
        op_b = b.set_field("title", "from-b")  # concurrent: neither saw the other
        a.receive(op_b)
        b.receive(op_a)
        self.assertEqual(a.field_values("title"), ["from-a", "from-b"])
        self.assertEqual(a.visible_state(), b.visible_state())
        # A write that has seen both supersedes both.
        resolve = a.set_field("title", "merged")
        b.receive(resolve)
        self.assertEqual(b.field_values("title"), ["merged"])
        self.assertEqual(b.field("title"), "merged")

    def test_lww_uses_hlc_not_arrival_order(self):
        _, now_a = fake_clock(2_000)
        _, now_b = fake_clock(1_000)  # b's wall clock is behind
        a, b = Replica("a", now_a), Replica("b", now_b)
        op_a = a.lww_set("status", "newer")
        op_b = b.lww_set("status", "older")
        # Deliver in the "wrong" order on a third replica.
        c = Replica("c")
        c.receive(op_b)
        c.receive(op_a)
        a.receive(op_b)
        b.receive(op_a)
        for replica in (a, b, c):
            self.assertEqual(replica.lww_field("status"), "newer")


class TestCounterAndSet(unittest.TestCase):
    def test_pn_counter_commutes(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.increment(5), b.increment(3), a.increment(-2), b.increment(-1)]
        for op in reversed(ops):
            a.receive(op)
            b.receive(op)
        self.assertEqual(a.counter, 5)
        self.assertEqual(a.visible_state(), b.visible_state())

    def test_or_set_add_wins_over_concurrent_remove(self):
        a, b = Replica("a"), Replica("b")
        add = a.add_to_set("x")
        b.receive(add)
        remove = b.remove_from_set("x")       # removes the tag b saw
        readd = a.add_to_set("x")             # concurrent fresh tag
        a.receive(remove)
        b.receive(readd)
        self.assertEqual(a.members, {"x"})
        self.assertEqual(a.visible_state(), b.visible_state())
        # A remove that has seen both tags does remove it everywhere.
        final = a.remove_from_set("x")
        b.receive(final)
        self.assertEqual(b.members, set())


class TestText(unittest.TestCase):
    def test_rga_concurrent_inserts_converge(self):
        a, b = Replica("a"), Replica("b")
        base = a.insert_text(0, "ac")
        b.receive_all(base)
        ops_a = a.insert_text(1, "X")   # both insert between a and c
        ops_b = b.insert_text(1, "Y")
        a.receive_all(ops_b)
        b.receive_all(ops_a)
        self.assertEqual(a.text, b.text)
        self.assertEqual(sorted(a.text), ["X", "Y", "a", "c"])
        self.assertTrue(a.text.startswith("a") and a.text.endswith("c"))

    def test_rga_insert_positions_and_delete(self):
        a = Replica("a")
        a.insert_text(0, "hello")
        a.insert_text(5, " world")
        a.insert_text(0, ">> ")
        self.assertEqual(a.text, ">> hello world")
        a.delete_text(0, 3)
        a.delete_text(5, 6)
        self.assertEqual(a.text, "hello")
        with self.assertRaises(IndexError):
            a.insert_text(99, "nope")


class TestDelivery(unittest.TestCase):
    def test_causal_buffering_and_duplicates(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.set_field("k", i) for i in range(5)]
        # Reverse delivery: everything buffers until the head lands.
        results = [b.receive(op) for op in reversed(ops)]
        self.assertEqual(results, ["buffered"] * 4 + ["applied"])
        self.assertEqual(b.buffered_count, 0)
        self.assertEqual(b.field("k"), 4)
        self.assertEqual(b.receive(ops[0]), "duplicate")

    def test_random_shuffled_duplicated_delivery_converges(self):
        rng = random.Random(7)
        replicas = [Replica(name) for name in "abc"]
        all_ops = []
        for step in range(300):
            replica = rng.choice(replicas)
            choice = rng.randrange(6)
            if choice == 0:
                all_ops.append(replica.set_field("f", step))
            elif choice == 1:
                all_ops.append(replica.lww_set("g", step))
            elif choice == 2:
                all_ops.append(replica.increment(rng.choice([-2, -1, 1, 3])))
            elif choice == 3:
                all_ops.append(replica.add_to_set(f"e{rng.randrange(8)}"))
            elif choice == 4:
                all_ops.append(replica.remove_from_set(f"e{rng.randrange(8)}"))
            else:
                index = rng.randrange(len(replica.text) + 1)
                all_ops.extend(replica.insert_text(index, rng.choice("xyz")))
            # Occasionally sync a pair mid-stream so causal histories mix.
            if step % 37 == 0:
                x, y = rng.sample(replicas, 2)
                x.sync_with(y)
        for replica in replicas:
            delivery = all_ops * 2  # every op duplicated
            rng.shuffle(delivery)
            replica.receive_all(delivery)
            self.assertEqual(replica.buffered_count, 0)
        states = [r.visible_state() for r in replicas]
        self.assertEqual(states[0], states[1])
        self.assertEqual(states[1], states[2])

    def test_delta_sync_ships_only_missing(self):
        a, b = Replica("a"), Replica("b")
        for i in range(10):
            a.increment()
        stats = a.sync_with(b)
        self.assertEqual((stats["ops_sent"], stats["ops_received"]), (10, 0))
        self.assertFalse(stats["snapshot"])
        for _ in range(3):
            b.increment()
        stats = a.sync_with(b)
        self.assertEqual((stats["ops_sent"], stats["ops_received"]), (0, 3))
        self.assertEqual(a.counter, 13)
        self.assertEqual(a.digest(), b.digest())
        stats = a.sync_with(b)  # already converged: nothing ships
        self.assertEqual(stats["ops_sent"] + stats["ops_received"], 0)

    def test_state_merge_equals_op_delivery(self):
        a, b, c = Replica("a"), Replica("b"), Replica("c")
        ops = []
        ops.append(a.set_field("title", "t"))
        ops.extend(a.insert_text(0, "doc"))
        ops.append(b.add_to_set("tag"))
        ops.append(b.increment(4))
        c.receive_all(ops)          # c converges via ops
        a.merge(b)                  # a converges via state join
        self.assertEqual(a.visible_state(), c.visible_state())
        a.merge(b)                  # merge is idempotent
        self.assertEqual(a.visible_state(), c.visible_state())


class TestGcAndSnapshot(unittest.TestCase):
    def _synced_pair(self):
        a, b = Replica("a"), Replica("b")
        a.add_to_set("gone")
        a.insert_text(0, "abc")
        a.sync_with(b)
        a.remove_from_set("gone")
        a.delete_text(2)  # delete 'c' (leaf)
        a.sync_with(b)
        return a, b

    def test_gc_waits_for_causal_stability(self):
        a, b = self._synced_pair()
        before = a.visible_state()
        # A lagging third replica pins the frontier at zero: no pruning.
        stats = a.collect_garbage([b.vector, {}])
        self.assertEqual(stats, {"or_tags": 0, "rga_nodes": 0, "ops": 0})
        # Once everyone has seen everything, tombstones + log prune and
        # visible state is untouched.
        stats = a.collect_garbage([b.vector])
        self.assertGreater(stats["or_tags"], 0)
        self.assertGreater(stats["rga_nodes"], 0)
        self.assertGreater(stats["ops"], 0)
        self.assertEqual(a.visible_state(), before)

    def test_sync_after_prune_falls_back_to_snapshot(self):
        a, b = self._synced_pair()
        a.collect_garbage([b.vector])
        late = Replica("late")  # behind the pruned frontier
        stats = a.sync_with(late)
        self.assertTrue(stats["snapshot"])
        self.assertEqual(late.visible_state()["text"], "ab")
        self.assertEqual(late.members, set())

    def test_snapshot_roundtrip(self):
        a, _ = self._synced_pair()
        a.set_field("title", "hello")
        a.increment(7)
        restored = Replica.import_state(a.export_state())
        self.assertEqual(restored.visible_state(), a.visible_state())
        # Restored replica can keep editing and syncing.
        restored.increment()
        stats = restored.sync_with(a)
        self.assertEqual(a.counter, 8)
        self.assertIn("ops_sent", stats)


class TestAllPermutations(unittest.TestCase):
    def test_every_delivery_order_converges(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.increment(2), b.increment(3), a.add_to_set("x")]
        ops.extend(b.insert_text(0, "hi"))
        expected = None
        for perm in itertools.permutations(ops):
            replica = Replica("r")
            replica.receive_all(perm)
            state = replica.visible_state()
            # Vector differs only by which ops exist — here all of them.
            if expected is None:
                expected = state
            self.assertEqual(state, expected)


if __name__ == "__main__":
    unittest.main()
