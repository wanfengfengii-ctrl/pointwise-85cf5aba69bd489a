"""Extra edge cases for trie reconciliation and storage boundaries."""

import os
import tempfile
import unittest

import spotplate


class EdgeTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spotplate-edge-")
        self.addCleanup(self._cleanup)

    def _plates(self):
        a = spotplate.open(os.path.join(self.root, "a"))
        b = spotplate.open(os.path.join(self.root, "b"))
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        return a, b

    def _meet(self, sa, sb, expect_error=False):
        import socket
        import threading
        from spotplate._protocol import MeetError
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        out = {}

        def run(slip, s, key):
            try:
                out[key] = spotplate.meet(slip, s)
            except MeetError as exc:
                out[key] = exc

        t1 = threading.Thread(target=run, args=(sa, s1, "a"))
        t2 = threading.Thread(target=run, args=(sb, s2, "b"))
        t1.start()
        t2.start()
        # If one side aborts (e.g. budget overflow), closing the sockets lets
        # the peer fail immediately instead of waiting on its I/O timeout.
        deadline = 15
        import time as _time
        end = _time.time() + deadline
        while _time.time() < end and (t1.is_alive() and t2.is_alive()):
            _time.sleep(0.02)
        if t1.is_alive() or t2.is_alive():
            s1.close()
            s2.close()
        t2.join(5)
        t1.join(5)
        if not t1.is_alive() and not t2.is_alive():
            s1.close()
            s2.close()
        self.assertFalse(t1.is_alive() or t2.is_alive())
        if expect_error:
            self.assertIsInstance(out["a"], MeetError)
            self.assertIsInstance(out["b"], MeetError)
            return None
        self.assertNotIsInstance(out["a"], Exception)
        self.assertEqual(out["a"], out["b"])
        return out["a"]

    def _cleanup(self):
        import shutil
        shutil.rmtree(self.root, ignore_errors=True)

    def test_worst_case_topology_stays_under_budget(self):
        a, b = self._plates()
        base = list(range(0, 65536, 2))[:32766]
        for p in base:
            a.hit(p)
            b.hit(p)
        # Differences placed to maximise the number of trie nodes traversed.
        for p in (1, 21847):
            a.hit(p)
        for p in (43691, 65533):
            b.hit(p)
        total = self._meet(a.cut(), b.cut())
        self.assertLessEqual(total, 2048)
        self.assertEqual(set(a.cut().points), set(b.cut().points))

    def test_all_four_differences_in_one_leaf_pair(self):
        a, b = self._plates()
        shared = list(range(0, 65536, 2))[:32766]
        for p in shared:
            a.hit(p)
            b.hit(p)
        # Leaf pairs are (0,1), (2,3), ...; put all diffs in pairs near top.
        a.hit(65532)
        a.hit(65534)
        b.hit(65533)
        b.hit(65535)
        total = self._meet(a.cut(), b.cut())
        self.assertLessEqual(total, 2048)
        for p in (65532, 65533, 65534, 65535):
            self.assertEqual(a.bands(p, p + 1), [[p, p + 1]])
            self.assertEqual(b.bands(p, p + 1), [[p, p + 1]])

    def test_dense_difference_clusters_near_byte_boundaries(self):
        a, b = self._plates()
        for p in range(0, 65536, 2):
            a.hit(p)
            b.hit(p)
        # Four odd-point differences straddling byte boundaries.
        a.hit(7)
        a.hit(255)
        b.hit(9)
        b.hit(1023)
        total = self._meet(a.cut(), b.cut())
        self.assertLessEqual(total, 2048)
        self.assertEqual(set(a.cut().points), set(b.cut().points))

    def test_large_sparse_difference_over_budget_fails_cleanly(self):
        # Hundreds of isolated, spread-out differences force enough trie
        # nodes to exceed the 2048-byte budget: meet must raise and commit
        # nothing locally (failed contact is all-or-nothing).
        a, b = self._plates()
        for p in range(100, 50000, 97):
            b.hit(p)
        self._meet(a.cut(), b.cut(), expect_error=True)
        self.assertEqual(a.bands(0, 65536), [])
        self.assertEqual(len(b.cut().points), len(range(100, 50000, 97)))

    def test_bands_byte_boundary_run_merges_across_bytes(self):
        a, _ = self._plates()
        for p in range(5, 20):
            a.hit(p)
        self.assertEqual(a.bands(0, 65536), [[5, 20]])
        self.assertEqual(a.bands(7, 10), [[7, 10]])
        self.assertEqual(a.bands(8, 9), [[8, 9]])

    def test_endpoint_semantics(self):
        a, _ = self._plates()
        a.hit(0)
        a.hit(65535)
        self.assertEqual(a.bands(0, 65536), [[0, 1], [65535, 65536]])
        with self.assertRaises(ValueError):
            a.bands(-1, 65536)
        with self.assertRaises(ValueError):
            a.bands(0, 65537)
        with self.assertRaises(ValueError):
            a.bands(2, 1)

    def test_directory_size_after_many_commits(self):
        d = os.path.join(self.root, "sized")
        plate = spotplate.open(d)
        other = spotplate.open(os.path.join(self.root, "sized2"))
        self.addCleanup(other.close)
        for p in range(0, 40):
            plate.hit(p)
            other.hit(p)
        # Each round differs by two fresh points, so the budget always holds;
        # repeated atomic batch commits must not grow the directory.
        for k in range(3):
            plate.hit(1000 + 2 * k)
            other.hit(2000 + 2 * k)
            self._meet(plate.cut(), other.cut())
        plate.compact()
        total = sum(os.path.getsize(os.path.join(d, n))
                    for n in os.listdir(d))
        self.assertLessEqual(total, 16 * 1024)
        self.assertEqual(set(plate.cut().points),
                         set(other.cut().points))


if __name__ == "__main__":
    unittest.main()
