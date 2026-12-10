"""Handoff protocol tests, including the 32768-point / 2048-byte contract."""

import os
import socket
import tempfile
import threading
import unittest

import spotplate
from spotplate._protocol import MeetError


class _MemoryPair:
    """A real connected stream pair (socketpair) with blocking I/O."""

    def __init__(self):
        self.a, self.b = socket.socketpair(
            socket.AF_UNIX, socket.SOCK_STREAM)
        self.a.settimeout(10)
        self.b.settimeout(10)

    def close(self):
        self.a.close()
        self.b.close()


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spotplate-meet-")

    def _plates(self):
        a = spotplate.open(os.path.join(self.root, "a"))
        b = spotplate.open(os.path.join(self.root, "b"))
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        return a, b

    def _meet_threaded(self, slip_a, slip_b):
        pair = _MemoryPair()
        results = {}
        errors = {}

        def run(slip, stream, key):
            try:
                results[key] = spotplate.meet(slip, stream)
            except Exception as exc:  # noqa: BLE001
                errors[key] = exc

        t1 = threading.Thread(target=run, args=(slip_a, pair.a, "a"))
        t2 = threading.Thread(target=run, args=(slip_b, pair.b, "b"))
        t1.start()
        t2.start()
        t2.join(10)
        t1.join(10)
        pair.close()
        self.assertFalse(t1.is_alive() or t2.is_alive(), "meet hung")
        if errors:
            raise errors[next(iter(errors))]
        return results

    def test_task_example(self):
        a, b = self._plates()
        for p in range(4, 65535, 2):
            a.hit(p)
            b.hit(p)
        a.hit(0)
        a.hit(3)
        b.hit(1)
        b.hit(2)
        sa = a.cut()
        sb = b.cut()
        # Post-cut hits must be retained.
        a.hit(5)
        b.hit(7)

        res = self._meet_threaded(sa, sb)
        self.assertEqual(res["a"], res["b"])
        self.assertLessEqual(res["a"], 2048)
        self.assertEqual(a.bands(0, 8), [[0, 7]])
        self.assertEqual(b.bands(0, 8), [[0, 5], [6, 8]])

    def test_budget_on_full_32768_sets_with_four_differences(self):
        a, b = self._plates()
        base = list(range(0, 65536, 2))[:32766]   # 32766 shared evens
        for p in base:
            a.hit(p)
            b.hit(p)
        a.hit(1000)
        a.hit(2000)
        b.hit(3000)
        b.hit(4000)
        sa, sb = a.cut(), b.cut()
        res = self._meet_threaded(sa, sb)
        self.assertLessEqual(res["a"], 2048)
        for p in (1000, 2000, 3000, 4000):
            self.assertEqual(a.bands(p, p + 1), [[p, p + 1]])
            self.assertEqual(b.bands(p, p + 1), [[p, p + 1]])

    def test_identical_sets_tiny_traffic(self):
        a, b = self._plates()
        for p in (1, 2, 3, 65000):
            a.hit(p)
            b.hit(p)
        res = self._meet_threaded(a.cut(), b.cut())
        self.assertLessEqual(res["a"], 40)
        self.assertEqual(a.bands(0, 65536), b.bands(0, 65536))

    def test_only_peer_slip_points_imported_post_cut_hits_kept(self):
        a, b = self._plates()
        a.hit(10)
        b.hit(20)
        b.hit(21)
        sa, sb = a.cut(), b.cut()
        # Peer-only points confirmed after cutting its slip must NOT arrive.
        b.hit(99)
        self._meet_threaded(sa, sb)
        self.assertEqual(a.bands(0, 65536), [[10, 11], [20, 22]])
        # b keeps its own post-cut point and gains a's slip point.
        self.assertEqual(b.bands(0, 65536),
                         [[10, 11], [20, 22], [99, 100]])

    def test_second_meet_is_idempotent(self):
        a, b = self._plates()
        a.hit(7)
        b.hit(8)
        self._meet_threaded(a.cut(), b.cut())
        res = self._meet_threaded(a.cut(), b.cut())
        self.assertEqual(a.bands(0, 65536), [[7, 9]])
        self.assertLessEqual(res["a"], 40)

    def test_expired_slip_rejected(self):
        a, b = self._plates()
        a.hit(1)
        b.hit(2)
        slip = a.cut()
        a.close()
        pair = _MemoryPair()
        try:
            with self.assertRaises(MeetError):
                spotplate.meet(slip, pair.a)
        finally:
            pair.close()

    def test_peer_disconnect_changes_nothing(self):
        a, b = self._plates()
        a.hit(1)
        b.hit(2)
        slip = a.cut()
        pair = _MemoryPair()
        dead = pair.a
        pair.b.close()
        try:
            with self.assertRaises(MeetError):
                spotplate.meet(slip, dead)
        finally:
            pair.close()
        self.assertEqual(a.bands(0, 65536), [[1, 2]])

    def test_socketpair_end_to_end(self):
        a, b = self._plates()
        a.hit(500)
        b.hit(501)
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        out = {}
        t1 = threading.Thread(target=lambda: out.setdefault(
            "a", spotplate.meet(a.cut(), s1)))
        t2 = threading.Thread(target=lambda: out.setdefault(
            "b", spotplate.meet(b.cut(), s2)))
        t1.start()
        t2.start()
        t2.join(10)
        t1.join(10)
        s1.close()
        s2.close()
        self.assertEqual(out["a"], out["b"])
        self.assertLessEqual(out["a"], 2048)
        self.assertEqual(a.bands(500, 502), [[500, 502]])
        self.assertEqual(b.bands(500, 502), [[500, 502]])


if __name__ == "__main__":
    unittest.main()
