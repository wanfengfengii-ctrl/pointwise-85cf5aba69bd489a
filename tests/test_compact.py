"""Compaction, half-page callbacks, concurrency and hard-kill recovery."""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

import spotplate


def _dir_bytes(directory: str) -> int:
    return sum(os.path.getsize(os.path.join(directory, n))
               for n in os.listdir(directory)
               if os.path.isfile(os.path.join(directory, n)))


class CompactTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spotplate-compact-")
        self.dir_a = os.path.join(self.root, "a")
        self.dir_b = os.path.join(self.root, "b")

    def test_on_half_runs_without_lock_and_compact_succeeds(self):
        plate = spotplate.open(self.dir_a, on_half=None)
        for p in range(0, 4000, 3):
            plate.hit(p)
        events = []

        def on_half():
            if events:
                return                      # callback fires once per 4 KiB page
            events.append("half")
            # Other threads must be able to record, read and hand off.
            self.assertTrue(plate.hit(60001))
            self.assertEqual(plate.bands(60001, 60002), [[60001, 60002]])
            slip = plate.cut()
            self.assertIn(60001, slip.points)

        plate.on_half = on_half
        plate.compact()
        self.assertEqual(events, ["half"])

        expected = plate.bands(0, 65536)
        plate.close()
        reopened = spotplate.open(self.dir_a)
        self.assertEqual(reopened.bands(0, 65536), expected)
        self.assertIn([60001, 60002], reopened.bands(0, 65536))
        self.assertFalse(
            any(n.startswith("plate.tmp.") for n in os.listdir(self.dir_a)))
        self.assertLessEqual(_dir_bytes(self.dir_a), 16 * 1024)
        reopened.close()

    def test_concurrent_meet_inside_pause_commits_batch(self):
        left = spotplate.open(self.dir_a)
        right = spotplate.open(self.dir_b)
        left.hit(0)
        left.hit(3)
        right.hit(1)
        right.hit(2)
        slip_l, slip_r = left.cut(), right.cut()
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        result = {}

        entered = {"n": 0}

        def on_half():
            if entered["n"]:
                return
            entered["n"] = 1
            t = threading.Thread(target=lambda: result.setdefault(
                "r", spotplate.meet(slip_r, s2)))
            t.start()
            result["l"] = spotplate.meet(slip_l, s1)
            t.join(10)
            # A plain hit while the compaction stays paused.
            self.assertTrue(left.hit(5))

        left.on_half = on_half
        left.compact()
        self.assertIn("r", result)
        self.assertLessEqual(result["l"], 2048)
        self.assertEqual(result["l"], result["r"])
        self.assertEqual(left.bands(0, 8), [[0, 4], [5, 6]])
        self.assertEqual(right.bands(0, 8), [[0, 4]])
        left.close()
        right.close()
        s1.close()
        s2.close()

        check = spotplate.open(self.dir_a)
        self.assertEqual(check.bands(0, 8), [[0, 4], [5, 6]])
        check.close()

    def test_hard_kill_during_half_page_keeps_old_plate(self):
        seeded = os.path.join(self.root, "seed")
        plate = spotplate.open(seeded)
        for p in range(0, 2000, 2):
            plate.hit(p)
        for p in range(10000, 10007):
            plate.hit(p)
        before = plate.bands(0, 65536)
        plate.close()

        proc = subprocess.run(
            [sys.executable, os.path.join(os.path.dirname(__file__),
                                          "_crash_helper.py"), seeded, "7"],
            capture_output=True, text=True, timeout=30)
        self.assertEqual(proc.returncode, 9, proc.stderr)

        leftover = [n for n in os.listdir(seeded)
                    if n.startswith("plate.tmp.")]
        self.assertEqual(len(leftover), 1)
        tmp_size = os.path.getsize(os.path.join(seeded, leftover[0]))
        # Hard exit happens on the very first on_half: only the front 2048
        # bytes of the first page are durable; no back half was written.
        self.assertEqual(tmp_size, 2048)

        reopened = spotplate.open(seeded)   # stale temp cleaned automatically
        self.assertEqual(reopened.bands(0, 65536), before)
        self.assertFalse(
            any(n.startswith("plate.tmp.") for n in os.listdir(seeded)))
        # The un-answered compaction never partially applied.
        self.assertEqual(reopened.bands(10000, 10007), [[10000, 10007]])
        reopened.compact()
        self.assertLessEqual(_dir_bytes(seeded), 16 * 1024)
        again = spotplate.open(seeded)
        self.assertEqual(again.bands(0, 65536), before)
        again.close()
        reopened.close()

    def test_meet_batch_is_all_or_nothing_after_kill_semantics(self):
        # A successful meet commits through a single atomic replace; verify
        # the directory contains exactly the committed plate afterwards.
        left = spotplate.open(self.dir_a)
        right = spotplate.open(self.dir_b)
        for p in (10, 11, 12, 30):
            right.hit(p)
        slip_l, slip_r = left.cut(), right.cut()
        s1, s2 = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        import threading
        t = threading.Thread(target=spotplate.meet, args=(slip_r, s2))
        t.start()
        total = spotplate.meet(slip_l, s1)
        t.join(10)
        self.assertLessEqual(total, 2048)
        s1.close()
        s2.close()
        left.close()
        right.close()

        reopened = spotplate.open(self.dir_a)
        self.assertEqual(reopened.bands(0, 65536),
                         [[10, 13], [30, 31]])
        self.assertFalse(
            any(n.startswith("plate.tmp.") for n in os.listdir(self.dir_a)))
        reopened.close()

    def test_repeated_compact_idempotent_and_sized(self):
        plate = spotplate.open(self.dir_a)
        for p in range(0, 65536, 7):
            plate.hit(p)
        plate.compact()
        plate.hit(65535)
        plate.compact()
        plate.close()
        self.assertLessEqual(_dir_bytes(self.dir_a), 16 * 1024)
        reopened = spotplate.open(self.dir_a)
        self.assertEqual(reopened.bands(65535, 65536), [[65535, 65536]])
        self.assertEqual(len(reopened.cut().points),
                         len(range(0, 65536, 7)) + 1)
        reopened.close()


if __name__ == "__main__":
    unittest.main()
