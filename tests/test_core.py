"""Basic storage, query and validation tests."""

import os
import tempfile
import unittest

import spotplate


class CoreTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="spotplate-core-")
        self.dir_a = os.path.join(self.root, "a")
        self.dir_b = os.path.join(self.root, "b")
        self.plate = spotplate.open(self.dir_a)

    def tearDown(self):
        self.plate.close()

    def test_empty_plate(self):
        self.assertEqual(self.plate.bands(0, 65536), [])
        self.assertEqual(self.plate.bands(10, 10), [])
        self.assertEqual(self.plate.bands(0, 0), [])

    def test_hit_and_runs(self):
        self.assertTrue(self.plate.hit(5))
        self.assertFalse(self.plate.hit(5))       # duplicate counted once
        self.plate.hit(6)
        self.plate.hit(7)
        self.assertEqual(self.plate.bands(0, 8), [[5, 8]])
        self.plate.hit(0)
        self.plate.hit(1)
        self.plate.hit(2)
        self.plate.hit(65535)
        self.assertEqual(self.plate.bands(0, 65536),
                         [[0, 3], [5, 8], [65535, 65536]])

    def test_band_limits_and_clipping(self):
        for p in (3, 4, 5):
            self.plate.hit(p)
        self.assertEqual(self.plate.bands(4, 5), [[4, 5]])
        self.assertEqual(self.plate.bands(0, 3), [])
        self.assertEqual(self.plate.bands(6, 65536), [])
        self.assertEqual(self.plate.bands(3, 4), [[3, 4]])
        self.plate.hit(0)
        self.assertEqual(self.plate.bands(0, 1), [[0, 1]])
        self.plate.hit(65534)
        self.assertEqual(self.plate.bands(65534, 65536), [[65534, 65535]])

    def test_validation_keeps_state(self):
        self.plate.hit(100)
        bad_hits = [-1, 65536, 10 ** 9, "3", 3.0, True, None]
        for bad in bad_hits:
            with self.assertRaises(ValueError):
                self.plate.hit(bad)
        bad_intervals = [(-1, 10), (0, 65537), (5, 4), (0.0, 1),
                         (0, 1.0), (True, 1)]
        for lo, hi in bad_intervals:
            with self.assertRaises(ValueError):
                self.plate.bands(lo, hi)
        # Plate content unchanged after the rejected calls.
        self.assertEqual(self.plate.bands(0, 65536), [[100, 101]])

    def test_persistence_and_reopen(self):
        for p in (0, 1, 10, 11, 12, 65535):
            self.plate.hit(p)
        self.plate.close()
        reopened = spotplate.open(self.dir_a)
        try:
            self.assertEqual(reopened.bands(0, 65536),
                             [[0, 2], [10, 13], [65535, 65536]])
            self.assertFalse(reopened.hit(10))   # already present
            self.assertTrue(reopened.hit(13))
        finally:
            reopened.close()
        again = spotplate.open(self.dir_a)
        try:
            self.assertEqual(again.bands(0, 65536),
                             [[0, 2], [10, 14], [65535, 65536]])
        finally:
            again.close()

    def test_open_empty_directory_then_reuse(self):
        fresh = os.path.join(self.root, "fresh")
        os.makedirs(fresh)
        p = spotplate.open(fresh)
        p.hit(42)
        p.close()
        p2 = spotplate.open(fresh)
        try:
            self.assertEqual(p2.bands(0, 65536), [[42, 43]])
        finally:
            p2.close()

    def test_context_manager_and_closed_errors(self):
        with spotplate.open(self.dir_b) as p:
            p.hit(1)
        with self.assertRaises(spotplate._core.PlateClosedError):
            p.hit(2)
        with self.assertRaises(spotplate._core.PlateClosedError):
            p.bands(0, 1)
        with self.assertRaises(spotplate._core.PlateClosedError):
            p.cut()


if __name__ == "__main__":
    unittest.main()
