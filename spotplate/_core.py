"""Plate storage: bitmap file with atomic batch commits and paged compaction."""

from __future__ import annotations

import os
import threading
import weakref

MAGIC = b"SPOTPLT"
VERSION = 1
HEADER_LEN = 64
BITMAP_LEN = 65536 // 8            # 8192 bytes: bit i -> point i
DB_NAME = "plate.bit"
TMP_PREFIX = "plate.tmp."
PAGE = 4096
DB_BODY_LEN = HEADER_LEN + BITMAP_LEN          # 8256
DB_FILE_LEN = ((DB_BODY_LEN + PAGE - 1) // PAGE) * PAGE  # 12288, 3 pages
assert DB_BODY_LEN == 8256
assert DB_FILE_LEN == 12288 <= 16 * 1024


class PlateClosedError(RuntimeError):
    """Raised when a plate is used after close()."""


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _is_int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def open_plate(directory: str, on_half=None) -> "Plate":
    """Open an empty or existing plate directory."""
    return Plate(directory, on_half=on_half)


class Plate:
    def __init__(self, directory: str, on_half=None):
        self.dir = os.path.abspath(directory)
        self.on_half = on_half
        # Reentrant: code invoked from on_half() may re-enter the plate for
        # hits / handoffs / reads without deadlocking.
        self._lock = threading.RLock()
        self._compact_guard = threading.Lock()
        self._slips: "weakref.WeakSet[Slip]" = weakref.WeakSet()
        self._closed = False

        os.makedirs(self.dir, exist_ok=True)
        path = os.path.join(self.dir, DB_NAME)
        if os.path.exists(path):
            self._load(path)
        else:
            self._initialize(path)

    # ------------------------------------------------------------------ open
    def _initialize(self, path: str) -> None:
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, self._header())
            os.write(fd, b"\x00" * BITMAP_LEN)
            os.fsync(fd)
        finally:
            os.close(fd)
        _fsync_dir(self.dir)
        self._fd = os.open(path, os.O_RDWR)
        self.bitmap = bytearray(BITMAP_LEN)

    def _load(self, path: str) -> None:
        with open(path, "rb") as f:
            blob = f.read()
        if len(blob) < DB_BODY_LEN or blob[: len(MAGIC)] != MAGIC:
            raise ValueError("spotplate: unrecognised plate file in %r" % self.dir)
        self.bitmap = bytearray(blob[HEADER_LEN:HEADER_LEN + BITMAP_LEN])
        # Stale temp files belong to an interrupted compact; they never
        # represented the committed plate, so drop them on open.
        for name in os.listdir(self.dir):
            if name.startswith(TMP_PREFIX):
                try:
                    os.unlink(os.path.join(self.dir, name))
                except OSError:
                    pass
        self._fd = os.open(path, os.O_RDWR)

    @staticmethod
    def _header() -> bytes:
        h = bytearray(HEADER_LEN)
        h[0:len(MAGIC)] = MAGIC
        h[7] = VERSION
        h[8] = BITMAP_LEN & 0xFF
        h[9] = (BITMAP_LEN >> 8) & 0xFF
        return bytes(h)

    # ------------------------------------------------------------------ util
    def _check_open(self) -> None:
        if self._closed:
            raise PlateClosedError("spotplate: plate is closed")

    def _atomic_commit_locked(self, new_bitmap: bytearray) -> None:
        """Replace the whole plate file atomically (batch all-or-nothing)."""
        tmp = os.path.join(self.dir, TMP_PREFIX + os.urandom(8).hex())
        fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            os.write(fd, self._header())
            os.write(fd, bytes(new_bitmap))
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, os.path.join(self.dir, DB_NAME))
        _fsync_dir(self.dir)
        try:
            os.close(self._fd)
        except OSError:
            pass
        self._fd = os.open(os.path.join(self.dir, DB_NAME), os.O_RDWR)
        self.bitmap = new_bitmap

    # ------------------------------------------------------------------ API
    def hit(self, i: int) -> bool:
        if not _is_int(i):
            raise ValueError("spotplate: hit point must be an integer")
        if not (0 <= i <= 65535):
            raise ValueError("spotplate: point %r out of range" % (i,))
        with self._lock:
            self._check_open()
            byte_idx, bit = divmod(i, 8)
            mask = 1 << bit
            bm = self.bitmap
            if bm[byte_idx] & mask:
                return False
            bm[byte_idx] |= mask
            # Single-byte write: survives process kill as a whole byte.
            # A hard stop cannot tear a byte already handed to the kernel;
            # fsync is reserved for close(), batch commits and compaction.
            os.lseek(self._fd, HEADER_LEN + byte_idx, os.SEEK_SET)
            os.write(self._fd, bytes((bm[byte_idx],)))
            return True

    def bands(self, lo, hi):
        if not _is_int(lo) or not _is_int(hi):
            raise ValueError("spotplate: band endpoints must be integers")
        if not (0 <= lo <= hi <= 65536):
            raise ValueError("spotplate: invalid interval [%r, %r)" % (lo, hi))
        with self._lock:
            self._check_open()
            if lo == hi:
                return []
            bm = self.bitmap
            byte0, bit0 = divmod(lo, 8)
            byte1, bit1 = divmod(hi - 1, 8)
            runs: list[list[int]] = []
            run_start = -1
            prev = -2
            for byte_idx in range(byte0, byte1 + 1):
                v = bm[byte_idx]
                if byte_idx == byte0:
                    v &= 0xFF << bit0
                if byte_idx == byte1:
                    v &= (0xFF >> (7 - bit1)) & 0xFF
                base = byte_idx * 8
                while v:
                    low = v & -v
                    point = base + (low.bit_length() - 1)
                    if run_start < 0:
                        run_start = point
                    elif point != prev + 1:
                        runs.append([run_start, prev + 1])
                        run_start = point
                    prev = point
                    v ^= low
            if run_start >= 0:
                runs.append([run_start, prev + 1])
            return runs

    def _points_locked(self) -> list[int]:
        bm = self.bitmap
        out = []
        for byte_idx, v in enumerate(bm):
            if v:
                base = byte_idx * 8
                while v:
                    low = v & -v
                    out.append(base + (low.bit_length() - 1))
                    v ^= low
        return out

    def cut(self) -> "Slip":
        with self._lock:
            self._check_open()
            points = frozenset(self._points_locked())
            slip = Slip(points, self)
            self._slips.add(slip)
            return slip

    # --------------------------------------------------------------- compact
    def compact(self) -> None:
        # Only one compaction at a time; block behind one already in progress
        # (it may be paused inside on_half()).
        self._compact_guard.acquire()
        try:
            with self._lock:
                self._check_open()
                snapshot = bytearray(self.bitmap)
            image = self._header() + bytes(snapshot)
            image += b"\x00" * (DB_FILE_LEN - len(image))

            tmp = os.path.join(self.dir, TMP_PREFIX + os.urandom(8).hex())
            fd = os.open(tmp, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                half = PAGE // 2
                for page_idx in range(DB_FILE_LEN // PAGE):
                    page = image[page_idx * PAGE:(page_idx + 1) * PAGE]
                    # Front half of the page first, made durable...
                    os.write(fd, page[:half])
                    os.fsync(fd)
                    # ...then pause before its back half is written.
                    if self.on_half is not None:
                        # No plate lock held: other threads keep recording,
                        # handing off and reading while we are paused.
                        self.on_half()
                    os.write(fd, page[half:])
                    os.fsync(fd)

                with self._lock:
                    self._check_open()
                    # Merge every hit / handoff batch that committed while the
                    # compaction was paused or writing.
                    live = self.bitmap
                    changed = False
                    for i in range(BITMAP_LEN):
                        extra = live[i] & ~snapshot[i]
                        if extra:
                            snapshot[i] |= extra
                            changed = True
                    if changed:
                        img = self._header() + bytes(snapshot)
                        img += b"\x00" * (DB_FILE_LEN - len(img))
                        os.lseek(fd, 0, os.SEEK_SET)
                        os.write(fd, img)
                        os.fsync(fd)
                    os.close(fd)
                    fd = -1
                    os.replace(tmp, os.path.join(self.dir, DB_NAME))
                    _fsync_dir(self.dir)
                    try:
                        os.close(self._fd)
                    except OSError:
                        pass
                    self._fd = os.open(os.path.join(self.dir, DB_NAME), os.O_RDWR)
                    self.bitmap = snapshot
            finally:
                if fd != -1:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    try:
                        os.unlink(tmp)
                    except OSError:
                        pass
        finally:
            self._compact_guard.release()

    # ---------------------------------------------------------------- close
    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            for slip in list(self._slips):
                slip.alive = False
            try:
                os.fsync(self._fd)
            except OSError:
                pass
            os.close(self._fd)

    def __enter__(self) -> "Plate":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class Slip:
    """One-shot handoff slip: immutable point snapshot, valid in this process."""

    __slots__ = ("points", "_plate", "alive", "__weakref__")

    def __init__(self, points: frozenset, plate: Plate):
        self.points = points
        self._plate = weakref.ref(plate)
        self.alive = True

    def __len__(self) -> int:
        return len(self.points)

    def __contains__(self, point) -> bool:
        return point in self.points
