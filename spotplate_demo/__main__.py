"""End-to-end handoff demonstration.

Scenario (from the task statement):
  Both stations recorded every even point in [4, 65534].
  Left also has 0 and 3; right also has 1 and 2.
  After cutting the slips, left confirms 5 and right confirms 7.

The two stations run in independent processes and talk through one
connected bidirectional byte stream (a Unix-domain socket pair).  On the
left station a compaction is paused at its half-page callback while the
handoff and read queries still proceed; the left station is then hard-killed
and re-opened from the directory alone.

Exit status is non-zero if any checked result deviates from the contract.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time
import traceback

import spotplate

EXPECTED_TOTAL = 32768
LO, HI = 0, 8
EXPECTED_LEFT = [[0, 7]]
EXPECTED_RIGHT = [[0, 5], [6, 8]]
BUDGET = 2048
DIR_CAP = 16 * 1024
WAIT = 30.0


def _preload(directory: str, extras: tuple[int, ...]) -> None:
    plate = spotplate.open(directory)
    for p in range(4, 65535, 2):
        plate.hit(p)
    for p in extras:
        plate.hit(p)
    plate.close()


def _left_worker(left_dir, right_dir, conn, q, half_event, resume_event):
    try:
        paused = {"once": False}

        def on_half():
            if paused["once"]:
                return                  # only the first page is paused
            paused["once"] = True
            half_event.set()
            resume_event.wait(WAIT)

        plate = spotplate.open(left_dir, on_half=on_half)
        slip = plate.cut()                      # 32768 points, fixed now
        slip_size = len(slip.points)

        # Post-cut hit must survive both the handoff and the hard kill.
        plate.hit(5)

        t = threading.Thread(target=plate.compact, daemon=True)
        t.start()
        if not half_event.wait(WAIT):
            raise RuntimeError("on_half callback was not reached")

        # While compaction is paused: reads, more recording and handoff work.
        bands_during_pause = plate.bands(0, 8)
        bytes_total = spotplate.meet(slip, conn)
        bands_after = plate.bands(LO, HI)
        total_after = len(plate.cut().points)
        q.put({
            "station": "left",
            "ok": True,
            "bytes": bytes_total,
            "bands_pause": bands_during_pause,
            "bands_after": bands_after,
            "slip_size": slip_size,
            "total_after": total_after,
            "half_file_bytes": os.path.getsize(
                os.path.join(left_dir, _only_tmp(left_dir))),
        })
        # Stay alive holding the paused compaction until the parent kills us.
        deadline = time.time() + WAIT
        while time.time() < deadline:
            time.sleep(0.05)
    except Exception:  # noqa: BLE001 - report everything to the parent
        q.put({"station": "left", "ok": False,
               "trace": traceback.format_exc()})
        os._exit(2)


def _right_worker(right_dir, conn, q):
    try:
        plate = spotplate.open(right_dir)
        slip = plate.cut()
        slip_size = len(slip.points)
        plate.hit(7)                         # post-cut, stays on this station
        bytes_total = spotplate.meet(slip, conn)
        bands_after = plate.bands(LO, HI)
        total_after = len(plate.cut().points)
        plate.close()
        q.put({"station": "right", "ok": True, "bytes": bytes_total,
               "bands_after": bands_after,
               "slip_size": slip_size, "total_after": total_after})
    except Exception:  # noqa: BLE001
        q.put({"station": "right", "ok": False,
               "trace": traceback.format_exc()})
        os._exit(2)


def _only_tmp(directory: str) -> str:
    names = [n for n in os.listdir(directory) if n.startswith("plate.tmp.")]
    if len(names) != 1:
        raise RuntimeError("expected exactly one half-written compact temp file")
    return names[0]


def _dir_bytes(directory: str) -> int:
    return sum(os.path.getsize(os.path.join(directory, n))
               for n in os.listdir(directory)
               if os.path.isfile(os.path.join(directory, n)))


def main() -> int:
    failures: list[str] = []

    def check(cond: bool, label: str, detail="") -> None:
        status = "PASS" if cond else "FAIL"
        print(f"[{status}] {label} {detail}")
        if not cond:
            failures.append(label)

    root = tempfile.mkdtemp(prefix="spotplate-demo-")
    left_dir = os.path.join(root, "left")
    right_dir = os.path.join(root, "right")
    try:
        ctx = mp.get_context("fork")
        # Preload in short-lived worker processes so the parent holds no open
        # plate file descriptors when the two stations are forked.
        pre = ctx.Process(target=_preload, args=(left_dir, (0, 3)))
        pre.start()
        pre.join(WAIT)
        if pre.exitcode != 0:
            raise RuntimeError("left preload failed")
        pre = ctx.Process(target=_preload, args=(right_dir, (1, 2)))
        pre.start()
        pre.join(WAIT)
        if pre.exitcode != 0:
            raise RuntimeError("right preload failed")

        q: mp.Queue = ctx.Queue()
        half_event = ctx.Event()
        resume_event = ctx.Event()
        a, b = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        p_left = ctx.Process(target=_left_worker,
                             args=(left_dir, right_dir, a, q,
                                   half_event, resume_event))
        p_right = ctx.Process(target=_right_worker, args=(right_dir, b, q))
        p_left.start()
        p_right.start()

        first = q.get(timeout=WAIT)
        second = q.get(timeout=WAIT)
        results = {first["station"]: first, second["station"]: second}
        left_res, right_res = results["left"], results["right"]
        p_right.join(WAIT)
        # Hard kill the left station while its compact() is paused mid-page.
        os.kill(p_left.pid, signal.SIGKILL)
        p_left.join(WAIT)
        a.close()
        b.close()

        if not left_res.get("ok") or not right_res.get("ok"):
            print(left_res.get("trace", ""))
            print(right_res.get("trace", ""))
            return 1

        check(left_res["slip_size"] == EXPECTED_TOTAL
              and right_res["slip_size"] == EXPECTED_TOTAL,
              "each slip fixed 32768 points at cut time",
              f"(left {left_res['slip_size']}, right "
              f"{right_res['slip_size']})")
        check(left_res["total_after"] == EXPECTED_TOTAL + 3
              and right_res["total_after"] == EXPECTED_TOTAL + 3,
              "in-process totals: 32768 + one post-cut hit + two peer points",
              f"(left {left_res['total_after']}, right "
              f"{right_res['total_after']})")
        check(left_res["bytes"] == right_res["bytes"],
              "both stations count identical total bytes",
              f"({left_res['bytes']} each direction pair)")
        check(left_res["bytes"] <= BUDGET,
              "one contact stays within the 2048-byte budget",
              f"(measured {left_res['bytes']} bytes application data)")
        check(left_res["bands_pause"] == [[0, 1], [3, 7]],
              "left reads work while the half-page compaction is paused",
              f"measured {left_res['bands_pause']}")
        check(left_res["bands_after"] == EXPECTED_LEFT,
              "left bands after handoff",
              f"measured {left_res['bands_after']}")
        check(right_res["bands_after"] == EXPECTED_RIGHT,
              "right bands after handoff",
              f"measured {right_res['bands_after']}")
        check(left_res["half_file_bytes"] == 2048,
              "paused compact had only the front 2048 B of the first page durable",
              f"(temp file {left_res['half_file_bytes']} bytes)")

        # Reopen both stations from the directories alone.
        left_reopened = spotplate.open(left_dir)
        right_reopened = spotplate.open(right_dir)
        left_bands = left_reopened.bands(LO, HI)
        right_bands = right_reopened.bands(LO, HI)
        left_count = len(left_reopened.cut().points)
        right_count = len(right_reopened.cut().points)
        check(left_bands == EXPECTED_LEFT,
              "hard-killed left station reopens with the same bands",
              f"measured {left_bands}")
        check(right_bands == EXPECTED_RIGHT,
              "right station reopens with the same bands",
              f"measured {right_bands}")
        check(left_count == EXPECTED_TOTAL + 3,
              "left total after hard kill and reopen "
              "(32768 + own post-cut hit + two peer points)",
              f"measured {left_count}")
        check(right_count == EXPECTED_TOTAL + 3,
              "right total after reopen "
              "(32768 + own post-cut hit + two peer points)",
              f"measured {right_count}")
        check(_dir_bytes(left_dir) <= DIR_CAP and
              _dir_bytes(right_dir) <= DIR_CAP,
              "each directory totals at most 16 KiB logical length",
              f"(left {_dir_bytes(left_dir)} B, right "
              f"{_dir_bytes(right_dir)} B)")
        left_reopened.close()
        right_reopened.close()

        print(f"\nmeasured bidirectional application bytes: "
              f"{left_res['bytes']} (budget 2048)")
        print(f"left  read of [0,8) before kill : "
              f"{left_res['bands_after']}")
        print(f"right read of [0,8)             : {right_bands}")
        print(f"left  read of [0,8) after hard "
              f"kill + directory-only reopen: {left_bands}")
        if failures:
            print(f"\n{len(failures)} check(s) failed")
            return 1
        print("\nall checks passed")
        return 0
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
