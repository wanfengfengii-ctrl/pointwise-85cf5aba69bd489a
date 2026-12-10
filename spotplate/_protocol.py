"""Symmetric trie-reconciliation handoff protocol over a connected byte stream.

Both stations run the same deterministic state machine over a 16-level binary
trie of the 16-bit point space; there is no common version, negotiation
history or codebook.  Message flow:

  greeting (both directions): magic + version + 8-byte random nonce.
  The smaller nonce becomes the *prober* (sends first at every node); the
  other side is the *responder*.  Equal nonces are rejected.

  At every visited trie node both sides put their 8-byte BLAKE2b digest on
  the wire (prober first).  Each side then knows locally whether the subtree
  matches, so no extra tag bytes are needed:
    * equal digests  -> skip the whole subtree;
    * leaf divergence -> exchange 1-byte membership masks;
    * internal divergence -> recurse into both children in fixed order.

Each station only learns which *peer* points it is missing; it never deletes
its own points.  With at most four points of symmetric difference the whole
contact stays near ~1.1 KiB of application data, under the 2048-byte budget.
"""

from __future__ import annotations

import hashlib
import os
import select

from ._core import Slip

GREETING_MAGIC = b"\x5a"
PROTOCOL_VERSION = 1
GREETING_LEN = 10                  # magic + version + 8-byte nonce
DEPTH = 16                         # leaf ranges span 65536 / 2**16 points
DIGEST_LEN = 8
BYTE_BUDGET = 2048


class MeetError(RuntimeError):
    """Raised on protocol violations, dead sockets or byte-budget overflow."""


class Trie:
    """Memoised digest view of an immutable point set."""

    def __init__(self, points: frozenset):
        self._points = points
        self._cache: dict[tuple[int, int], bytes] = {}

    def contains(self, point: int) -> bool:
        return point in self._points

    def digest(self, lo: int, hi: int, depth: int) -> bytes:
        key = (lo, hi)
        d = self._cache.get(key)
        if d is None:
            d = self._digest(lo, hi, depth)
            self._cache[key] = d
        return d

    def _digest(self, lo: int, hi: int, depth: int) -> bytes:
        if depth == DEPTH:
            return _leaf_digest(lo, lo in self._points, lo + 1 in self._points)
        mid = (lo + hi) >> 1
        left = self.digest(lo, mid, depth + 1)
        right = self.digest(mid, hi, depth + 1)
        return _node_digest(lo, hi, left + right)


def _leaf_digest(lo: int, a: bool, b: bool) -> bytes:
    h = hashlib.blake2b(digest_size=DIGEST_LEN, person=b"spotplate-leaf")
    h.update(lo.to_bytes(2, "big"))
    h.update(bytes(((1 if a else 0) | (2 if b else 0),)))
    return h.digest()


def _node_digest(lo: int, hi: int, child_blob: bytes) -> bytes:
    h = hashlib.blake2b(digest_size=DIGEST_LEN, person=b"spotplate-node")
    h.update(lo.to_bytes(4, "big"))
    h.update(hi.to_bytes(4, "big"))
    h.update(child_blob)
    return h.digest()


class _Wire:
    """Counting wrapper around a connected bidirectional byte stream.

    Uses select() to multiplex waiting on readability and writability, so a
    full send buffer can never deadlock against the peer's pending send.
    """

    IO_TIMEOUT = 30.0

    def __init__(self, sock):
        self._sock = sock
        self.bytes_in = 0
        self.bytes_out = 0

    def _charge(self, n: int) -> None:
        if self.bytes_in + self.bytes_out + n > BYTE_BUDGET:
            raise MeetError("spotplate: handoff byte budget exceeded")

    def send(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            self._charge(len(view))
            try:
                _, wlist, _ = select.select([], [self._sock], [],
                                            self.IO_TIMEOUT)
            except (OSError, ValueError) as exc:
                raise MeetError("spotplate: socket error: %s" % exc) from exc
            if not wlist:
                raise MeetError("spotplate: socket send timed out")
            try:
                n = self._sock.send(view)
            except (BlockingIOError, InterruptedError):
                continue
            except OSError as exc:
                raise MeetError("spotplate: socket error: %s" % exc) from exc
            if n == 0:
                raise MeetError("spotplate: stream closed during send")
            self._charge(n)
            view = view[n:]
            self.bytes_out += n

    def recv(self, n: int) -> bytes:
        chunks = []
        need = n
        while need:
            try:
                rlist, _, _ = select.select([self._sock], [], [],
                                            self.IO_TIMEOUT)
            except (OSError, ValueError) as exc:
                raise MeetError("spotplate: socket error: %s" % exc) from exc
            if not rlist:
                raise MeetError("spotplate: socket recv timed out")
            try:
                chunk = self._sock.recv(need)
            except (BlockingIOError, InterruptedError):
                continue
            except OSError as exc:
                raise MeetError("spotplate: socket error: %s" % exc) from exc
            if not chunk:
                raise MeetError("spotplate: peer closed the stream early")
            self._charge(len(chunk))
            chunks.append(chunk)
            need -= len(chunk)
            self.bytes_in += len(chunk)
        return b"".join(chunks)

    @property
    def total(self) -> int:
        return self.bytes_in + self.bytes_out


def _exchange_digests(wire: _Wire, i_am_prober: bool,
                      local: bytes) -> bytes:
    if i_am_prober:
        wire.send(local)
        return wire.recv(DIGEST_LEN)
    remote = wire.recv(DIGEST_LEN)
    wire.send(local)
    return remote


def _reconcile(wire: _Wire, trie: Trie, i_am_prober: bool,
               lo: int, hi: int, depth: int, missing: list[int]) -> None:
    local = trie.digest(lo, hi, depth)
    remote = _exchange_digests(wire, i_am_prober, local)
    if local == remote:
        return
    if depth == DEPTH:
        # Leaf covers exactly points lo (mask bit 0) and lo+1 (mask bit 1).
        mask = (1 if trie.contains(lo) else 0) | \
               (2 if trie.contains(lo + 1) else 0)
        if i_am_prober:
            wire.send(bytes((mask,)))
            peer_mask = wire.recv(1)[0]
        else:
            peer_mask = wire.recv(1)[0]
            wire.send(bytes((mask,)))
        if peer_mask & ~mask & 1:
            missing.append(lo)
        if peer_mask & ~mask & 2:
            missing.append(lo + 1)
        return
    mid = (lo + hi) >> 1
    _reconcile(wire, trie, i_am_prober, lo, mid, depth + 1, missing)
    _reconcile(wire, trie, i_am_prober, mid, hi, depth + 1, missing)


def meet(slip: Slip, socket) -> int:
    """Perform one handoff contact; return total application bytes exchanged.

    Only points present on the peer's slip are imported, in one atomic batch.
    Hits confirmed locally after cutting the slip are retained untouched.
    Nothing is committed if the protocol fails partway through.
    """
    if not isinstance(slip, Slip) or not slip.alive:
        raise MeetError("spotplate: slip is invalid or already expired")
    plate = slip._plate()
    if plate is None:
        raise MeetError("spotplate: owning plate is gone")
    with plate._lock:
        plate._check_open()
        local_snapshot = frozenset(slip.points)

    wire = _Wire(socket)
    nonce = os.urandom(8)
    wire.send(GREETING_MAGIC + bytes((PROTOCOL_VERSION,)) + nonce)
    greeting = wire.recv(GREETING_LEN)
    if greeting[:2] != GREETING_MAGIC + bytes((PROTOCOL_VERSION,)):
        raise MeetError("spotplate: incompatible peer greeting")
    peer_nonce = greeting[2:]
    if peer_nonce == nonce:
        raise MeetError("spotplate: nonce collision; retry the contact")
    i_am_prober = nonce < peer_nonce

    trie = Trie(local_snapshot)
    missing: list[int] = []
    _reconcile(wire, trie, i_am_prober, 0, 65536, 0, missing)

    with plate._lock:
        plate._check_open()
        if missing:
            bm = bytearray(plate.bitmap)
            for p in missing:
                byte_idx, bit = divmod(p, 8)
                bm[byte_idx] |= 1 << bit
            plate._atomic_commit_locked(bm)
    return wire.total
