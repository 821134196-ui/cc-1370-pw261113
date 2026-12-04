"""Reliable ordered-byte-stream engines shared by the proxy and the test harness.

SenderEngine implements the path-sending side of the dual-path proxy:

* one shared byte sequence space for the whole logical connection;
* a bounded send window of unacknowledged segments;
* cumulative ACK + SACK processing (late/duplicate ACKs are harmless because
  state only advances monotonically and SACK marks exactly received ranges);
* ``timeout`` policy: primary only until the head segment's RTO expires, then
  switch the active path to backup and retransmit **only** the segments still
  unacknowledged (SACK-aware), plus selective per-segment RTO repairs;
* ``replica`` policy: every new segment is sent on the primary and a proactive
  copy of the same short window is sent on the backup path (bounded window,
  never a whole-stream resend).

ReceiverEngine reassembles by sequence number, buffers holes, deduplicates
late/replayed copies, and emits ACKs (cumulative + SACK) back along the path
the triggering frame arrived on.
"""

from __future__ import annotations

import asyncio
import traceback
from collections import deque
from dataclasses import dataclass
from typing import Callable, Optional

from .protocol import (
    ACK, DATA, FIN, FLAG_REPLICA, FLAG_RETX, Frame,
    build_sack, decode_frame, encode_frame, merge_ranges, parse_sack,
)
from .util import JsonlLog, now_ns

SendFn = Callable[[bytes, str], None]
DeliverFn = Callable[[bytes], None]
EofFn = Callable[[], None]


@dataclass
class Segment:
    seq: int
    data: bytes
    tx_count: int = 0
    last_tx_ns: int = 0
    acked: bool = False

    @property
    def end(self) -> int:
        return self.seq + len(self.data)


class SenderEngine:
    def __init__(self, log: JsonlLog, send_fn: SendFn, *,
                 mode: str = "timeout", mss: int = 1024, window: int = 12,
                 rto_ms: float = 120.0, clock: Callable[[], int] = now_ns):
        if mode not in ("timeout", "replica"):
            raise ValueError(f"unknown mode {mode!r}")
        self.log = log
        self.send_fn = send_fn
        self.mode = mode
        self.mss = mss
        self.window = max(1, window)
        self.rto_ns = int(rto_ms * 1_000_000)
        self.clock = clock

        self.pending: deque[object] = deque()   # Segment or ("fin", total)
        self.outstanding: dict[int, Segment] = {}
        self._buf = bytearray()
        self.snd_nxt = 0
        self.snd_una = 0
        self.total: Optional[int] = None

        self.active_path = "primary"
        self.switched = False
        self._stop = False
        self._event: Optional[asyncio.Event] = None
        self._task: Optional[asyncio.Task] = None

        self.violations: list[dict] = []

    # ---------------------------------------------------------------- feeding
    def feed(self, data: bytes) -> None:
        """Append raw stream bytes; split into MSS-sized segments."""
        if not data:
            return
        self._buf.extend(data)
        while len(self._buf) >= self.mss:
            chunk = bytes(self._buf[:self.mss])
            del self._buf[:self.mss]
            seg = Segment(seq=self.snd_nxt, data=chunk)
            self.snd_nxt += len(chunk)
            self.pending.append(seg)
        self._wake()

    def finish_feed(self) -> None:
        """Call after the upstream (client) half-closes."""
        if self._buf:
            chunk = bytes(self._buf)
            self._buf.clear()
            seg = Segment(seq=self.snd_nxt, data=chunk)
            self.snd_nxt += len(chunk)
            self.pending.append(seg)
        self.total = self.snd_nxt
        self.pending.append(("fin", self.total))
        self._wake()

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        self._event = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name="sender-loop")

    async def stop(self) -> None:
        self._stop = True
        self._wake()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=2.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()

    def _wake(self) -> None:
        if self._event is not None:
            self._event.set()

    # ------------------------------------------------------------------ loop
    async def _run(self) -> None:
        try:
            while not self._stop:
                self._drain_new()
                self._timeouts()
                assert self._event is not None
                try:
                    await asyncio.wait_for(self._event.wait(), timeout=0.005)
                    self._event.clear()
                except asyncio.TimeoutError:
                    pass
        except Exception:
            self.log.event("sender_loop_error", error=traceback.format_exc())
            raise

    def _drain_new(self) -> None:
        while len(self.outstanding) < self.window and self.pending:
            item = self.pending[0]
            if isinstance(item, tuple) and item[0] == "fin":
                self.pending.popleft()
                self._send_fin(item[1])
                continue
            seg = self.pending.popleft()
            assert isinstance(seg, Segment)
            self.outstanding[seg.seq] = seg
            self._send_new(seg)

    def _send_new(self, seg: Segment) -> None:
        if self.mode == "timeout":
            self._transmit(seg, self.active_path, "new", 0)
        else:  # replica: proactive short-window replication on the standby
            self._transmit(seg, "primary", "new", 0)
            self._transmit(seg, "backup", "replica", FLAG_REPLICA)

    def _send_fin(self, total: int) -> None:
        frame = encode_frame(FIN, seq=total)
        if self.mode == "replica":
            paths = ("primary", "backup")
        else:
            paths = (self.active_path,)
        for path in paths:
            try:
                self.send_fn(frame, path)
            except Exception as exc:  # pragma: no cover - socket guard
                self.log.event("tx_error", kind="fin", path=path, error=repr(exc))
                continue
            self.log.event("tx_fin", seq=total, len=0, wire_len=len(frame),
                           path=path, mode=self.mode)

    def _transmit(self, seg: Segment, path: str, reason: str, flags: int) -> None:
        is_retx = reason.startswith("retx")
        if is_retx:
            # Hard invariant: never (re)send a segment that is already acked.
            if seg.seq not in self.outstanding or seg.acked:
                rec = {"ev": "INVARIANT_VIOLATION", "kind": "retx-acked",
                       "seq": seg.seq, "path": path, "reason": reason}
                self.violations.append(rec)
                self.log.event("INVARIANT_VIOLATION", kind="retx-acked",
                               seq=seg.seq, path=path, reason=reason)
                return
        frame = encode_frame(DATA, seq=seg.seq, payload=seg.data, flags=flags)
        try:
            self.send_fn(frame, path)
        except Exception as exc:  # pragma: no cover - socket guard
            self.log.event("tx_error", seq=seg.seq, path=path,
                           reason=reason, error=repr(exc))
            return
        seg.tx_count += 1
        seg.last_tx_ns = self.clock()
        self.log.event(
            "tx", seq=seg.seq, len=len(seg.data), wire_len=len(frame),
            path=path, reason=reason, flags=flags, tx_count=seg.tx_count,
            mode=self.mode,
        )

    # ------------------------------------------------------------------ ACKs
    def on_ack_datagram(self, datagram: bytes, path: str) -> None:
        try:
            frame = decode_frame(datagram)
        except Exception as exc:
            self.log.event("bad_frame", dir="rx", path=path, error=repr(exc))
            return
        if frame.ftype == ACK:
            self.on_ack(frame, path)

    def on_ack(self, frame: Frame, path: str) -> None:  # noqa: F821 - Frame imported?
        ack = frame.ack
        sacks = parse_sack(frame.payload)
        newly: list[int] = []

        if ack > self.snd_una:
            self.snd_una = ack
        for seq, seg in list(self.outstanding.items()):
            if seg.end <= self.snd_una:
                seg.acked = True
                newly.append(seq)
                del self.outstanding[seq]
        for start, end in sacks:
            for seq, seg in list(self.outstanding.items()):
                if seg.seq >= start and seg.end <= end:
                    seg.acked = True
                    newly.append(seq)
                    del self.outstanding[seq]

        self.log.event(
            "ack", path=path, ack=ack,
            sacks=[[s, e] for s, e in sacks],
            newly_acked=sorted(set(newly)),
            snd_una=self.snd_una, outstanding=len(self.outstanding),
        )
        self._wake()

    # -------------------------------------------------------------- timeouts
    def _timeouts(self) -> None:
        # The replica strategy's recovery is redundancy, not timers; the
        # timeout strategy owns failure detection and path switching.
        if self.mode != "timeout" or not self.outstanding:
            return
        now = self.clock()

        if not self.switched:
            head = min(self.outstanding.values(), key=lambda s: s.seq)
            if now - head.last_tx_ns >= self.rto_ns:
                self._switch_to_backup(head, now)

        # Selective repair of any segment whose own RTO has expired
        # (covers further loss on the new path; in the cut/replay scenario
        # the backup path only adds delay/jitter, so this stays quiet).
        for seg in sorted(self.outstanding.values(), key=lambda s: s.seq):
            if now - seg.last_tx_ns >= self.rto_ns:
                self._transmit(seg, self.active_path,
                               "retx-timeout", FLAG_RETX)

    def _switch_to_backup(self, head: Segment, now: int) -> None:
        self.switched = True
        self.active_path = "backup"
        unacked = sorted(self.outstanding.keys())
        self.log.event(
            "switch", reason="rto", head_seq=head.seq,
            rto_ms=self.rto_ns / 1_000_000, active_path="backup",
            unacked_seqs=unacked, unacked_count=len(unacked),
            ts_deadline_ns=head.last_tx_ns + self.rto_ns,
        )
        # Retransmit exactly the still-unacknowledged window, on the new path.
        for seq in unacked:
            seg = self.outstanding[seq]
            self._transmit(seg, "backup", "retx-switch", FLAG_RETX)
        self._wake()


class ReceiverEngine:
    """Ordered reassembly + dedup + ACK generation."""

    def __init__(self, log: JsonlLog, send_ack_fn: SendFn,
                 deliver_fn: DeliverFn, eof_fn: Optional[EofFn] = None,
                 clock: Callable[[], int] = now_ns):
        self.log = log
        self.send_ack_fn = send_ack_fn
        self.deliver_fn = deliver_fn
        self.eof_fn = eof_fn
        self.clock = clock

        self.recv_next = 0
        self.reorder: dict[int, bytes] = {}
        self.fin_total: Optional[int] = None
        self.done = asyncio.Event()

        self.rx_data_frames = 0
        self.dup_segments = 0
        self.dup_payload_bytes = 0
        self.delivered_bytes = 0

    def on_datagram(self, datagram: bytes, path: str) -> None:
        try:
            frame = decode_frame(datagram)
        except Exception as exc:
            self.log.event("bad_frame", dir="rx", path=path, error=repr(exc))
            return
        if frame.ftype == DATA:
            self.on_data(frame, path)
        elif frame.ftype == FIN:
            self.on_fin(frame, path)

    def on_data(self, frame, path: str) -> None:
        seq = frame.seq
        data = frame.payload
        self.rx_data_frames += 1
        self.log.event("rx_data", path=path, seq=seq, len=len(data),
                       flags=frame.flags)

        if seq < self.recv_next:
            # Already delivered contiguously: late / replayed / replicated copy.
            self.dup_segments += 1
            self.dup_payload_bytes += len(data)
            self.log.event("dup", kind="delivered", path=path, seq=seq,
                           len=len(data), recv_next=self.recv_next)
            self._send_ack(path)
            return

        if seq in self.reorder:
            # Already buffered as a hole-filling segment: duplicate in reorder.
            self.dup_segments += 1
            self.dup_payload_bytes += len(data)
            self.log.event("dup", kind="buffered", path=path, seq=seq,
                           len=len(data))
            self._send_ack(path)
            return

        if seq == self.recv_next:
            self._deliver_chain(seq, data, path)
        else:
            self.reorder[seq] = data
            self.log.event("buffer", path=path, seq=seq, len=len(data),
                           recv_next=self.recv_next, holes=len(self.reorder))
            self._send_ack(path)

    def _deliver_chain(self, seq: int, data: bytes, path: str) -> None:
        cur_seq, cur_data = seq, data
        while True:
            try:
                self.deliver_fn(cur_data)
            except Exception as exc:  # pragma: no cover
                self.log.event("deliver_error", error=repr(exc))
            self.recv_next += len(cur_data)
            self.delivered_bytes += len(cur_data)
            self.log.event("deliver", seq=cur_seq, len=len(cur_data),
                           recv_next=self.recv_next, path=path)
            nxt = self.recv_next
            if nxt in self.reorder:
                cur_seq = nxt
                cur_data = self.reorder.pop(nxt)
                continue
            break
        # ACK follows the path of the frame that triggered in-order delivery.
        self._send_ack(path)
        self._maybe_finish()

    def on_fin(self, frame, path: str) -> None:
        self.fin_total = frame.seq
        self.log.event("rx_fin", path=path, total=frame.seq,
                       recv_next=self.recv_next)
        self._send_ack(path)
        self._maybe_finish()

    def _maybe_finish(self) -> None:
        if (self.fin_total is not None and self.recv_next >= self.fin_total
                and not self.done.is_set()):
            self.done.set()
            self.log.event("receiver_done", total=self.fin_total,
                           recv_next=self.recv_next,
                           dup_segments=self.dup_segments,
                           dup_payload_bytes=self.dup_payload_bytes)
            if self.eof_fn is not None:
                try:
                    self.eof_fn()
                except Exception as exc:  # pragma: no cover
                    self.log.event("eof_error", error=repr(exc))

    def _send_ack(self, path: str) -> None:
        ranges = merge_ranges(
            [(s, s + len(d)) for s, d in self.reorder.items()]
        )
        frame = encode_frame(ACK, ack=self.recv_next, payload=build_sack(ranges))
        try:
            self.send_ack_fn(frame, path)
        except Exception as exc:  # pragma: no cover
            self.log.event("ack_error", path=path, error=repr(exc))
        self.log.event("ack_send", path=path, ack=self.recv_next,
                       sacks=[[s, e] for s, e in ranges])
