"""Tests for the dual-path proxy core.

Run from the project root:
    python -m unittest discover -s tests -v

The scenario tests wire the real SenderEngine/ReceiverEngine together through
an in-process ScriptedPath that reproduces delay, cut (hold), and replay of
the old path -- the same failure model as the subprocess benchmark, but fast
and deterministic.
"""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dualpath.engine import ReceiverEngine, SenderEngine  # noqa: E402
from dualpath.metrics import check_retx_never_acked  # noqa: E402
from dualpath.protocol import (  # noqa: E402
    ACK, DATA, FIN, FLAG_REPLICA, FLAG_RETX,
    build_sack, decode_frame, encode_frame, parse_sack,
)
from dualpath.util import JsonlLog  # noqa: E402


def run_async(coro, timeout: float = 25.0):
    return asyncio.run(asyncio.wait_for(coro, timeout=timeout))


class CodecTests(unittest.TestCase):
    def test_roundtrip_data_and_sack(self):
        payload = bytes(range(256)) * 4
        frame = encode_frame(DATA, seq=12345, flags=FLAG_RETX, payload=payload)
        decoded = decode_frame(frame)
        self.assertEqual(decoded.ftype, DATA)
        self.assertEqual(decoded.seq, 12345)
        self.assertEqual(decoded.flags, FLAG_RETX)
        self.assertEqual(decoded.payload, payload)

        sack = build_sack([(100, 200), (300, 500), (300, 500)])
        blocks = parse_sack(sack)
        self.assertIn((100, 200), blocks)
        self.assertIn((300, 500), blocks)

    def test_rejects_bad_magic(self):
        with self.assertRaises(Exception):
            decode_frame(b"xx" + b"\x01" * 20)


class ReceiverReassemblyTests(unittest.TestCase):
    def _make(self, log):
        out = bytearray()
        eof = []
        eng = ReceiverEngine(
            log,
            send_ack_fn=lambda frame, path: None,
            deliver_fn=out.extend,
            eof_fn=lambda: eof.append(1),
        )
        return eng, out, eof

    def test_out_of_order_dup_and_late_replay(self):
        with tempfile.TemporaryDirectory() as td:
            log = JsonlLog(Path(td) / "t.jsonl", "test")
            eng, out, eof = self._make(log)
            # 2-byte segments of "abcdefgh"; arrive 2 and 6 first (holes).
            eng.on_datagram(encode_frame(DATA, seq=2, payload=b"cd"), "primary")
            eng.on_datagram(encode_frame(DATA, seq=6, payload=b"gh"), "backup")
            self.assertEqual(bytes(out), b"")
            self.assertEqual(eng.recv_next, 0)
            # seq 0 delivers ab and drains seq 2 (cd), then stops at hole 4.
            eng.on_datagram(encode_frame(DATA, seq=0, payload=b"ab"), "primary")
            self.assertEqual(bytes(out), b"abcd")
            self.assertEqual(eng.recv_next, 4)
            # Late old-path copy of already-delivered seq 2 -> duplicate.
            eng.on_datagram(encode_frame(DATA, seq=2, payload=b"cd",
                                         flags=FLAG_RETX), "primary")
            # Duplicate of a buffered segment (seq 6 arrived twice via replay).
            eng.on_datagram(encode_frame(DATA, seq=6, payload=b"gh",
                                         flags=FLAG_REPLICA), "primary")
            self.assertEqual(eng.dup_segments, 2)
            # Fill the last hole -> drains ef then gh.
            eng.on_datagram(encode_frame(DATA, seq=4, payload=b"ef"), "backup")
            self.assertEqual(bytes(out), b"abcdefgh")
            self.assertEqual(eng.recv_next, 8)
            eng.on_datagram(encode_frame(FIN, seq=8), "primary")
            self.assertTrue(eng.done.is_set())
            self.assertEqual(eof, [1])
            log.close()


class SenderStateTests(unittest.TestCase):
    def test_late_ack_does_not_regress_window(self):
        with tempfile.TemporaryDirectory() as td:
            log = JsonlLog(Path(td) / "t.jsonl", "test")
            sent = []
            eng = SenderEngine(log, lambda f, p: sent.append((decode_frame(f), p)),
                               mode="timeout", mss=1024, window=4, rto_ms=1000)
            eng.feed(b"x" * 3000)
            eng.finish_feed()
            # Drain synchronously via the loop body is not running; call directly:
            eng._drain_new()
            self.assertEqual(len(eng.outstanding), 3)  # 1024+1024+952
            eng.on_ack_datagram(encode_frame(ACK, ack=3000), "primary")
            self.assertEqual(eng.snd_una, 3000)
            self.assertEqual(eng.outstanding, {})
            # A stale/late ACK with a smaller cumulative value must not move back.
            eng.on_ack_datagram(encode_frame(ACK, ack=1024), "primary")
            self.assertEqual(eng.snd_una, 3000)
            log.close()

    def test_timeout_switch_retransmits_only_unacked(self):
        async def scenario():
            with tempfile.TemporaryDirectory() as td:
                log = JsonlLog(Path(td) / "t.jsonl", "test")
                frames = []

                def send_fn(frame, path):
                    frames.append((decode_frame(frame), path))

                eng = SenderEngine(log, send_fn, mode="timeout",
                                  mss=512, window=8, rto_ms=40)
                await eng.start()
                eng.feed(bytes(i % 256 for i in range(2000)))
                eng.finish_feed()
                # Wait for the RTO-driven switch (no ACKs ever arrive).
                for _ in range(100):
                    if eng.switched:
                        break
                    await asyncio.sleep(0.01)
                self.assertTrue(eng.switched)
                await asyncio.sleep(0.05)
                await eng.stop()

                switch = [json.loads(l) for l in (Path(td) / "t.jsonl").read_text().splitlines()
                          if json.loads(l).get("ev") == "switch"]
                self.assertEqual(len(switch), 1)
                self.assertLessEqual(switch[0]["unacked_count"], 8)
                self.assertEqual(switch[0]["active_path"], "backup")
                retx = [f for f, p in frames if f.flags & FLAG_RETX]
                self.assertTrue(retx)
                for f in retx:
                    self.assertIn(f.seq, switch[0]["unacked_seqs"])
                events = [json.loads(l) for l in (Path(td) / "t.jsonl").read_text().splitlines()]
                self.assertEqual(check_retx_never_acked(events), [])
                log.close()

        run_async(scenario())


class ScriptedPath:
    """In-process dual path with per-path delay and cut/hold/replay."""

    def __init__(self, log):
        self.log = log
        self.fwd = {p: asyncio.Queue() for p in ("primary", "backup")}
        self.rev = {p: asyncio.Queue() for p in ("primary", "backup")}
        self.cut = {"primary": False, "backup": False}
        self.hold_f = {"primary": [], "backup": []}
        self.hold_r = {"primary": [], "backup": []}
        self.tasks: list[asyncio.Task] = []
        self.sender: SenderEngine | None = None
        self.receiver: ReceiverEngine | None = None

    def sender_send(self, frame: bytes, path: str) -> None:
        self.fwd[path].put_nowait(frame)

    def receiver_send(self, frame: bytes, path: str) -> None:
        self.rev[path].put_nowait(frame)

    async def _relay(self, q: asyncio.Queue, path: str, direction: str) -> None:
        hold = self.hold_f[path] if direction == "fwd" else self.hold_r[path]
        while True:
            frame = await q.get()
            if self.cut[path]:
                hold.append(frame)
                continue
            await asyncio.sleep(0.004)
            if self.cut[path]:
                hold.append(frame)
                continue
            if direction == "fwd":
                assert self.receiver is not None
                self.receiver.on_datagram(frame, path)
            else:
                assert self.sender is not None
                self.sender.on_ack_datagram(frame, path)

    def start(self, sender: SenderEngine, receiver: ReceiverEngine) -> None:
        self.sender = sender
        self.receiver = receiver
        for path in ("primary", "backup"):
            self.tasks.append(asyncio.create_task(
                self._relay(self.fwd[path], path, "fwd")))
            self.tasks.append(asyncio.create_task(
                self._relay(self.rev[path], path, "rev")))

    async def cut_and_replay_primary(self, outage_s: float) -> None:
        self.cut["primary"] = True
        await asyncio.sleep(outage_s)
        self.cut["primary"] = False
        for frame in self.hold_f["primary"]:
            await asyncio.sleep(0.002)
            self.receiver.on_datagram(frame, "primary")  # type: ignore[union-attr]
        self.hold_f["primary"].clear()
        for frame in self.hold_r["primary"]:
            await asyncio.sleep(0.002)
            self.sender.on_ack_datagram(frame, "primary")  # type: ignore[union-attr]
        self.hold_r["primary"].clear()

    async def stop(self) -> None:
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


class ScenarioTests(unittest.TestCase):
    def _run_mode(self, mode: str):
        async def scenario():
            size = 20_000
            mss = 512
            fault_at = 4_096
            payload = bytes((i * 37 + (i >> 3)) & 0xFF for i in range(size))
            with tempfile.TemporaryDirectory() as td:
                log_path = Path(td) / "scenario.jsonl"
                log = JsonlLog(log_path, "test")
                harness = ScriptedPath(log)
                out = bytearray()
                receiver = ReceiverEngine(
                    log, harness.receiver_send,
                    deliver_fn=out.extend, eof_fn=lambda: None,
                )

                cut_task: asyncio.Task | None = None
                cut_done = False

                def send_fn(frame: bytes, path: str) -> None:
                    nonlocal cut_task, cut_done
                    if path == "primary" and not cut_done:
                        try:
                            f = decode_frame(frame)
                            if (f.ftype == DATA and f.seq >= fault_at
                                    and not (f.flags & (FLAG_RETX | FLAG_REPLICA))):
                                cut_done = True
                                cut_task = asyncio.create_task(
                                    harness.cut_and_replay_primary(0.15))
                        except Exception:
                            pass
                    harness.sender_send(frame, path)

                sender = SenderEngine(log, send_fn, mode=mode, mss=mss,
                                      window=8, rto_ms=60.0)
                harness.start(sender, receiver)
                await sender.start()
                sender.feed(payload)
                sender.finish_feed()

                await asyncio.wait_for(receiver.done.wait(), timeout=20)
                # Let replay/ACK settle.
                await asyncio.sleep(0.1)
                await sender.stop()
                await harness.stop()
                log.close()

                events = [json.loads(l) for l in log_path.read_text().splitlines()]
                self.assertEqual(bytes(out), payload,
                                 "reassembled stream differs from source")
                self.assertEqual(check_retx_never_acked(events), [])
                switches = [e for e in events if e.get("ev") == "switch"]
                tx = [e for e in events if e.get("ev") == "tx"]
                if mode == "timeout":
                    self.assertEqual(len(switches), 1, "timeout mode must switch once")
                    self.assertEqual(switches[0]["active_path"], "backup")
                    self.assertLessEqual(switches[0]["unacked_count"], 8)
                    self.assertTrue(any(e.get("reason") == "retx-switch" for e in tx))
                else:
                    self.assertEqual(switches, [], "replica mode must not RTO-switch")
                    self.assertTrue(any(e.get("reason") == "replica" for e in tx))
                    # In replica mode "new" data is only sent on the primary.
                    self.assertFalse(any(e.get("path") == "backup"
                                         and e.get("reason") == "new" for e in tx))
                dup_events = [e for e in events if e.get("ev") == "dup"]
                self.assertTrue(dup_events, "late/replayed copies should be deduped")
                return len(events), len(dup_events)

        return run_async(scenario())

    def test_timeout_scenario_recovers_and_only_retx_unacked(self):
        n_ev, n_dup = self._run_mode("timeout")
        print(f"[timeout scenario] events={n_ev} dup_events={n_dup}")

    def test_replica_scenario_recovers_fast_with_duplicates(self):
        n_ev, n_dup = self._run_mode("replica")
        print(f"[replica scenario] events={n_ev} dup_events={n_dup}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
