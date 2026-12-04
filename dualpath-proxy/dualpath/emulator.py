"""Local link emulator: real UDP relay sockets with latency/jitter and a
scripted disconnect + replay phase.

Each emulated path consists of two relay endpoints (forward and reverse).
Every datagram is delayed by the link's one-way delay (+- jitter) through a
deadline heap.  A ``cut`` control command flips the link into the outage
state: pending delayed frames are pulled out of the heap and all frames that
arrive while cut are captured into a hold queue (nothing is dropped).  A
``replay`` command re-injects the captured batch through the normal delay
pipeline, so old-path data and ACKs can arrive at the endpoints *after* the
connection has already switched paths.

Control is a newline-delimited JSON TCP service (default port 48030):
    {"cmd": "ping"}
    {"cmd": "cut",    "link": "primary"}
    {"cmd": "replay", "link": "primary"}
"""

from __future__ import annotations

import argparse
import asyncio
import heapq
import json
import random
import signal
from pathlib import Path

from .protocol import decode_frame
from .util import JsonlLog, RunConfig, make_udp_socket, now_ns

# Inter-frame spacing when a held batch is re-injected.  The captured batch
# is released in capture order through the delay pipeline; pacing at 1 ms/frame
# prevents an artificial micro-burst (hundreds of datagrams in a few ms) from
# overflowing the peers' kernel UDP receive buffers — that loss would be a
# harness artifact, not part of the modeled link fault.
REPLAY_PACE_S = 0.001


class DirectionQueue:
    """One direction of one emulated link."""

    def __init__(self, link_name: str, direction: str, cfg, target: tuple[str, int],
                 log: JsonlLog, seed: int, replay_pace_s: float = REPLAY_PACE_S):
        self.link_name = link_name
        self.direction = direction
        self.cfg = cfg
        self.target = target
        self.log = log
        self.rng = random.Random(seed)
        self.replay_pace_s = replay_pace_s
        self.heap: list[tuple[int, int, bytes]] = []
        self.counter = 0
        self.hold: list[tuple[bytes, tuple[str, int]]] = []
        self.state = "up"  # "up" | "cut"
        self.pump_task: asyncio.Task | None = None
        self.transport: asyncio.DatagramTransport | None = None
        self.delivered = 0
        self.held_at_cut = 0

    def sample_delay_ns(self) -> int:
        d = self.cfg.delay_ms + self.rng.uniform(-self.cfg.jitter_ms, self.cfg.jitter_ms)
        return max(0.0, d) * 1_000_000

    def ingest(self, data: bytes) -> None:
        if self.state == "cut":
            self.hold.append((data, self.target))
            return
        deliver_at = now_ns() + int(self.sample_delay_ns())
        heapq.heappush(self.heap, (deliver_at, self.counter, data))
        self.counter += 1
        self._ensure_pump()

    def _ensure_pump(self) -> None:
        if self.pump_task is None or self.pump_task.done():
            self.pump_task = asyncio.create_task(self._pump())

    async def _pump(self) -> None:
        try:
            while self.heap and self.state == "up":
                deliver_at, _, data = self.heap[0]
                wait_s = (deliver_at - now_ns()) / 1e9
                if wait_s > 0:
                    await asyncio.sleep(wait_s)
                if self.state != "up":
                    return  # cut() owns the heap now
                _, _, data = heapq.heappop(self.heap)
                self._deliver(data)
        except asyncio.CancelledError:
            raise
        finally:
            if not self.heap:
                self.pump_task = None

    def _deliver(self, data: bytes) -> None:
        if self.transport is None:
            return
        self.transport.sendto(data, self.target)
        self.delivered += 1
        ftype = seq = 0
        try:
            frame = decode_frame(data)
            ftype, seq = frame.ftype, frame.seq
        except Exception:
            pass
        self.log.event("relay", link=self.link_name, dir=self.direction,
                       ftype=ftype, seq=seq, len=len(data))

    def cut(self) -> int:
        """Stop forwarding; capture every pending/in-flight frame."""
        self.state = "cut"
        if self.pump_task is not None:
            self.pump_task.cancel()
            self.pump_task = None
        items = sorted(self.heap, key=lambda item: item[1])
        self.heap.clear()
        for _, _, data in items:
            self.hold.append((data, self.target))
        self.held_at_cut = len(self.hold)
        return len(items)

    def replay(self) -> tuple[int, int]:
        """Release the captured batch back through the delay pipeline.

        Frames keep capture order and each gets a fresh link delay; a small
        per-frame pacing offset spreads the batch so the real loopback sockets
        never see an artificial micro-burst.
        """
        held = self.hold
        self.hold = []
        self.state = "up"
        now = now_ns()
        pace_ns = int(self.replay_pace_s * 1_000_000_000)
        n_bytes = 0
        for i, (data, target) in enumerate(held):
            n_bytes += len(data)
            deliver_at = now + i * pace_ns + int(self.sample_delay_ns())
            heapq.heappush(self.heap, (deliver_at, self.counter, data))
            self.counter += 1
        self._ensure_pump()
        return len(held), n_bytes


class RelayProtocol(asyncio.DatagramProtocol):
    def __init__(self, queue: DirectionQueue, log: JsonlLog):
        self.queue = queue
        self.log = log

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.queue.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        self.queue.ingest(data)

    def error_received(self, exc: Exception) -> None:
        self.log.event("relay_error", queue=self.queue.direction, error=repr(exc))


class Emulator:
    def __init__(self, cfg: RunConfig, log: JsonlLog):
        self.cfg = cfg
        self.log = log
        self.links: dict[str, dict[str, DirectionQueue]] = {}
        self.transports: list[asyncio.BaseTransport] = []
        self.stop_event = asyncio.Event()

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        for name, lc in self.cfg.links.items():
            ports = lc.ports
            fwd = DirectionQueue(
                name, "fwd", lc, (self.cfg.host, ports["rcv_udp"]),
                self.log, seed=lc.seed,
            )
            rev = DirectionQueue(
                name, "rev", lc, (self.cfg.host, ports["proxy_udp"]),
                self.log, seed=lc.seed + 1000,
            )
            self.links[name] = {"fwd": fwd, "rev": rev}
            sock_f, rcv_f, snd_f = make_udp_socket(ports["emu_fwd"])
            tf, _ = await loop.create_datagram_endpoint(
                lambda q=fwd: RelayProtocol(q, self.log), sock=sock_f,
            )
            sock_r, rcv_r, snd_r = make_udp_socket(ports["emu_rev"])
            tr, _ = await loop.create_datagram_endpoint(
                lambda q=rev: RelayProtocol(q, self.log), sock=sock_r,
            )
            self.transports.extend([tf, tr])
            self.log.event("emu_link_up", link=name,
                           delay_ms=lc.delay_ms, jitter_ms=lc.jitter_ms,
                           ports=ports,
                           udp_rcvbuf=rcv_f, udp_sndbuf=snd_f,
                           rev_udp_rcvbuf=rcv_r, rev_udp_sndbuf=snd_r)
        server = await asyncio.start_server(self._handle_ctrl,
                                             self.cfg.host, self.cfg.ctrl_tcp)
        self.transports.append(server)
        self.log.event("emu_ready", ctrl_port=self.cfg.ctrl_tcp,
                       links=list(self.cfg.links))

    async def serve_forever(self) -> None:
        await self.stop_event.wait()

    def stop(self) -> None:
        self.stop_event.set()
        for t in self.transports:
            try:
                t.close()
            except Exception:
                pass

    async def _handle_ctrl(self, reader: asyncio.StreamReader,
                           writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    req = json.loads(line.decode("utf-8"))
                except Exception as exc:
                    await self._reply(writer, {"ok": False, "error": f"bad json: {exc}"})
                    continue
                resp = self.dispatch(req)
                await self._reply(writer, resp)
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    @staticmethod
    async def _reply(writer: asyncio.StreamWriter, obj: dict) -> None:
        writer.write(json.dumps(obj).encode("utf-8") + b"\n")
        await writer.drain()

    def dispatch(self, req: dict) -> dict:
        cmd = req.get("cmd")
        if cmd == "ping":
            return {"ok": True, "cmd": "ping", "ts_ns": now_ns()}
        if cmd in ("cut", "replay"):
            name = req.get("link", "primary")
            if name not in self.links:
                return {"ok": False, "error": f"unknown link {name!r}"}
            pair = self.links[name]
            ts = now_ns()
            if cmd == "cut":
                moved = {d: pair[d].cut() for d in ("fwd", "rev")}
                self.log.event("cut", link=name, ts_ns=ts,
                               pending_moved=moved,
                               hold_frames={d: len(pair[d].hold) for d in ("fwd", "rev")})
                return {"ok": True, "cmd": "cut", "link": name, "ts_ns": ts,
                        "pending_moved": moved}
            counts = {}
            for d in ("fwd", "rev"):
                frames, nbytes = pair[d].replay()
                counts[d] = {"frames": frames, "bytes": nbytes}
            self.log.event("replay", link=name, ts_ns=ts, replayed=counts)
            return {"ok": True, "cmd": "replay", "link": name, "ts_ns": ts,
                    "replayed": counts}
        if cmd == "stats":
            return {"ok": True, "links": {
                n: {d: {"delivered": q[d].delivered, "hold": len(q[d].hold),
                        "heap": len(q[d].heap), "state": q[d].state}
                    for d in ("fwd", "rev")} for n, q in self.links.items()}}
        return {"ok": False, "error": f"unknown cmd {cmd!r}"}


async def amain(config_path: str, log_path: str | None) -> None:
    cfg = RunConfig.from_json(config_path)
    log = JsonlLog(log_path, "emu")
    emu = Emulator(cfg, log)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, emu.stop)
        except NotImplementedError:
            pass
    await emu.start()
    await emu.serve_forever()
    emu.stop()
    log.event("emu_stop")
    log.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="Dual-path link emulator")
    ap.add_argument("--config", required=True)
    ap.add_argument("--log", default=None)
    args = ap.parse_args()
    asyncio.run(amain(args.config, args.log))


if __name__ == "__main__":
    main()
