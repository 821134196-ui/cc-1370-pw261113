"""Shared utilities: monotonic clock, JSONL event logger, run config."""

from __future__ import annotations

import json
import os
import socket
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

HOST = "127.0.0.1"

# Requested UDP socket buffers for every real endpoint.  The replay phase can
# release a captured batch as a tight datagram burst; the kernel silently caps
# the request at net.core.rmem_max/wmem_max, but the enlarged buffer plus
# paced replay keeps the experiment loss-free on the loopback stack.
UDP_RCVBUF = 4 * 1024 * 1024
UDP_SNDBUF = 4 * 1024 * 1024

# Fixed local port plan (one benchmark batch owns the machine; bench cleans up
# stray processes between runs).
PROXY_TCP_PORT = 48000      # client -> dual-path proxy (single TCP connection)
RECV_TCP_PORT = 48001       # receiver -> benchmark sink (ordered byte stream)
CTRL_TCP_PORT = 48030       # emulator control channel (cut / replay)

# Per link: proxy-bound UDP, emulator forward ingress, receiver-bound UDP,
# emulator reverse ingress.
PRIMARY_PORTS = {"proxy_udp": 48010, "emu_fwd": 48011,
                 "rcv_udp": 48012, "emu_rev": 48013}
BACKUP_PORTS = {"proxy_udp": 48020, "emu_fwd": 48021,
                "rcv_udp": 48022, "emu_rev": 48023}


def now_ns() -> int:
    """System-wide monotonic clock; comparable across local processes."""
    return time.monotonic_ns()


def make_udp_socket(port: int, *, rcvbuf: int = UDP_RCVBUF,
                    sndbuf: int = UDP_SNDBUF) -> tuple[socket.socket, int, int]:
    """Create a non-blocking UDP socket bound to ``(HOST, port)`` with large
    kernel buffers.  Returns ``(socket, actual_rcvbuf, actual_sndbuf)``; the
    actual values are what ``getsockopt`` reports after kernel capping."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    except OSError:
        pass
    for opt, size in ((socket.SO_RCVBUF, rcvbuf), (socket.SO_SNDBUF, sndbuf)):
        try:
            sock.setsockopt(socket.SOL_SOCKET, opt, size)
        except OSError:
            pass
    sock.bind((HOST, port))
    sock.setblocking(False)
    actual_rcv = int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))
    actual_snd = int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF))
    return sock, actual_rcv, actual_snd


class JsonlLog:
    """Append-only JSON Lines event log; every line is flushed immediately."""

    def __init__(self, path: str | os.PathLike[str] | None, component: str = ""):
        self.path = Path(path) if path else None
        self.component = component
        self._fh = None
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = self.path.open("a", encoding="utf-8", buffering=1)

    def event(self, ev: str, **fields: Any) -> dict[str, Any]:
        rec = {"ev": ev, "ts_ns": now_ns()}
        if self.component:
            rec["comp"] = self.component
        rec.update(fields)
        if self._fh is not None:
            self._fh.write(json.dumps(rec, separators=(",", ":")) + "\n")
            self._fh.flush()
        return rec

    def close(self) -> None:
        if self._fh is not None:
            try:
                self._fh.close()
            except OSError:
                pass


@dataclass
class LinkConfig:
    name: str
    ports: dict[str, int]
    delay_ms: float
    jitter_ms: float
    seed: int


@dataclass
class RunConfig:
    mode: str = "timeout"            # "timeout" | "replica"
    host: str = HOST
    proxy_tcp: int = PROXY_TCP_PORT
    recv_tcp: int = RECV_TCP_PORT
    ctrl_tcp: int = CTRL_TCP_PORT
    mss: int = 1024
    window: int = 12                 # max unacked segments (the short window)
    rto_ms: float = 120.0
    size: int = 262_144              # stream bytes
    fault_at: int = 65_536          # inject cut when seq >= fault_at is sent
    outage_ms: float = 450.0        # primary stays cut before replay
    seed: int = 20261205
    links: dict[str, LinkConfig] = field(default_factory=dict)

    @staticmethod
    def default() -> "RunConfig":
        return RunConfig(links={
            "primary": LinkConfig("primary", dict(PRIMARY_PORTS),
                                  delay_ms=8.0, jitter_ms=2.0, seed=101),
            "backup": LinkConfig("backup", dict(BACKUP_PORTS),
                                 delay_ms=30.0, jitter_ms=5.0, seed=202),
        })

    def to_json(self, path: str | Path) -> None:
        Path(path).write_text(
            json.dumps(asdict(self), indent=2, sort_keys=True), encoding="utf-8"
        )

    @staticmethod
    def from_json(path: str | Path) -> "RunConfig":
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        links = {name: LinkConfig(**lc) for name, lc in raw.pop("links").items()}
        return RunConfig(links=links, **raw)
