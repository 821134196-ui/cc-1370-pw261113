"""Dual-path data proxy process.

Exposes a single local TCP listener (``proxy_tcp``) for the data source.  The
byte stream is segmented into the shared sequence space and driven by
``SenderEngine`` over two real UDP sockets, one per path, each sending into the
link emulator's forward ingress.  ACKs return on the same path socket from
the emulator's reverse relay.
"""

from __future__ import annotations

import argparse
import asyncio
import signal

from .engine import SenderEngine
from .util import JsonlLog, RunConfig, make_udp_socket


class PathUdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, path: str, on_datagram):
        self.path = path
        self._on_datagram = on_datagram
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        self._on_datagram(data, self.path)

    def error_received(self, exc: Exception) -> None:
        pass


class Proxy:
    def __init__(self, cfg: RunConfig, log: JsonlLog):
        self.cfg = cfg
        self.log = log
        self.transports: dict[str, asyncio.DatagramTransport] = {}
        self.emu_fwd_addr: dict[str, tuple[str, int]] = {}
        self.udp_transports: list[asyncio.BaseTransport] = []
        self.tcp_server: asyncio.AbstractServer | None = None
        self.stop_event = asyncio.Event()
        self.engine: SenderEngine | None = None

    def _send_path(self, frame: bytes, path: str) -> None:
        transport = self.transports[path]
        transport.sendto(frame, self.emu_fwd_addr[path])

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        for name, lc in self.cfg.links.items():
            addr = (self.cfg.host, lc.ports["proxy_udp"])
            proto = PathUdpProtocol(name, self._on_path_datagram)
            sock, rcvbuf, sndbuf = make_udp_socket(lc.ports["proxy_udp"])
            transport, _ = await loop.create_datagram_endpoint(
                lambda p=proto: p, sock=sock,
            )
            self.transports[name] = transport
            self.udp_transports.append(transport)
            self.emu_fwd_addr[name] = (self.cfg.host, lc.ports["emu_fwd"])
            self.log.event("proxy_path_up", path=name, bind=addr,
                           sends_to=self.emu_fwd_addr[name],
                           udp_rcvbuf=rcvbuf, udp_sndbuf=sndbuf)

        self.engine = SenderEngine(
            self.log, self._send_path,
            mode=self.cfg.mode, mss=self.cfg.mss, window=self.cfg.window,
            rto_ms=self.cfg.rto_ms,
        )
        await self.engine.start()

        self.tcp_server = await asyncio.start_server(
            self._handle_client, self.cfg.host, self.cfg.proxy_tcp,
        )
        self.log.event("proxy_ready", tcp_port=self.cfg.proxy_tcp,
                       mode=self.cfg.mode, mss=self.cfg.mss,
                       window=self.cfg.window, rto_ms=self.cfg.rto_ms)

    def _on_path_datagram(self, data: bytes, path: str) -> None:
        assert self.engine is not None
        self.engine.on_ack_datagram(data, path)

    async def _handle_client(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        self.log.event("client_connected", peer=str(peer))
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    break
                assert self.engine is not None
                self.engine.feed(chunk)
            assert self.engine is not None
            self.engine.finish_feed()
            self.log.event("client_eof", total=self.engine.total,
                           snd_nxt=self.engine.snd_nxt)
            await self.stop_event.wait()
        except (ConnectionResetError, BrokenPipeError, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def serve_forever(self) -> None:
        await self.stop_event.wait()

    def stop(self) -> None:
        self.stop_event.set()

    async def shutdown(self) -> None:
        if self.engine is not None:
            await self.engine.stop()
        if self.tcp_server is not None:
            self.tcp_server.close()
        for t in self.udp_transports:
            try:
                t.close()
            except Exception:
                pass


async def amain(config_path: str, log_path: str | None) -> None:
    cfg = RunConfig.from_json(config_path)
    log = JsonlLog(log_path, "proxy")
    proxy = Proxy(cfg, log)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, proxy.stop)
        except NotImplementedError:
            pass
    await proxy.start()
    await proxy.serve_forever()
    await proxy.shutdown()
    log.event("proxy_stop")
    log.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="Dual-path data proxy")
    ap.add_argument("--config", required=True)
    ap.add_argument("--log", default=None)
    args = ap.parse_args()
    asyncio.run(amain(args.config, args.log))


if __name__ == "__main__":
    main()
