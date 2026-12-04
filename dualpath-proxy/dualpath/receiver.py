"""Receiver process: dual UDP path sockets + ordered byte-stream sink.

The ReceiverEngine reassembles the shared sequence space (dedup of late
primary copies and proactive backup replicas, reordering of holes), and the
reassembled bytes are written to the single TCP sink connection opened by the
benchmark verifier.  When the stream FIN has been delivered in order the sink
TCP side is closed, giving the verifier a clean EOF after exactly the stream
length.
"""

from __future__ import annotations

import argparse
import asyncio
import signal

from .engine import ReceiverEngine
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


class SinkWriter:
    """TCP sink with a small pre-attach buffer."""

    def __init__(self, log: JsonlLog):
        self.log = log
        self.writer: asyncio.StreamWriter | None = None
        self._pre = bytearray()
        self.written = 0

    def attach(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        if self._pre:
            writer.write(bytes(self._pre))
            self.written += len(self._pre)
            self._pre.clear()

    def write(self, data: bytes) -> None:
        if self.writer is None:
            self._pre.extend(data)
            return
        self.writer.write(data)
        self.written += len(data)

    def close(self) -> None:
        if self.writer is not None:
            try:
                self.writer.close()
            except Exception:
                pass


class Receiver:
    def __init__(self, cfg: RunConfig, log: JsonlLog):
        self.cfg = cfg
        self.log = log
        self.transports: dict[str, asyncio.DatagramTransport] = {}
        self.emu_rev_addr: dict[str, tuple[str, int]] = {}
        self.udp_transports: list[asyncio.BaseTransport] = []
        self.tcp_server: asyncio.AbstractServer | None = None
        self.stop_event = asyncio.Event()
        self.sink = SinkWriter(log)
        self.engine: ReceiverEngine | None = None

    def _send_ack(self, frame: bytes, path: str) -> None:
        self.transports[path].sendto(frame, self.emu_rev_addr[path])

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        for name, lc in self.cfg.links.items():
            proto = PathUdpProtocol(name, self._on_path_datagram)
            sock, rcvbuf, sndbuf = make_udp_socket(lc.ports["rcv_udp"])
            transport, _ = await loop.create_datagram_endpoint(
                lambda p=proto: p, sock=sock,
            )
            self.transports[name] = transport
            self.udp_transports.append(transport)
            self.emu_rev_addr[name] = (self.cfg.host, lc.ports["emu_rev"])
            self.log.event("recv_path_up", path=name,
                           bind=(self.cfg.host, lc.ports["rcv_udp"]),
                           acks_to=self.emu_rev_addr[name],
                           udp_rcvbuf=rcvbuf, udp_sndbuf=sndbuf)

        self.engine = ReceiverEngine(
            self.log, self._send_ack,
            deliver_fn=self.sink.write,
            eof_fn=self.sink.close,
        )

        self.tcp_server = await asyncio.start_server(
            self._handle_sink, self.cfg.host, self.cfg.recv_tcp,
        )
        self.log.event("receiver_ready", sink_tcp=self.cfg.recv_tcp)

    def _on_path_datagram(self, data: bytes, path: str) -> None:
        assert self.engine is not None
        self.engine.on_datagram(data, path)

    async def _handle_sink(self, reader: asyncio.StreamReader,
                           writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        self.sink.attach(writer)
        self.log.event("sink_connected", peer=str(peer))
        try:
            assert self.engine is not None
            await self.engine.done.wait()
            # Give the kernel/asyncio a moment to flush the final bytes.
            try:
                await asyncio.wait_for(writer.drain(), timeout=2.0)
            except Exception:
                pass
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=2.0)
            except Exception:
                pass
            self.log.event("sink_closed", written=self.sink.written)
        except asyncio.CancelledError:
            pass
        finally:
            try:
                writer.close()
            except Exception:
                pass

    async def serve_forever(self) -> None:
        await self.stop_event.wait()

    def stop(self) -> None:
        self.stop_event.set()

    async def shutdown(self) -> None:
        if self.tcp_server is not None:
            self.tcp_server.close()
        for t in self.udp_transports:
            try:
                t.close()
            except Exception:
                pass


async def amain(config_path: str, log_path: str | None) -> None:
    cfg = RunConfig.from_json(config_path)
    log = JsonlLog(log_path, "receiver")
    receiver = Receiver(cfg, log)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, receiver.stop)
        except NotImplementedError:
            pass
    await receiver.start()
    await receiver.serve_forever()
    await receiver.shutdown()
    log.event("receiver_stop")
    log.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="Dual-path receiver")
    ap.add_argument("--config", required=True)
    ap.add_argument("--log", default=None)
    args = ap.parse_args()
    asyncio.run(amain(args.config, args.log))


if __name__ == "__main__":
    main()
