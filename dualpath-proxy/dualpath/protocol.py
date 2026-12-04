"""Dual-path reliable byte-stream protocol.

Frames are carried as single UDP datagrams on each path leg (real loopback
sockets).  The same sequence space (byte offsets of the logical stream) is
shared by both paths, so the receiver can deduplicate and reorder frames that
arrive via the primary, the backup, or a late replay of the old path.

Wire header (big-endian, 15 bytes)::

    magic   u16  = 0x5044 ("PD")
    version u8   = 1
    type    u8   1=DATA 2=ACK 3=FIN
    flags   u8   bit0 RETX, bit1 REPLICA
    seq     u32  DATA: payload start offset; FIN: total stream length
    ack     u32  ACK: cumulative receiver next-expected offset
    plen    u16  payload length

ACK payload is a list of SACK blocks: repeated ``>II`` (start, end) byte
ranges of data already received out of order.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

MAGIC = 0x5044
VERSION = 1
HEADER_STRUCT = struct.Struct(">HBBBIIH")
HEADER_SIZE = HEADER_STRUCT.size  # 15

DATA = 1
ACK = 2
FIN = 3

FLAG_RETX = 0x01
FLAG_REPLICA = 0x02

MSS_DEFAULT = 1024
MAX_SACK_BLOCKS = 16


class ProtocolError(ValueError):
    pass


@dataclass(frozen=True)
class Frame:
    ftype: int
    seq: int = 0
    ack: int = 0
    flags: int = 0
    payload: bytes = b""

    @property
    def wire_len(self) -> int:
        return HEADER_SIZE + len(self.payload)


def encode_frame(ftype: int, seq: int = 0, ack: int = 0,
                 payload: bytes = b"", flags: int = 0) -> bytes:
    if len(payload) > 0xFFFF:
        raise ProtocolError("payload too long")
    return HEADER_STRUCT.pack(
        MAGIC, VERSION, ftype, flags,
        seq & 0xFFFFFFFF, ack & 0xFFFFFFFF, len(payload),
    ) + payload


def decode_frame(datagram: bytes) -> Frame:
    if len(datagram) < HEADER_SIZE:
        raise ProtocolError(f"datagram too short: {len(datagram)}")
    magic, version, ftype, flags, seq, ack, plen = HEADER_STRUCT.unpack(
        datagram[:HEADER_SIZE]
    )
    if magic != MAGIC:
        raise ProtocolError(f"bad magic 0x{magic:04x}")
    if version != VERSION:
        raise ProtocolError(f"unsupported version {version}")
    if len(datagram) < HEADER_SIZE + plen:
        raise ProtocolError("truncated payload")
    payload = datagram[HEADER_SIZE:HEADER_SIZE + plen]
    return Frame(ftype=ftype, seq=seq, ack=ack, flags=flags, payload=payload)


def parse_sack(payload: bytes) -> list[tuple[int, int]]:
    blocks: list[tuple[int, int]] = []
    for off in range(0, len(payload) - len(payload) % 8, 8):
        start, end = struct.unpack_from(">II", payload, off)
        if end > start:
            blocks.append((start, end))
    return blocks[:MAX_SACK_BLOCKS]


def build_sack(blocks: list[tuple[int, int]]) -> bytes:
    out = bytearray()
    for start, end in blocks[:MAX_SACK_BLOCKS]:
        out += struct.pack(">II", start & 0xFFFFFFFF, end & 0xFFFFFFFF)
    return bytes(out)


def merge_ranges(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Merge adjacent/overlapping [start, end) ranges, sorted."""
    if not ranges:
        return []
    ranges = sorted(ranges)
    merged: list[list[int]] = [list(ranges[0])]
    for start, end in ranges[1:]:
        if start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return [(s, e) for s, e in merged]
