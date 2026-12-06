"""Length-delimited wire framing for DATA and ACK frames.

Wire layout (all integers big-endian)::

    +-----------+--------------------------------------------------+
    | length u32 | frame body (length bytes, CRC included)          |
    +-----------+--------------------------------------------------+

    frame body:
      magic     2 bytes  b"MG"
      version   1 byte   1
      type      1 byte   1 = DATA, 2 = ACK, 3 = CONTROL
      flags     1 byte   bit 0 = last segment of a message
      stream    u32
      message   u64
      seq       u32      DATA: segment index; ACK: cumulative acked count;
                         CONTROL: command id
      total     u32      DATA: number of segments; ACK/CONTROL: 0
      paylen    u32      DATA: payload length; CONTROL: 1 (command byte)
      payload   paylen bytes
      crc32     u32      over magic..payload
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

MAGIC = b"MG"
VERSION = 1

DATA = 1
ACK = 2
CONTROL = 3

FLAG_LAST = 0x01

CTRL_PAUSE = 1
CTRL_RESUME = 2
CTRL_CLOSE = 3

CONTROL_NAMES = {CTRL_PAUSE: "pause", CTRL_RESUME: "resume", CTRL_CLOSE: "close"}

# > 2s B B B I Q I I I
_HEADER = struct.Struct(">2sBBB I Q I I I")
_CRC = struct.Struct(">I")
_HEADER_SIZE = _HEADER.size
_MAX_PAYLOAD_DEFAULT = 4 * 1024 * 1024


class ProtocolError(ValueError):
    """Raised when a frame violates the wire contract."""


@dataclass(frozen=True, slots=True)
class Frame:
    type: int
    stream_id: int
    message_id: int
    seq: int
    total: int
    flags: int
    payload: bytes

    @property
    def is_last(self) -> bool:
        return bool(self.flags & FLAG_LAST)


def _pack(
    ftype: int,
    stream_id: int,
    message_id: int,
    seq: int,
    total: int,
    flags: int,
    payload: bytes,
) -> bytes:
    if not 0 <= stream_id <= 0xFFFFFFFF:
        raise ProtocolError("stream_id out of range")
    if not 0 <= message_id <= 0xFFFFFFFFFFFFFFFF:
        raise ProtocolError("message_id out of range")
    if not 0 <= seq <= 0xFFFFFFFF or not 0 <= total <= 0xFFFFFFFF:
        raise ProtocolError("seq/total out of range")
    if len(payload) > 0xFFFFFFFF:
        raise ProtocolError("payload too large")
    header = _HEADER.pack(
        MAGIC, VERSION, ftype, flags, stream_id, message_id, seq, total, len(payload)
    )
    frame = header + payload
    crc = zlib.crc32(frame) & 0xFFFFFFFF
    body = frame + _CRC.pack(crc)
    return struct.pack(">I", len(body)) + body


def encode_data(
    stream_id: int,
    message_id: int,
    seq: int,
    total: int,
    payload: bytes,
    *,
    last: bool,
) -> bytes:
    if total < 1 or seq >= total:
        raise ProtocolError("invalid segment index")
    if last != (seq == total - 1):
        raise ProtocolError("LAST flag must agree with seq/total")
    flags = FLAG_LAST if last else 0
    return _pack(DATA, stream_id, message_id, seq, total, flags, payload)


def encode_ack(stream_id: int, message_id: int, acked_upto: int) -> bytes:
    """Cumulative ack: segments with index < acked_upto are acknowledged."""
    if acked_upto < 0:
        raise ProtocolError("negative ack")
    return _pack(ACK, stream_id, message_id, acked_upto, 0, 0, b"")


def encode_control(stream_id: int, command: int) -> bytes:
    if command not in CONTROL_NAMES:
        raise ProtocolError(f"unknown control command {command}")
    return _pack(CONTROL, stream_id, 0, command, 0, 0, bytes([command]))


class FrameDecoder:
    """Incremental decoder tolerant of arbitrary byte boundaries."""

    def __init__(self, max_payload: int = _MAX_PAYLOAD_DEFAULT) -> None:
        self.max_payload = max_payload
        self._buf = bytearray()
        self.frames_decoded = 0
        self.bytes_consumed = 0

    @property
    def buffered(self) -> int:
        return len(self._buf)

    def feed(self, data: bytes | bytearray) -> list[Frame]:
        self._buf.extend(data)
        out: list[Frame] = []
        max_body = _HEADER_SIZE + self.max_payload + _CRC.size
        while True:
            if len(self._buf) < 4:
                break
            (body_len,) = struct.unpack(">I", self._buf[:4])
            if body_len < _HEADER_SIZE + _CRC.size:
                raise ProtocolError(f"frame body too short: {body_len}")
            if body_len > max_body:
                raise ProtocolError(f"frame body too large: {body_len}")
            if len(self._buf) < 4 + body_len:
                break
            body = bytes(self._buf[4 : 4 + body_len])
            del self._buf[: 4 + body_len]
            out.append(self._parse(body, body_len))
            self.frames_decoded += 1
            self.bytes_consumed += 4 + body_len
        return out

    def _parse(self, body: bytes, body_len: int) -> Frame:
        if body_len < _HEADER_SIZE + _CRC.size:
            raise ProtocolError("short frame")
        frame, crc_bytes = body[:-_CRC.size], body[-_CRC.size:]
        (want,) = _CRC.unpack(crc_bytes)
        got = zlib.crc32(frame) & 0xFFFFFFFF
        if got != want:
            raise ProtocolError(f"crc mismatch: got {got:#x}, want {want:#x}")
        (
            magic,
            version,
            ftype,
            flags,
            stream_id,
            message_id,
            seq,
            total,
            paylen,
        ) = _HEADER.unpack(frame[: _HEADER_SIZE])
        if magic != MAGIC:
            raise ProtocolError("bad magic")
        if version != VERSION:
            raise ProtocolError(f"unsupported version {version}")
        if ftype not in (DATA, ACK, CONTROL):
            raise ProtocolError(f"unknown frame type {ftype}")
        payload = frame[_HEADER_SIZE:]
        if len(payload) != paylen:
            raise ProtocolError("payload length mismatch")
        if ftype == DATA:
            if total < 1 or seq >= total:
                raise ProtocolError("invalid DATA seq/total")
            if flags & FLAG_LAST:
                if seq != total - 1:
                    raise ProtocolError("LAST flag set on non-final segment")
            elif seq == total - 1:
                raise ProtocolError("final segment missing LAST flag")
        elif ftype == ACK:
            if payload:
                raise ProtocolError("ACK must not carry payload")
            if total != 0:
                raise ProtocolError("ACK total must be 0")
            if flags:
                raise ProtocolError("ACK flags must be 0")
            if message_id == 0:
                raise ProtocolError("ACK must name a message")
        else:  # CONTROL
            if total != 0 or flags:
                raise ProtocolError("CONTROL must not set total/flags")
            if message_id != 0:
                raise ProtocolError("CONTROL message_id must be 0")
            if seq not in CONTROL_NAMES:
                raise ProtocolError(f"unknown control command {seq}")
            if payload != bytes([seq]):
                raise ProtocolError("CONTROL payload must echo the command byte")
        return Frame(ftype, stream_id, message_id, seq, total, flags, payload)
