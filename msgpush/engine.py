"""Bounded-buffer push gateway with pluggable segment scheduling.

Design notes
------------
* A published payload is split into ``segment_size`` chunks.  The server keeps
  every segment until the client acknowledges it, so ``retained_bytes`` is a
  hard memory bound: a publish that would push a stream past
  ``max_buffer_bytes`` is rejected with :class:`Backpressure` instead of
  growing the queue.
* ``window_segments`` limits how many sent-but-unacked segments may be
  outstanding per stream.  Slow readers therefore throttle the sender rather
  than the server buffering unbounded data.
* Scheduling disciplines (selected per stream and swappable at runtime):
  - ``whole``: segments of one message are sent back to back; later messages
    wait for the head message to finish (non-preemptive FIFO).  This minimises
    *time-to-complete-one-message* but a small message behind a large one
    waits for the whole large payload.
  - ``rr``: one segment per message per rotation.  A small message queued
    behind a large payload is delivered within one rotation instead of after
    the large payload drains.  The large payload stays retained longer, so
    peak retained bytes can be higher -- the fairness/memory trade-off is
    measured in ``experiments``.
* Acknowledgements are cumulative per message (``acked_upto``).  The client
  may ack every segment as it arrives or only when the message is complete;
  the protocol carries the cumulative count either way.  Note: acking only on
  completion requires ``window_segments >= segments of the message`` or the
  stream stalls (see :meth:`Gateway.stalled_streams`).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from . import protocol


class GatewayError(Exception):
    """Base class for gateway failures."""


class UnknownStream(GatewayError):
    pass


class StreamClosed(GatewayError):
    pass


class AckError(GatewayError):
    pass


class Backpressure(GatewayError):
    def __init__(self, stream_id: int, held: int, incoming: int, cap: int) -> None:
        self.stream_id = stream_id
        self.held = held
        self.incoming = incoming
        self.cap = cap
        super().__init__(
            f"stream {stream_id}: {held} retained + {incoming} incoming > cap {cap}"
        )


@dataclass(frozen=True)
class Config:
    segment_size: int = 1024
    window_segments: int = 16
    max_buffer_bytes: int = 16 * 1024

    def __post_init__(self) -> None:
        if self.segment_size < 1:
            raise ValueError("segment_size must be positive")
        if self.window_segments < 1:
            raise ValueError("window_segments must be positive")
        if self.max_buffer_bytes < self.segment_size:
            raise ValueError("max_buffer_bytes must hold at least one segment")


@dataclass(frozen=True)
class Completion:
    order: int
    tick: int
    stream_id: int
    message_id: int
    total: int
    size: int
    created_tick: int
    note: str = ""

    @property
    def latency_ticks(self) -> int:
        return self.tick - self.created_tick

    def as_dict(self) -> dict:
        return {
            "order": self.order,
            "tick": self.tick,
            "stream": self.stream_id,
            "message": self.message_id,
            "segments": self.total,
            "bytes": self.size,
            "created_tick": self.created_tick,
            "latency_ticks": self.latency_ticks,
            "note": self.note,
        }


@dataclass
class _Segment:
    data: bytes
    sent_tick: int | None = None
    acked: bool = False


@dataclass
class _Message:
    message_id: int
    created_tick: int
    size: int
    segments: list[_Segment]
    sent_count: int = 0
    acked_count: int = 0

    @property
    def total(self) -> int:
        return len(self.segments)

    def unsent(self) -> bool:
        return self.sent_count < self.total


@dataclass
class StreamStats:
    published: int = 0
    published_bytes: int = 0
    sent_segments: int = 0
    acked_segments: int = 0
    completed: int = 0
    rejected_publishes: int = 0
    rejected_bytes: int = 0
    peak_retained_bytes: int = 0


@dataclass
class _Stream:
    stream_id: int
    mode: str
    window_segments: int
    max_buffer_bytes: int
    messages: list[_Message] = field(default_factory=list)
    by_id: dict[int, _Message] = field(default_factory=dict)
    rr: deque[int] = field(default_factory=deque)
    outstanding: int = 0
    retained: int = 0
    paused: bool = False
    closed: bool = False
    next_message_id: int = 1
    stats: StreamStats = field(default_factory=StreamStats)

    # -- scheduler hooks -------------------------------------------------
    def enqueue(self, message_id: int) -> None:
        if self.mode == "rr":
            self.rr.append(message_id)

    def pick(self) -> _Message | None:
        if self.mode == "rr":
            while self.rr:
                mid = self.rr.popleft()
                msg = self.by_id.get(mid)
                if msg is not None and msg.unsent():
                    return msg
            return None
        for msg in self.messages:
            if msg.unsent():
                return msg
        return None

    def requeue(self, msg: _Message) -> None:
        if self.mode == "rr" and msg.unsent():
            self.rr.append(msg.message_id)

    def unqueue(self, message_id: int) -> None:
        if self.mode == "rr":
            try:
                self.rr.remove(message_id)
            except ValueError:
                pass

    def clear(self) -> None:
        self.messages.clear()
        self.by_id.clear()
        self.rr.clear()


class Gateway:
    """One server-side instance; streams are independent bounded queues."""

    MODES = ("whole", "rr")

    def __init__(self, config: Config | None = None, *, collect_events: bool = False):
        self.config = config or Config()
        self.streams: dict[int, _Stream] = {}
        self.completions: list[Completion] = []
        self.events: list[dict] = []
        self._collect = collect_events
        self.peak_total_retained = 0
        self.total_sent_segments = 0
        self.total_acked_segments = 0
        self._notes: dict[tuple[int, int], str] = {}

    # -- streams ---------------------------------------------------------
    def open_stream(
        self,
        stream_id: int,
        *,
        mode: str | None = None,
        window_segments: int | None = None,
        max_buffer_bytes: int | None = None,
    ) -> None:
        mode = mode or "rr"
        if mode not in self.MODES:
            raise ValueError(f"unknown scheduling mode {mode!r}")
        if stream_id in self.streams:
            raise GatewayError(f"stream {stream_id} already open")
        window = self.config.window_segments if window_segments is None else window_segments
        cap = self.config.max_buffer_bytes if max_buffer_bytes is None else max_buffer_bytes
        if window < 1 or cap < self.config.segment_size:
            raise ValueError("invalid per-stream limits")
        self.streams[stream_id] = _Stream(stream_id, mode, window, cap)

    def _stream(self, stream_id: int) -> _Stream:
        stream = self.streams.get(stream_id)
        if stream is None:
            raise UnknownStream(f"stream {stream_id} is not open")
        return stream

    def _event(self, op: str, **fields) -> None:
        if self._collect:
            self.events.append({"op": op, **fields})

    def _update_peak(self) -> None:
        total = sum(s.retained for s in self.streams.values())
        if total > self.peak_total_retained:
            self.peak_total_retained = total

    # -- publishing ------------------------------------------------------
    def publish(
        self, stream_id: int, payload: bytes, tick: int = 0, note: str = ""
    ) -> int:
        stream = self._stream(stream_id)
        if stream.closed:
            self._event("publish_rejected", tick=tick, stream=stream_id, reason="closed")
            raise StreamClosed(f"stream {stream_id} is closed")
        size = len(payload)
        if stream.retained + size > stream.max_buffer_bytes:
            stream.stats.rejected_publishes += 1
            stream.stats.rejected_bytes += size
            self._event(
                "publish_rejected",
                tick=tick,
                stream=stream_id,
                reason="backpressure",
                bytes=size,
                held=stream.retained,
                cap=stream.max_buffer_bytes,
            )
            raise Backpressure(stream_id, stream.retained, size, stream.max_buffer_bytes)

        step = self.config.segment_size
        chunks = [payload[i : i + step] for i in range(0, size, step)] or [b""]
        mid = stream.next_message_id
        stream.next_message_id += 1
        msg = _Message(
            message_id=mid,
            created_tick=tick,
            size=size,
            segments=[_Segment(chunk) for chunk in chunks],
        )
        stream.messages.append(msg)
        stream.by_id[mid] = msg
        stream.enqueue(mid)
        if note:
            self._notes[(stream_id, mid)] = note
        stream.retained += size
        stream.stats.published += 1
        stream.stats.published_bytes += size
        if stream.retained > stream.stats.peak_retained_bytes:
            stream.stats.peak_retained_bytes = stream.retained
        self._update_peak()
        self._event(
            "publish",
            tick=tick,
            stream=stream_id,
            message=mid,
            bytes=size,
            segments=msg.total,
            retained=stream.retained,
            note=note,
        )
        return mid

    # -- sending ---------------------------------------------------------
    def send(self, stream_id: int, tick: int = 0, budget: int = 1) -> list[bytes]:
        """Return up to ``budget`` encoded DATA frames for a stream."""
        stream = self._stream(stream_id)
        frames: list[bytes] = []
        if stream.paused or stream.closed:
            return frames
        for _ in range(budget):
            if stream.outstanding >= stream.window_segments:
                break
            msg = stream.pick()
            if msg is None:
                break
            seq = msg.sent_count
            seg = msg.segments[seq]
            frame = protocol.encode_data(
                stream_id, msg.message_id, seq, msg.total, seg.data, last=(seq == msg.total - 1)
            )
            seg.sent_tick = tick
            msg.sent_count += 1
            stream.outstanding += 1
            stream.stats.sent_segments += 1
            self.total_sent_segments += 1
            stream.requeue(msg)
            frames.append(frame)
            self._event(
                "send",
                tick=tick,
                stream=stream_id,
                message=msg.message_id,
                seq=seq,
                total=msg.total,
                bytes=len(seg.data),
                outstanding=stream.outstanding,
                retained=stream.retained,
            )
        return frames

    def stalled_streams(self) -> list[int]:
        """Streams whose send window is full while unsent segments remain.

        With a completion-only client this is a real stall: the client will not
        ack until the whole message arrives, but the window prevents the rest of
        the message from being sent.  ``Gateway`` cannot observe the client's ack
        policy, so this reports the condition on which a stall depends (window
        full + unsent work + a message larger than the window).
        """
        out = []
        for sid, s in self.streams.items():
            if s.closed or s.paused or not s.messages:
                continue
            if s.outstanding < s.window_segments:
                continue
            if not any(m.unsent() for m in s.messages):
                continue
            if any(m.total > s.window_segments for m in s.messages):
                out.append(sid)
        return out

    # -- acknowledgements ------------------------------------------------
    def ack(self, stream_id: int, message_id: int, acked_upto: int, tick: int = 0) -> bool:
        """Apply a cumulative ack.  Returns True when the message completes."""
        stream = self._stream(stream_id)
        msg = stream.by_id.get(message_id)
        if msg is None:
            raise AckError(f"stream {stream_id}: message {message_id} is unknown or complete")
        if acked_upto < msg.acked_count:
            raise AckError("ack must be cumulative and monotonic")
        if acked_upto > msg.sent_count:
            raise AckError(f"ack {acked_upto} exceeds sent segments {msg.sent_count}")

        freed = 0
        newly = 0
        for seg in msg.segments[msg.acked_count : acked_upto]:
            if seg.acked:
                continue
            seg.acked = True
            freed += len(seg.data)
            seg.data = b""
            newly += 1
        msg.acked_count = acked_upto
        stream.retained -= freed
        stream.outstanding -= newly
        stream.stats.acked_segments += newly
        self.total_acked_segments += newly
        self._event(
            "ack",
            tick=tick,
            stream=stream_id,
            message=message_id,
            upto=acked_upto,
            total=msg.total,
            freed=freed,
            retained=stream.retained,
        )

        if msg.acked_count == msg.total:
            self._finish(stream, msg, tick)
            return True
        return False

    def _finish(self, stream: _Stream, msg: _Message, tick: int) -> None:
        stream.messages.remove(msg)
        del stream.by_id[msg.message_id]
        stream.unqueue(msg.message_id)
        stream.stats.completed += 1
        completion = Completion(
            order=len(self.completions) + 1,
            tick=tick,
            stream_id=stream.stream_id,
            message_id=msg.message_id,
            total=msg.total,
            size=msg.size,
            created_tick=msg.created_tick,
            note=self._notes.get((stream.stream_id, msg.message_id), ""),
        )
        self.completions.append(completion)
        self._event(
            "complete",
            tick=tick,
            stream=stream.stream_id,
            message=msg.message_id,
            order=completion.order,
            bytes=completion.size,
            note=completion.note,
        )

    # -- lifecycle -------------------------------------------------------
    def pause(self, stream_id: int, tick: int = 0) -> None:
        stream = self._stream(stream_id)
        if stream.closed:
            raise StreamClosed(f"stream {stream_id} is closed")
        stream.paused = True
        self._event("pause", tick=tick, stream=stream_id, retained=stream.retained)

    def resume(self, stream_id: int, tick: int = 0) -> None:
        stream = self._stream(stream_id)
        if stream.closed:
            raise StreamClosed(f"stream {stream_id} is closed")
        stream.paused = False
        self._event("resume", tick=tick, stream=stream_id, retained=stream.retained)

    def apply_control(self, stream_id: int, command: int, tick: int = 0) -> str:
        """Apply a decoded CONTROL frame command."""
        if command == protocol.CTRL_PAUSE:
            self.pause(stream_id, tick=tick)
        elif command == protocol.CTRL_RESUME:
            self.resume(stream_id, tick=tick)
        elif command == protocol.CTRL_CLOSE:
            self.disconnect(stream_id, tick=tick)
        else:  # pragma: no cover - decoder rejects unknown commands
            raise protocol.ProtocolError(f"unknown control command {command}")
        return protocol.CONTROL_NAMES[command]

    def disconnect(self, stream_id: int, tick: int = 0) -> dict:
        stream = self._stream(stream_id)
        dropped_messages = len(stream.messages)
        dropped_segments = sum(m.total for m in stream.messages)
        dropped_bytes = stream.retained
        dropped_unsent = sum(m.total - m.sent_count for m in stream.messages)
        stream.closed = True
        stream.paused = False
        stream.clear()
        stream.retained = 0
        stream.outstanding = 0
        self._update_peak()
        self._event(
            "disconnect",
            tick=tick,
            stream=stream_id,
            dropped_messages=dropped_messages,
            dropped_segments=dropped_segments,
            dropped_bytes=dropped_bytes,
        )
        return {
            "dropped_messages": dropped_messages,
            "dropped_segments": dropped_segments,
            "dropped_unsent_segments": dropped_unsent,
            "dropped_bytes": dropped_bytes,
        }

    def set_mode(self, stream_id: int, mode: str) -> None:
        stream = self._stream(stream_id)
        if mode not in self.MODES:
            raise ValueError(f"unknown scheduling mode {mode!r}")
        if mode == stream.mode:
            return
        stream.mode = mode
        stream.rr.clear()
        if mode == "rr":
            for msg in stream.messages:
                if msg.unsent():
                    stream.rr.append(msg.message_id)
        self._event("set_mode", stream=stream_id, mode=mode)

    # -- introspection ---------------------------------------------------
    def retained_bytes(self, stream_id: int) -> int:
        return self._stream(stream_id).retained

    def outstanding(self, stream_id: int) -> int:
        return self._stream(stream_id).outstanding

    def stats(self) -> dict:
        streams = {}
        for sid, s in self.streams.items():
            streams[str(sid)] = {
                "mode": s.mode,
                "paused": s.paused,
                "closed": s.closed,
                "retained_bytes": s.retained,
                "outstanding_segments": s.outstanding,
                "window_segments": s.window_segments,
                "max_buffer_bytes": s.max_buffer_bytes,
                "pending_messages": len(s.messages),
                "pending_segments": sum(m.total for m in s.messages),
                "published": s.stats.published,
                "published_bytes": s.stats.published_bytes,
                "sent_segments": s.stats.sent_segments,
                "acked_segments": s.stats.acked_segments,
                "completed": s.stats.completed,
                "rejected_publishes": s.stats.rejected_publishes,
                "rejected_bytes": s.stats.rejected_bytes,
                "peak_retained_bytes": s.stats.peak_retained_bytes,
            }
        return {
            "streams": streams,
            "peak_total_retained_bytes": self.peak_total_retained,
            "total_sent_segments": self.total_sent_segments,
            "total_acked_segments": self.total_acked_segments,
            "completions": [c.as_dict() for c in self.completions],
        }
