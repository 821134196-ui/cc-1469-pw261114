"""In-process wire session: gateway <-> encoded frames <-> slow client.

The client is deliberately simple and slow: frames arriving from the server
land in a bounded inbox, and only ``drain_per_tick`` frames are decoded and
acknowledged per tick.  Both directions cross the real codec, so acknowledgements
are generated from decoded DATA frames and travel back as encoded ACK frames.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from . import protocol
from .engine import Gateway


@dataclass
class ClientStats:
    frames_received: int = 0
    frames_drained: int = 0
    segments_decoded: int = 0
    bytes_decoded: int = 0
    acks_sent: int = 0
    messages_completed: int = 0
    inbox_peak: int = 0


@dataclass
class _Partial:
    total: int
    chunks: dict[int, bytes] = field(default_factory=dict)

    @property
    def received(self) -> int:
        return len(self.chunks)


class SlowClient:
    def __init__(
        self,
        stream_id: int,
        *,
        drain_per_tick: int = 2,
        ack_policy: str = "on_complete",
        max_inbox_frames: int = 64,
    ) -> None:
        if ack_policy not in ("immediate", "on_complete"):
            raise ValueError("ack_policy must be immediate or on_complete")
        if drain_per_tick < 1:
            raise ValueError("drain_per_tick must be positive")
        self.stream_id = stream_id
        self.drain_per_tick = drain_per_tick
        self.ack_policy = ack_policy
        self.max_inbox_frames = max_inbox_frames
        self.inbox: deque[bytes] = deque()
        self.decoder = protocol.FrameDecoder()
        self.partials: dict[int, _Partial] = {}
        self.payloads: dict[int, bytes] = {}
        self.completed: list[int] = []
        self.acked: dict[int, int] = {}
        self.stats = ClientStats()

    # -- server -> client -------------------------------------------------
    def receive(self, frames: list[bytes]) -> int:
        """Queue encoded frames; returns how many were refused (inbox full)."""
        refused = 0
        for raw in frames:
            if len(self.inbox) >= self.max_inbox_frames:
                refused += 1
                continue
            self.inbox.append(raw)
            self.stats.frames_received += 1
            self.stats.inbox_peak = max(self.stats.inbox_peak, len(self.inbox))
        return refused

    # -- client work ------------------------------------------------------
    def drain(self, tick: int = 0) -> tuple[list[bytes], list[int]]:
        """Decode up to drain_per_tick frames; return ack wire frames and completions."""
        ack_frames: list[bytes] = []
        new_completions: list[int] = []
        for _ in range(min(self.drain_per_tick, len(self.inbox))):
            raw = self.inbox.popleft()
            (frame,) = self.decoder.feed(raw)
            self.stats.frames_drained += 1
            if frame.type != protocol.DATA or frame.stream_id != self.stream_id:
                raise protocol.ProtocolError("client received a non-DATA frame")
            self.stats.segments_decoded += 1
            self.stats.bytes_decoded += len(frame.payload)
            partial = self.partials.setdefault(
                frame.message_id, _Partial(total=frame.total)
            )
            partial.chunks[frame.seq] = frame.payload
            upto = None
            if self.ack_policy == "immediate":
                upto = frame.seq + 1
            elif partial.received == partial.total:
                upto = partial.total
            if upto is not None and upto > self.acked.get(frame.message_id, 0):
                ack_frames.append(
                    protocol.encode_ack(self.stream_id, frame.message_id, upto)
                )
                self.acked[frame.message_id] = upto
                self.stats.acks_sent += 1
            if partial.received == partial.total and frame.message_id not in self.payloads:
                missing = set(range(partial.total)) - set(partial.chunks)
                if missing:
                    raise protocol.ProtocolError("completed message is missing segments")
                self.payloads[frame.message_id] = b"".join(
                    partial.chunks[i] for i in range(partial.total)
                )
                self.completed.append(frame.message_id)
                self.stats.messages_completed += 1
                new_completions.append(frame.message_id)
                del self.partials[frame.message_id]
        return ack_frames, new_completions

    def take_payload(self, message_id: int) -> bytes:
        """Pop a completed payload, releasing client-side memory."""
        return self.payloads.pop(message_id)

    @property
    def inbox_len(self) -> int:
        return len(self.inbox)
