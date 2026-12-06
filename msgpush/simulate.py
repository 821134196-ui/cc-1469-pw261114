"""Deterministic tick-driven simulation harness and report generator.

The harness drives the real codec and the real engine: commands (pause/resume/
close) are encoded as CONTROL frames and decoded server-side, DATA frames are
decoded client-side, and acknowledgements are encoded as ACK frames and decoded
server-side.  Nothing is a mock.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

from . import protocol, session
from .engine import Backpressure, Config, Gateway


# ---------------------------------------------------------------- workloads
@dataclass(frozen=True)
class Publish:
    tick: int
    payload: bytes
    note: str


def workload_tail(segment_size: int) -> list[Publish]:
    """One large message followed immediately by three small ones."""
    big = b"B" * (segment_size * 48)
    return [Publish(0, big, "big-48")] + [
        Publish(1 + i, b"S" * (segment_size // 7), f"small-{i + 1}") for i in range(3)
    ]


def workload_stream(segment_size: int) -> list[Publish]:
    """One large message and a steady stream of five tiny messages per tick.

    This is the workload where the two disciplines visibly diverge: with
    ``whole`` the tiny messages wait behind the large message and the large
    message finishes early; with ``rr`` the tiny messages are delivered
    promptly but the large message stays retained for the whole run (higher
    peak retained bytes).
    """
    out = [Publish(0, b"B" * (segment_size * 40), "big-40")]
    n = 0
    for tick in range(1, 101):
        for _ in range(5):
            n += 1
            out.append(Publish(tick, b"S" * 8, f"small-{n:03d}"))
    return out


# ---------------------------------------------------------------- result
@dataclass
class RunResult:
    scenario: str
    mode: str
    segment_size: int
    window_segments: int
    max_buffer_bytes: int
    drain_per_tick: int
    ack_policy: str
    ticks: int
    peak_retained_bytes: int
    peak_pending_messages: int
    peak_client_inbox_frames: int
    completions: list[dict]
    rejected: list[dict] = field(default_factory=list)
    stale_acks: list[dict] = field(default_factory=list)
    steps: list[dict] = field(default_factory=list)
    events: list[dict] = field(default_factory=list)
    stats: dict = field(default_factory=dict)
    wire: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "scenario": self.scenario,
            "mode": self.mode,
            "segment_size": self.segment_size,
            "window_segments": self.window_segments,
            "max_buffer_bytes": self.max_buffer_bytes,
            "drain_per_tick": self.drain_per_tick,
            "ack_policy": self.ack_policy,
            "ticks": self.ticks,
            "peak_retained_bytes": self.peak_retained_bytes,
            "peak_pending_messages": self.peak_pending_messages,
            "peak_client_inbox_frames": self.peak_client_inbox_frames,
            "completions": self.completions,
            "rejected": self.rejected,
            "stale_acks": self.stale_acks,
            "steps": self.steps,
            "events": self.events,
            "stats": self.stats,
            "wire": self.wire,
        }

    # -- derived views ---------------------------------------------------
    def completion_order(self) -> list[str]:
        return [c["note"] or f"msg-{c['message']}" for c in self.completions]

    def first_completion_tick(self, note: str) -> int | None:
        for c in self.completions:
            if c["note"] == note:
                return c["tick"]
        return None

    def completion_tick_of(self, prefix: str) -> int | None:
        for c in self.completions:
            if (c["note"] or "").startswith(prefix):
                return c["tick"]
        return None


def _new_gateway(config: Config) -> Gateway:
    return Gateway(config, collect_events=True)


def simulate(
    scenario: str,
    mode: str,
    *,
    segment_size: int = 256,
    window_segments: int = 8,
    max_buffer_bytes: int = 8192,
    drain_per_tick: int = 4,
    ack_policy: str = "immediate",
    ticks: int = 64,
    workload: list[Publish] | None = None,
    controls: list[tuple[int, int]] | None = None,
    stream_id: int = 1,
) -> RunResult:
    """Run a deterministic tick loop.

    Per tick: control frames the client queued are encoded and applied server-
    side; due publishes happen; the server encodes up to the window of DATA
    frames; the client queues and decodes ``drain_per_tick`` of them; its ACKs
    are encoded, decoded and applied server-side.
    """
    if workload is None:
        workload = workload_tail(segment_size)
    cfg = Config(
        segment_size=segment_size,
        window_segments=window_segments,
        max_buffer_bytes=max_buffer_bytes,
    )
    gw = _new_gateway(cfg)
    gw.open_stream(stream_id, mode=mode)
    client = session.SlowClient(
        stream_id,
        drain_per_tick=drain_per_tick,
        ack_policy=ack_policy,
        max_inbox_frames=max(1 << 20, window_segments * 4),
    )
    ack_decoder = protocol.FrameDecoder()
    server_decoder = protocol.FrameDecoder()  # decodes CONTROL from client
    rejected: list[dict] = []
    stale_acks: list[dict] = []
    peak_inbox = 0
    live = 0
    peak_pending = 0

    pending_controls: dict[int, list[int]] = {}
    for tick, command in controls or []:
        pending_controls.setdefault(tick, []).append(command)

    for tick in range(ticks):
        for command in pending_controls.get(tick, []):
            raw = protocol.encode_control(stream_id, command)
            (frame,) = server_decoder.feed(raw)
            gw.apply_control(stream_id, frame.seq, tick=tick)

        for p in workload:
            if p.tick == tick:
                try:
                    gw.publish(stream_id, p.payload, tick=tick, note=p.note)
                    live += 1
                    peak_pending = max(peak_pending, live)
                except Backpressure as exc:
                    rejected.append(
                        {
                            "tick": tick,
                            "note": p.note,
                            "bytes": len(p.payload),
                            "held": exc.held,
                            "cap": exc.cap,
                        }
                    )

        client.receive(gw.send(stream_id, tick=tick, budget=window_segments))
        peak_inbox = max(peak_inbox, client.inbox_len)

        ack_raw, done = client.drain(tick)
        for raw in ack_raw:
            (frame,) = ack_decoder.feed(raw)
            try:
                gw.ack(stream_id, frame.message_id, frame.seq, tick=tick)
            except Exception as exc:  # stale ack for an already-finished message
                stale_acks.append(
                    {"tick": tick, "message": frame.message_id, "reason": type(exc).__name__}
                )
        for mid in done:
            client.take_payload(mid)
            live -= 1

    return RunResult(
        scenario=scenario,
        mode=mode,
        segment_size=segment_size,
        window_segments=window_segments,
        max_buffer_bytes=max_buffer_bytes,
        drain_per_tick=drain_per_tick,
        ack_policy=ack_policy,
        ticks=ticks,
        peak_retained_bytes=gw.peak_total_retained,
        peak_pending_messages=peak_pending,
        peak_client_inbox_frames=peak_inbox,
        completions=[c.as_dict() for c in gw.completions],
        rejected=rejected,
        stale_acks=stale_acks,
        events=gw.events,
        stats=gw.stats(),
    )


# ---------------------------------------------------------------- wire sample
def wire_sample(segment_size: int) -> dict:
    """Hex dump of DATA, ACK and CONTROL frames for the report."""
    payload = b"AB" * (segment_size // 2)
    data = protocol.encode_data(1, 1, 0, 3, payload, last=False)
    ack = protocol.encode_ack(1, 1, 2)
    ctrl = protocol.encode_control(1, protocol.CTRL_PAUSE)
    def summary(raw: bytes, kind: str) -> dict:
        (frame,) = protocol.FrameDecoder().feed(raw)
        return {
            "kind": kind,
            "bytes": len(raw),
            "hex": raw.hex(),
            "decoded": {
                "type": frame.type,
                "stream": frame.stream_id,
                "message": frame.message_id,
                "seq": frame.seq,
                "total": frame.total,
                "flags": frame.flags,
                "payload_len": len(frame.payload),
            },
        }
    return {
        "data": summary(data, "DATA"),
        "ack": summary(ack, "ACK"),
        "control": summary(ctrl, "CONTROL"),
    }


# ---------------------------------------------------------------- lifecycle
def lifecycle_scenario() -> dict:
    """Pause, resume and disconnect, each carried over the wire.

    Returns per-operation before/after state, so the run is replayable and
    verifiable step by step.
    """
    seg = 64
    cap = seg * 16  # 1024: holds a 12-segment payload plus a small with slack
    cfg = Config(segment_size=seg, window_segments=4, max_buffer_bytes=cap)
    gw = _new_gateway(cfg)
    gw.open_stream(1, mode="rr")
    client = session.SlowClient(1, drain_per_tick=1, ack_policy="immediate")
    dec = protocol.FrameDecoder()
    ops: list[dict] = []

    # Timeline: a 12-segment big message plus one small; drain is slow, so at
    # tick 4 both the big message and the small are still pending.
    gw.publish(1, b"B" * (seg * 12), tick=0, note="big-12")
    gw.publish(1, b"S" * (seg // 2), tick=0, note="small-1")

    def step(tick: int, *, send_budget: int = 1) -> None:
        client.receive(gw.send(1, tick=tick, budget=send_budget))
        ack_raw, done = client.drain(tick)
        for raw in ack_raw:
            (frame,) = dec.feed(raw)
            gw.ack(1, frame.message_id, frame.seq, tick=tick)
        for mid in done:
            client.take_payload(mid)

    def snapshot(label: str, **extra) -> None:
        s = gw.streams[1]
        ops.append(
            {
                "label": label,
                "retained_bytes": s.retained,
                "outstanding_segments": s.outstanding,
                "pending_messages": len(s.messages),
                "pending_segments": sum(m.total for m in s.messages),
                "unsent_segments": sum(m.total - m.sent_count for m in s.messages),
                "paused": s.paused,
                "closed": s.closed,
                "client_inbox": client.inbox_len,
                "server_sent_segments": gw.total_sent_segments,
                "server_acked_segments": gw.total_acked_segments,
                "completions": len(gw.completions),
                **extra,
            }
        )

    for tick in range(0, 4):
        step(tick)
    snapshot("before-pause", tick=4, note="server is streaming normally")

    # ---- operation 1: PAUSE (client -> server over the wire) -------------
    ctrl = protocol.encode_control(1, protocol.CTRL_PAUSE)
    (frame,) = dec.feed(ctrl)
    gw.apply_control(1, frame.seq, tick=4)
    snapshot("paused@4")

    # While paused nothing new may be encoded; in-flight frames still drain.
    paused_sent = gw.total_sent_segments
    for tick in range(4, 10):
        step(tick)
    snapshot(
        "after-pause-window@4..9",
        tick=10,
        note="server encoded no new frames; in-flight frames drained",
        sent_added_while_paused=gw.total_sent_segments - paused_sent,
        cap_held=gw.streams[1].retained <= cap,
    )

    # Publish while paused: the only limit is the hard buffer cap, never the
    # pause state.  16 bytes fit (576 + 16 <= 1024); 512 bytes do not (592 + 512 > 1024).
    try:
        gw.publish(1, b"P" * 16, tick=9, note="during-pause")
        accepted = True
    except Backpressure:
        accepted = False
    try:
        gw.publish(1, b"Q" * 512, tick=9, note="over-cap")
        over_cap = "accepted"
    except Backpressure as exc:
        over_cap = {"held": exc.held, "incoming": exc.incoming, "cap": exc.cap}
    snapshot("publish-while-paused@9", tick=10, accepted=accepted, over_cap=over_cap)

    # ---- operation 2: RESUME --------------------------------------------
    ctrl = protocol.encode_control(1, protocol.CTRL_RESUME)
    (frame,) = dec.feed(ctrl)
    gw.apply_control(1, frame.seq, tick=10)
    snapshot("resumed@10")
    for tick in range(10, 20):
        step(tick)
    snapshot("after-resume@10..19", tick=20)

    # ---- operation 3: DISCONNECT (CONTROL close) ------------------------
    # Make sure something is still queued (the big message may just have
    # finished); disconnect must drop whatever remains.
    gw.publish(1, b"R" * (seg * 3), tick=20, note="queued-a")
    gw.publish(1, b"T" * (seg * 5), tick=20, note="queued-b")
    for tick in range(20, 22):
        step(tick)
    pre = {
        "retained_bytes": gw.streams[1].retained,
        "outstanding_segments": gw.streams[1].outstanding,
        "pending_segments": sum(m.total for m in gw.streams[1].messages),
        "pending_messages": len(gw.streams[1].messages),
        "unsent_segments": sum(m.total - m.sent_count for m in gw.streams[1].messages),
        "pre_sent": gw.total_sent_segments,
        "pre_acked": gw.total_acked_segments,
        "pre_completions": len(gw.completions),
    }
    ctrl = protocol.encode_control(1, protocol.CTRL_CLOSE)
    (frame,) = dec.feed(ctrl)
    gw.apply_control(1, frame.seq, tick=22)
    dropped = gw.events[-1]
    snapshot(
        "disconnected@22",
        pre=pre,
        dropped={k: dropped[k] for k in ("dropped_messages", "dropped_segments", "dropped_bytes")},
    )
    try:
        gw.publish(1, b"late", tick=23)
        post = "accepted"
    except Exception as exc:  # noqa: BLE001 - report the refusal type
        post = type(exc).__name__
    ops.append({"label": "publish-after-disconnect", "result": post})

    result = RunResult(
        scenario="lifecycle",
        mode="rr",
        segment_size=seg,
        window_segments=4,
        max_buffer_bytes=cap,
        drain_per_tick=1,
        ack_policy="immediate",
        ticks=23,
        peak_retained_bytes=gw.peak_total_retained,
        peak_pending_messages=max(
            (o.get("pending_messages", 0) for o in ops), default=0
        ),
        peak_client_inbox_frames=client.stats.inbox_peak,
        completions=[c.as_dict() for c in gw.completions],
        steps=ops,
        events=gw.events,
        stats=gw.stats(),
        wire=wire_sample(seg),
    )
    return {"steps": ops, "run": result.to_dict()}


# ---------------------------------------------------------------- comparison
COMPARISON = {
    "segment_size": 64,
    "window_segments": 8,
    "max_buffer_bytes": 65536,
    "drain_per_tick": 2,
    "ticks": 400,
}


def comparison_runs() -> dict:
    kw = dict(COMPARISON)
    out = {}
    for workload_name, workload_fn in (("tail", workload_tail), ("stream", workload_stream)):
        for mode in ("whole", "rr"):
            r = simulate(
                f"{workload_name}/{mode}",
                mode,
                workload=workload_fn(kw["segment_size"]),
                segment_size=kw["segment_size"],
                window_segments=kw["window_segments"],
                max_buffer_bytes=kw["max_buffer_bytes"],
                drain_per_tick=kw["drain_per_tick"],
                ticks=kw["ticks"],
            )
            out[f"{workload_name}/{mode}"] = r
    return out


def comparison_summary(runs: dict) -> dict:
    summary = {}
    for key, r in runs.items():
        completions = r.completions
        smalls = [c for c in completions if (c["note"] or "").startswith("small")]
        big = next((c for c in completions if (c["note"] or "").startswith("big")), None)
        summary[key] = {
            "mode": r.mode,
            "peak_retained_bytes": r.peak_retained_bytes,
            "peak_pending_messages": r.peak_pending_messages,
            "completed": len(completions),
            "big_completed_at_tick": big["tick"] if big else None,
            "big_latency_ticks": big["latency_ticks"] if big else None,
            "first_small_completed_at_tick": smalls[0]["tick"] if smalls else None,
            "small_completed": len(smalls),
            "last_small_completed_at_tick": smalls[-1]["tick"] if smalls else None,
            "order_head": r.completion_order()[:8],
            "order_tail": r.completion_order()[-3:],
            "rejected": len(r.rejected),
        }
    return summary


# ---------------------------------------------------------------- main
def build_report(out_dir: Path | None = None) -> dict:
    lifecycle = lifecycle_scenario()
    runs = comparison_runs()
    summary = comparison_summary(runs)
    report = {
        "lifecycle": lifecycle,
        "comparison": {
            "config": COMPARISON,
            "summary": summary,
            "runs": {k: v.to_dict() for k, v in runs.items()},
            "wire": wire_sample(COMPARISON["segment_size"]),
        },
    }
    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "lifecycle.json").write_text(
            json.dumps(lifecycle, indent=2), encoding="utf-8"
        )
        (out_dir / "comparison.json").write_text(
            json.dumps(report["comparison"], indent=2), encoding="utf-8"
        )
        (out_dir / "report.json").write_text(
            json.dumps(report, indent=2), encoding="utf-8"
        )
    return report
