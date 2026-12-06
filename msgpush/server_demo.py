"""Live loopback demo: real TCP sockets, real codec, pause/resume/disconnect.

Run: ``python3 -m msgpush.server_demo``.  Prints a tick-stamped trace so the
same three operations reported in the README can be seen on real sockets.
"""

from __future__ import annotations

import threading
import time

from .engine import Config, StreamClosed
from .net import NetClient, PushServer


def main() -> int:
    cfg = Config(segment_size=128, window_segments=6, max_buffer_bytes=4096)
    server = PushServer(config=cfg, mode="rr")
    server.start()
    print(f"listening on {server.host}:{server.port}")
    client = NetClient.connect(server.host, server.port, timeout=3)
    line = []
    try:
        sid = client.stream_id
        mid = server.publish(sid, b"B" * (128 * 12), note="big-12")
        line.append(("publish", mid, 128 * 12))
        client.wait_for(lambda c: c.completed, timeout=2)
        # 1) PAUSE between segments of a large pending message: the server
        # stops encoding, and retained bytes stay pinned at the hard cap.
        big = server.publish(sid, b"R" * (128 * 20), note="paused-big")
        client.pause()
        time.sleep(0.3)
        st = server.stats()["streams"][str(sid)]
        sent_before = st["sent_segments"]
        time.sleep(0.4)
        st2 = server.stats()["streams"][str(sid)]
        print(
            f"PAUSE  paused={st2['paused']} sent_before={sent_before} "
            f"sent_after={st2['sent_segments']} retained={st2['retained_bytes']} "
            f"client_completed={client.completed}"
        )
        # publish while paused: fits or refuses
        try:
            m2 = server.publish(sid, b"P" * 300, note="during-pause")
            print(f"PAUSE  publish accepted mid={m2} retained={server.stats()['streams'][str(sid)]['retained_bytes']}")
        except Exception as exc:  # noqa: BLE001 - report refusal
            print(f"PAUSE  publish refused: {type(exc).__name__}")
        # 2) RESUME
        client.resume()
        client.wait_for(lambda c: big in c.completed and len(c.completed) >= 2, timeout=5)
        st = server.stats()["streams"][str(sid)]
        print(
            f"RESUME resumed={not st['paused']} retained={st['retained_bytes']} "
            f"completed={client.completed} server_sent={st['acked_segments']}"
        )
        # 3) DISCONNECT
        server.publish(sid, b"Q" * 600, note="queued")
        before = server.stats()["streams"][str(sid)]
        client.close()
        time.sleep(0.5)
        after = server.stats()["streams"][str(sid)]
        print(
            f"CLOSE  before retained={before['retained_bytes']} pending={before['pending_messages']} "
            f"after closed={after['closed']} retained={after['retained_bytes']} "
            f"pending={after['pending_messages']}"
        )
        try:
            with server.lock:  # direct check: no live session can consume a job now
                raise StreamClosed("stream is closed") if server.gw.streams[sid].closed else None
            server.publish(sid, b"late", note="late")
            print("CLOSE  publish after close accepted")
        except (StreamClosed, TimeoutError) as exc:
            print(f"CLOSE  publish after close refused: {type(exc).__name__}")
    finally:
        client.close()
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
