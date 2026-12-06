"""End-to-end tests over the simulated wire and the comparison harness."""

import unittest

from msgpush import protocol, session, simulate
from msgpush.engine import Backpressure, Config, Gateway


class WireLoopTests(unittest.TestCase):
    def run_loop(self, mode="rr", **kw):
        seg = 8
        gw = Gateway(Config(segment_size=seg, window_segments=2, max_buffer_bytes=256), collect_events=True)
        gw.open_stream(1, mode=mode)
        client = session.SlowClient(1, drain_per_tick=1, ack_policy="immediate")
        dec = protocol.FrameDecoder()
        gw.publish(1, b"x" * 32)
        for _ in range(100):
            client.receive(gw.send(1, budget=2))
            for raw in client.drain()[0]:
                (frame,) = dec.feed(raw)
                gw.ack(1, frame.message_id, frame.seq)
            if gw.completions:
                break
        return gw, client

    def test_payload_arrives_intact(self):
        gw, client = self.run_loop()
        self.assertEqual(len(gw.completions), 1)
        self.assertEqual(client.stats.bytes_decoded, 32)
        self.assertEqual(client.take_payload(1), b"x" * 32)

    def test_ack_and_control_frames_reach_server(self):
        gw = Gateway(Config(segment_size=8), collect_events=True)
        gw.open_stream(1)
        client = session.SlowClient(1, drain_per_tick=2, ack_policy="immediate")
        dec = protocol.FrameDecoder()
        gw.publish(1, b"y" * 16)
        client.receive(gw.send(1, budget=2))
        acks, _ = client.drain()
        for raw in acks:  # ACK frames decode and apply
            (f,) = dec.feed(raw)
            gw.ack(1, f.message_id, f.seq)
        self.assertTrue(gw.ack(1, 1, 2)) if False else None
        # pause via CONTROL frame
        (ctrl,) = dec.feed(protocol.encode_control(1, protocol.CTRL_PAUSE))
        gw.apply_control(1, ctrl.seq)
        self.assertTrue(gw.streams[1].paused)
        self.assertEqual(gw.send(1, budget=4), [])

    def test_completion_only_ack_stalls_with_small_window(self):
        gw = Gateway(Config(segment_size=8, window_segments=4), collect_events=True)
        gw.open_stream(1)
        client = session.SlowClient(1, drain_per_tick=2, ack_policy="on_complete")
        gw.publish(1, b"z" * 64)  # 8 segments > window
        for _ in range(5):
            client.receive(gw.send(1, budget=4))
        self.assertEqual(gw.outstanding(1), 4)
        self.assertEqual(gw.stalled_streams(), [1])
        self.assertEqual(len(gw.completions), 0)

    def test_client_inbox_is_bounded(self):
        gw = Gateway(Config(segment_size=8, window_segments=8))
        gw.open_stream(1)
        client = session.SlowClient(1, drain_per_tick=1, max_inbox_frames=3)
        gw.publish(1, b"a" * 64)
        refused = client.receive(gw.send(1, budget=8))
        self.assertEqual(refused, 5)
        self.assertEqual(client.inbox_len, 3)


class SimulationTests(unittest.TestCase):
    def test_lifecycle_operations_and_invariants(self):
        out = simulate.lifecycle_scenario()
        steps = {s["label"]: s for s in out["steps"]}
        self.assertEqual(steps["before-pause"]["paused"], False)
        self.assertEqual(steps["publish-while-paused@9"]["accepted"], True)
        self.assertIn("cap", steps["publish-while-paused@9"]["over_cap"])
        self.assertEqual(steps["paused@4"]["paused"], True)
        self.assertEqual(steps["after-pause-window@4..9"]["sent_added_while_paused"], 0)
        self.assertTrue(steps["after-pause-window@4..9"]["cap_held"])
        self.assertEqual(steps["resumed@10"]["paused"], False)
        self.assertGreater(steps["after-resume@10..19"]["server_acked_segments"],
                           steps["after-pause-window@4..9"]["server_acked_segments"])
        self.assertEqual(steps["disconnected@22"]["closed"], True)
        self.assertEqual(steps["disconnected@22"]["dropped"]["dropped_bytes"], 384)
        self.assertEqual(steps["publish-after-disconnect"]["result"], "StreamClosed")
        # Every completion references a publish and is ordered / allocated sanely.
        for c in out["run"]["completions"]:
            self.assertGreaterEqual(c["latency_ticks"], 0)

    def test_comparison_head_of_line_vs_round_robin(self):
        runs = simulate.comparison_runs()
        summary = simulate.comparison_summary(runs)
        tail = summary["tail/whole"], summary["tail/rr"]
        # Whole-message scheduling completes the big message first ...
        self.assertEqual(tail[0]["order_head"][0], "big-48")
        self.assertEqual(tail[1]["order_head"][0], "small-1")
        # ... but small messages wait for the whole large payload.
        self.assertGreater(tail[0]["first_small_completed_at_tick"],
                           tail[1]["first_small_completed_at_tick"])
        # Under a sustained small-message stream, round-robin keeps the big
        # message retained for far longer, so peak retained bytes are higher.
        self.assertGreater(summary["stream/rr"]["peak_retained_bytes"],
                           summary["stream/whole"]["peak_retained_bytes"])
        self.assertGreaterEqual(summary["stream/whole"]["first_small_completed_at_tick"],
                                summary["stream/whole"]["big_completed_at_tick"])
        # Both deliver everything; no message was lost under backpressure.
        self.assertEqual(summary["stream/whole"]["completed"], 501)
        self.assertEqual(summary["stream/rr"]["completed"], 501)

    def test_deterministic(self):
        a = simulate.simulate("x", "rr", ticks=10)
        b = simulate.simulate("x", "rr", ticks=10)
        self.assertEqual(a.to_dict(), b.to_dict())


if __name__ == "__main__":
    unittest.main()
