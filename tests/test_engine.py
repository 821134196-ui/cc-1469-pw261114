"""Tests for the gateway engine: backpressure, window, pause/resume, acks, scheduling."""

import unittest

from msgpush import protocol
from msgpush.engine import AckError, Backpressure, Config, Gateway, StreamClosed, UnknownStream


def gateway(**kw):
    base = dict(segment_size=8, window_segments=4, max_buffer_bytes=64)
    base.update(kw)
    return Gateway(Config(**base), collect_events=True)


class PublishTests(unittest.TestCase):
    def test_segments_and_retained(self):
        gw = gateway()
        gw.open_stream(1)
        gw.publish(1, b"x" * 40)
        self.assertEqual(gw.retained_bytes(1), 40)
        self.assertEqual(gw.streams[1].messages[0].total, 5)

    def test_empty_payload_is_one_segment(self):
        gw = gateway()
        gw.open_stream(1)
        gw.publish(1, b"")
        self.assertEqual(gw.streams[1].messages[0].total, 1)

    def test_backpressure_rejects_instead_of_buffering(self):
        gw = gateway(max_buffer_bytes=16)
        gw.open_stream(1)
        gw.publish(1, b"x" * 16)
        with self.assertRaises(Backpressure) as cm:
            gw.publish(1, b"y" * 8)
        self.assertEqual(cm.exception.held, 16)
        self.assertEqual(gw.retained_bytes(1), 16)
        self.assertEqual(gw.streams[1].stats.rejected_publishes, 1)
        self.assertEqual(gw.events[-1]["op"], "publish_rejected")

    def test_unknown_and_closed_stream(self):
        gw = gateway()
        with self.assertRaises(UnknownStream):
            gw.publish(9, b"x")
        gw.open_stream(1)
        gw.disconnect(1)
        with self.assertRaises(StreamClosed):
            gw.publish(1, b"x")


class WindowAndAckTests(unittest.TestCase):
    def test_window_limits_outstanding(self):
        gw = gateway(window_segments=2)
        gw.open_stream(1)
        gw.publish(1, b"x" * 40)  # 5 segments
        frames = gw.send(1, budget=10)
        self.assertEqual(len(frames), 2)
        self.assertEqual(gw.outstanding(1), 2)

    def test_ack_frees_memory_and_completes(self):
        gw = gateway()
        gw.open_stream(1)
        mid = gw.publish(1, b"x" * 24)
        gw.send(1, budget=3)
        self.assertTrue(gw.ack(1, mid, 3))
        self.assertEqual(gw.retained_bytes(1), 0)
        self.assertEqual(len(gw.completions), 1)
        self.assertEqual(gw.completions[0].size, 24)

    def test_ack_validation(self):
        gw = gateway()
        gw.open_stream(1)
        mid = gw.publish(1, b"x" * 24)
        gw.send(1, budget=1)
        with self.assertRaises(AckError):
            gw.ack(1, mid, 2)  # exceeds sent
        gw.ack(1, mid, 1)
        with self.assertRaises(AckError):
            gw.ack(1, mid, 0)  # not monotonic
        with self.assertRaises(AckError):
            gw.ack(1, 99, 1)  # unknown message

    def test_partial_ack_reduces_retained_but_keeps_message(self):
        gw = gateway()
        gw.open_stream(1)
        mid = gw.publish(1, b"x" * 24)
        gw.send(1, budget=3)
        self.assertFalse(gw.ack(1, mid, 1))
        self.assertEqual(gw.retained_bytes(1), 16)
        self.assertEqual(len(gw.streams[1].messages), 1)


class LifecycleTests(unittest.TestCase):
    def test_pause_blocks_send_but_keeps_buffer_bounded(self):
        gw = gateway(max_buffer_bytes=32)
        gw.open_stream(1)
        gw.publish(1, b"x" * 24)
        gw.pause(1)
        self.assertEqual(gw.send(1, budget=8), [])
        gw.publish(1, b"y" * 8)  # fits: 32 total
        with self.assertRaises(Backpressure):
            gw.publish(1, b"z" * 8)  # 40 > 32
        self.assertEqual(gw.retained_bytes(1), 32)
        self.assertEqual(gw.events[-1]["op"], "publish_rejected")

    def test_resume_allows_send_again(self):
        gw = gateway()
        gw.open_stream(1)
        gw.publish(1, b"x" * 24)
        gw.pause(1)
        gw.resume(1)
        self.assertEqual(len(gw.send(1, budget=1)), 1)

    def test_disconnect_drops_everything(self):
        gw = gateway()
        gw.open_stream(1)
        gw.publish(1, b"x" * 24)
        gw.send(1, budget=1)
        summary = gw.disconnect(1)
        self.assertEqual(summary["dropped_messages"], 1)
        self.assertEqual(summary["dropped_segments"], 3)
        self.assertEqual(summary["dropped_unsent_segments"], 2)
        self.assertEqual(summary["dropped_bytes"], 24)  # nothing acked yet
        self.assertEqual(gw.retained_bytes(1), 0)
        self.assertEqual(gw.streams[1].outstanding, 0)

    def test_control_frames_map_to_lifecycle(self):
        gw = gateway()
        gw.open_stream(1)
        gw.publish(1, b"x" * 24)
        gw.apply_control(1, protocol.CTRL_PAUSE, tick=1)
        self.assertTrue(gw.streams[1].paused)
        gw.apply_control(1, protocol.CTRL_RESUME, tick=2)
        self.assertFalse(gw.streams[1].paused)
        gw.apply_control(1, protocol.CTRL_CLOSE, tick=3)
        self.assertTrue(gw.streams[1].closed)


class SchedulerTests(unittest.TestCase):
    def test_whole_sends_one_message_at_a_time(self):
        gw = gateway(window_segments=2)
        gw.open_stream(1, mode="whole")
        gw.publish(1, b"a" * 16)  # 2 segments
        gw.publish(1, b"b" * 8)   # 1 segment
        frames = [protocol.FrameDecoder().feed(f)[0] for f in gw.send(1, budget=3)]
        self.assertEqual([f.message_id for f in frames], [1, 1])

    def test_rr_alternates_messages(self):
        gw = gateway(window_segments=2)
        gw.open_stream(1, mode="rr")
        gw.publish(1, b"a" * 24)  # 3 segments
        gw.publish(1, b"b" * 8)   # 1 segment
        frames = [protocol.FrameDecoder().feed(f)[0] for f in gw.send(1, budget=2)]
        self.assertEqual([f.message_id for f in frames], [1, 2])

    def test_rr_small_message_gets_through_behind_big_one(self):
        gw = gateway(window_segments=8, max_buffer_bytes=1024)
        gw.open_stream(1, mode="rr")
        big = gw.publish(1, b"B" * 64)
        small = gw.publish(1, b"S" * 8)
        sent = []
        completed = []
        for _ in range(200):
            for raw in gw.send(1, budget=8):
                f = protocol.FrameDecoder().feed(raw)[0]
                sent.append(f.message_id)
                gw.ack(1, f.message_id, f.seq + 1)
            if any(c.message_id == small for c in gw.completions):
                break
        self.assertTrue(any(c.message_id == small for c in gw.completions))
        small_index = next(i for i, mid in enumerate(sent) if mid == small)
        self.assertLess(small_index, 20)  # not after all 8 big segments
        self.assertGreater(gw.retained_bytes(1), 0)  # big still pending

    def test_dynamic_mode_switch(self):
        gw = gateway(window_segments=4)
        gw.open_stream(1, mode="whole")
        gw.publish(1, b"a" * 24)
        gw.publish(1, b"b" * 8)
        gw.set_mode(1, "rr")
        frames = [protocol.FrameDecoder().feed(f)[0] for f in gw.send(1, budget=2)]
        self.assertEqual([f.message_id for f in frames], [1, 2])

    def test_stalled_detection_for_completion_only_acks(self):
        gw = gateway(window_segments=2, max_buffer_bytes=1024)
        gw.open_stream(1)
        gw.publish(1, b"x" * 64)  # 8 segments > window 2
        gw.send(1, budget=2)
        self.assertEqual(gw.stalled_streams(), [1])


if __name__ == "__main__":
    unittest.main()
