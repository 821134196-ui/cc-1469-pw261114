"""End-to-end over a real loopback TCP socket."""

import time
import unittest

from msgpush.engine import Config
from msgpush.net import NetClient, PushServer


class NetEndToEndTests(unittest.TestCase):
    def setUp(self):
        self.server = PushServer(
            config=Config(segment_size=128, window_segments=8, max_buffer_bytes=8192),
            mode="rr",
        ).start()
        self.client = NetClient.connect(self.server.host, self.server.port, timeout=3)

    def tearDown(self):
        try:
            self.client.close()
        finally:
            self.server.close()

    def test_large_payload_round_trip(self):
        mid = self.server.publish(self.client.stream_id, b"B" * 1280, note="big")
        self.assertTrue(self.client.wait_for(lambda c: len(c.completed) >= 1, timeout=3))
        self.assertEqual(self.client.payloads[mid], b"B" * 1280)
        self.assertEqual(self.client.received_segments, 10)

    def test_pause_blocks_sending_and_resume_restarts(self):
        self.server.publish(self.client.stream_id, b"S" * 256)
        self.client.pause()
        time.sleep(0.2)
        st = self.server.stats()["streams"][str(self.client.stream_id)]
        self.assertTrue(st["paused"])
        sent_at_pause = self.server.stats()["total_sent_segments"]
        time.sleep(0.4)
        self.assertEqual(self.server.stats()["total_sent_segments"], sent_at_pause)
        self.client.resume()
        self.assertTrue(self.client.wait_for(lambda c: c.completed, timeout=3))

    def test_backpressure_rejects_oversized_publish(self):
        self.server.gw.streams[self.client.stream_id].max_buffer_bytes  # readable
        with self.server.lock:
            self.server.gw.streams[self.client.stream_id].max_buffer_bytes = 512
        with self.assertRaises(Exception) as cm:
            self.server.publish(self.client.stream_id, b"X" * 700)
        from msgpush.engine import Backpressure
        self.assertIsInstance(cm.exception, Backpressure)

    def test_two_clients_are_independent(self):
        other = NetClient.connect(self.server.host, self.server.port, timeout=3)
        try:
            self.server.publish(self.client.stream_id, b"A" * 256)
            self.server.publish(other.stream_id, b"B" * 256)
            self.assertTrue(self.client.wait_for(lambda c: c.completed, timeout=3))
            self.assertTrue(other.wait_for(lambda c: c.completed, timeout=3))
            self.assertNotEqual(self.client.stream_id, other.stream_id)
        finally:
            other.close()

    def test_close_control_disconnects_stream(self):
        self.server.publish(self.client.stream_id, b"C" * 256)
        self.client.close()
        time.sleep(0.4)
        st = self.server.stats()["streams"][str(self.client.stream_id)]
        self.assertTrue(st["closed"])


if __name__ == "__main__":
    unittest.main()
