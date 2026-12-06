"""Tests for the wire codec."""

import unittest

from msgpush import protocol


class FrameRoundTripTests(unittest.TestCase):
    def test_data_round_trip_and_flag(self):
        raw = protocol.encode_data(3, 7, 1, 3, b"hello", last=False)
        (frame,) = protocol.FrameDecoder().feed(raw)
        self.assertEqual(frame.type, protocol.DATA)
        self.assertEqual(frame.stream_id, 3)
        self.assertEqual(frame.message_id, 7)
        self.assertEqual(frame.seq, 1)
        self.assertEqual(frame.total, 3)
        self.assertEqual(frame.payload, b"hello")
        self.assertFalse(frame.is_last)

    def test_final_segment_sets_last(self):
        raw = protocol.encode_data(1, 1, 2, 3, b"z", last=True)
        (frame,) = protocol.FrameDecoder().feed(raw)
        self.assertTrue(frame.is_last)
        with self.assertRaises(protocol.ProtocolError):
            protocol.encode_data(1, 1, 2, 3, b"z", last=False)

    def test_ack_and_control_round_trip(self):
        (ack,) = protocol.FrameDecoder().feed(protocol.encode_ack(1, 9, 4))
        self.assertEqual((ack.type, ack.seq, ack.total, ack.payload), (protocol.ACK, 4, 0, b""))
        (ctrl,) = protocol.FrameDecoder().feed(protocol.encode_control(1, protocol.CTRL_PAUSE))
        self.assertEqual((ctrl.type, ctrl.seq), (protocol.CONTROL, protocol.CTRL_PAUSE))
        self.assertEqual(ctrl.payload, bytes([protocol.CTRL_PAUSE]))

    def test_incremental_decode_split_bytes(self):
        raws = [
            protocol.encode_data(1, 1, 0, 2, b"a", last=False),
            protocol.encode_data(1, 1, 1, 2, b"b", last=True),
            protocol.encode_ack(1, 1, 2),
        ]
        blob = b"".join(raws)
        dec = protocol.FrameDecoder()
        frames = []
        for byte in blob:
            frames.extend(dec.feed(bytes([byte])))
        self.assertEqual(len(frames), 3)
        self.assertEqual([f.type for f in frames], [protocol.DATA, protocol.DATA, protocol.ACK])

    def test_crc_corruption_detected(self):
        raw = bytearray(protocol.encode_data(1, 1, 0, 1, b"x" * 4, last=True))
        raw[-1] ^= 0xFF
        with self.assertRaises(protocol.ProtocolError):
            protocol.FrameDecoder().feed(bytes(raw))

    def test_bad_last_flag_rejected(self):
        raw = bytearray(protocol.encode_data(1, 1, 0, 2, b"a", last=False))
        # flip the low flag bit (offset 4 + header position of flags)
        # header layout: magic(2) version(1) type(1) flags(1) ...
        raw[4 + 4] |= protocol.FLAG_LAST
        with self.assertRaises(protocol.ProtocolError):
            protocol.FrameDecoder().feed(bytes(raw))

    def test_oversized_frame_rejected(self):
        raw = protocol.encode_data(1, 1, 0, 1, b"x" * 32, last=True)
        dec = protocol.FrameDecoder(max_payload=16)
        with self.assertRaises(protocol.ProtocolError):
            dec.feed(raw)


if __name__ == "__main__":
    unittest.main()
