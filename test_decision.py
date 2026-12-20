"""Decisions, reasons, and ack frames. No server."""

from __future__ import annotations

import threading
import time
import unittest

from diavasi_client import data_pb2
from diavasi_client.client import (
    Ack,
    Batch,
    InvalidReason,
    Poison,
    Retry,
    RetryAfter,
    _renew_until,
    ack_envelope,
    nack_envelope,
    validate_reason,
)


class ReasonTest(unittest.TestCase):
    def test_empty_is_allowed(self) -> None:
        self.assertEqual(validate_reason(""), "")

    def test_64_bytes_is_allowed(self) -> None:
        reason = "a" * 64
        self.assertEqual(validate_reason(reason), reason)

    def test_65_bytes_is_rejected(self) -> None:
        with self.assertRaises(InvalidReason):
            validate_reason("a" * 65)

    def test_uppercase_is_rejected(self) -> None:
        with self.assertRaises(InvalidReason):
            validate_reason("Nope")

    def test_space_is_rejected(self) -> None:
        with self.assertRaises(InvalidReason):
            validate_reason("bad reason")

    def test_non_ascii_is_rejected(self) -> None:
        with self.assertRaises(InvalidReason):
            validate_reason("café")


class NackFrameTest(unittest.TestCase):
    def test_poison_sets_class_and_poison(self) -> None:
        batch = Batch(batch_id=3, records=[], attempt_id=9, lease_deadline_unix_ms=0)
        env = nack_envelope(batch, Poison("demo_poison"))
        parsed = data_pb2.Envelope()
        parsed.ParseFromString(env.SerializeToString())
        self.assertEqual(parsed.nack.batch_id, 3)
        self.assertEqual(parsed.nack.attempt_id, 9)
        self.assertTrue(parsed.nack.poison)
        self.assertEqual(getattr(parsed.nack, "class"), data_pb2.NACK_CLASS_POISON)
        self.assertEqual(parsed.nack.reason, "demo_poison")

    def test_retry_is_retryable_and_not_poison(self) -> None:
        batch = Batch(batch_id=1, records=[], attempt_id=2)
        env = nack_envelope(batch, Retry())
        self.assertFalse(env.nack.poison)
        self.assertEqual(getattr(env.nack, "class"), data_pb2.NACK_CLASS_RETRYABLE)
        self.assertEqual(env.nack.reason, "")
        self.assertEqual(env.nack.attempt_id, 2)

    def test_retry_after_sets_delay(self) -> None:
        batch = Batch(batch_id=1, records=[], attempt_id=4)
        env = nack_envelope(batch, RetryAfter(250, "later"))
        self.assertFalse(env.nack.poison)
        self.assertEqual(getattr(env.nack, "class"), data_pb2.NACK_CLASS_RETRY_AFTER)
        self.assertEqual(env.nack.retry_after_ms, 250)
        self.assertEqual(env.nack.reason, "later")

    def test_bad_reason_builds_no_frame(self) -> None:
        batch = Batch(batch_id=1, records=[], attempt_id=1)
        with self.assertRaises(InvalidReason):
            nack_envelope(batch, Poison("Bad"))


class AckFrameTest(unittest.TestCase):
    def test_ack_frame_includes_attempt_id(self) -> None:
        env = ack_envelope(3, 9)
        parsed = data_pb2.Envelope()
        parsed.ParseFromString(env.SerializeToString())
        self.assertEqual(parsed.WhichOneof("body"), "ack")
        self.assertEqual(parsed.ack.batch_id, 3)
        self.assertEqual(parsed.ack.attempt_id, 9)

    def test_ack_by_id_defaults_attempt_to_zero(self) -> None:
        env = ack_envelope(3)
        parsed = data_pb2.Envelope()
        parsed.ParseFromString(env.SerializeToString())
        self.assertEqual(parsed.ack.batch_id, 3)
        self.assertEqual(parsed.ack.attempt_id, 0)


class RenewLoopTest(unittest.TestCase):
    def test_zero_deadline_sends_nothing(self) -> None:
        sent: list[Batch] = []
        batch = Batch(
            batch_id=1,
            records=[],
            attempt_id=1,
            lease_deadline_unix_ms=0,
            received_unix_ms=int(time.time() * 1000),
            received_mono=time.monotonic(),
        )
        stop = threading.Event()
        _renew_until(batch, stop, sent.append)
        self.assertEqual(sent, [])

    def test_long_handler_renews_more_than_once(self) -> None:
        sent: list[Batch] = []
        now_ms = int(time.time() * 1000)
        batch = Batch(
            batch_id=1,
            records=[],
            attempt_id=7,
            lease_deadline_unix_ms=now_ms + 200,
            received_unix_ms=now_ms,
            received_mono=time.monotonic(),
        )
        stop = threading.Event()
        thread = threading.Thread(target=_renew_until, args=(batch, stop, sent.append), daemon=True)
        thread.start()
        time.sleep(0.55)
        stop.set()
        thread.join(timeout=2)
        self.assertGreaterEqual(len(sent), 2)
        self.assertTrue(all(item.attempt_id == 7 for item in sent))

    def test_ack_is_a_decision(self) -> None:
        self.assertIsInstance(Ack(), Ack)


if __name__ == "__main__":
    unittest.main()
