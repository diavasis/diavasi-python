"""Thin client for the diavasi.data.v1 Consume stream.

The caller settles each batch once, with that batch's attempt_id. record_id
is not an identity: it is 0 for some sources. This module does not store a
cursor.
"""

from __future__ import annotations

import queue
import re
import threading
import time
from dataclasses import dataclass, field

import grpc

from diavasi_client import data_pb2, data_pb2_grpc

_REASON = re.compile(r"[a-z0-9_.-]*")


class ProtocolError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(f"protocol error {code}: {message}")
        self.code = code
        self.message = message


class CallError(Exception):
    """gRPC status from the data plane, including a bad token."""

    def __init__(self, status: str, message: str) -> None:
        super().__init__(f"grpc {status}: {message}")
        self.status = status
        self.message = message


class InvalidReason(ValueError):
    """A nack reason is empty or at most 64 bytes of ``[a-z0-9_.-]``."""

    def __init__(self, reason: object) -> None:
        super().__init__(f"invalid nack reason: {reason!r}")
        self.reason = reason


class Decision:
    """How to settle one batch. Send exactly one Ack or one Nack."""


@dataclass(frozen=True)
class Ack(Decision):
    """The batch is processed."""


@dataclass(frozen=True)
class Retry(Decision):
    """Requeue with the group's backoff. Nack class RETRYABLE, poison false."""

    reason: str = ""


@dataclass(frozen=True)
class RetryAfter(Decision):
    """Requeue after ``retry_after_ms``. Needs a server 0.16.0 or newer."""

    retry_after_ms: int = 0
    reason: str = ""


@dataclass(frozen=True)
class Poison(Decision):
    """Quarantine the batch. Nack class POISON and poison true."""

    reason: str = ""


def validate_reason(reason: str) -> str:
    """Return ``reason`` when it is empty or at most 64 bytes of ``[a-z0-9_.-]``."""

    if not isinstance(reason, str):
        raise InvalidReason(reason)
    if len(reason.encode("utf-8")) > 64 or _REASON.fullmatch(reason) is None:
        raise InvalidReason(reason)
    return reason


@dataclass
class Record:
    record_id: int
    payload: bytes


@dataclass
class Batch:
    batch_id: int
    records: list[Record]
    attempt_id: int = 0
    lease_deadline_unix_ms: int = 0
    received_unix_ms: int = 0
    received_mono: float = 0.0


def _envelope() -> data_pb2.Envelope:
    return data_pb2.Envelope(version=1)


def ack_envelope(batch_id: int, attempt_id: int = 0) -> data_pb2.Envelope:
    env = _envelope()
    env.ack.batch_id = batch_id
    env.ack.attempt_id = attempt_id
    return env


def _set_nack_class(nack: data_pb2.Nack, value: int) -> None:
    setattr(nack, "class", value)


def nack_envelope(batch: Batch, decision: Decision) -> data_pb2.Envelope:
    """Build one Nack. Raises ``InvalidReason`` and does not touch the stream."""

    env = _envelope()
    nack = env.nack
    nack.batch_id = batch.batch_id
    nack.attempt_id = batch.attempt_id
    nack.poison = False
    if isinstance(decision, Retry):
        nack.reason = validate_reason(decision.reason)
        _set_nack_class(nack, data_pb2.NACK_CLASS_RETRYABLE)
    elif isinstance(decision, RetryAfter):
        if not isinstance(decision.retry_after_ms, int) or isinstance(decision.retry_after_ms, bool):
            raise InvalidReason(decision.retry_after_ms)
        if decision.retry_after_ms < 0:
            raise InvalidReason(decision.retry_after_ms)
        nack.reason = validate_reason(decision.reason)
        nack.retry_after_ms = decision.retry_after_ms
        _set_nack_class(nack, data_pb2.NACK_CLASS_RETRY_AFTER)
    elif isinstance(decision, Poison):
        nack.reason = validate_reason(decision.reason)
        nack.poison = True
        _set_nack_class(nack, data_pb2.NACK_CLASS_POISON)
    else:
        raise TypeError(f"nack decision must be Retry, RetryAfter, or Poison, got {decision!r}")
    return env


def renew_envelope(batch: Batch) -> data_pb2.Envelope:
    env = _envelope()
    env.renew.batch_id = batch.batch_id
    env.renew.attempt_id = batch.attempt_id
    return env


def _renew_until(batch: Batch, stop: threading.Event, send) -> None:
    """Renew at halfway to the deadline, then every L/2, until ``stop`` is set.

    ``L`` is ``lease_deadline_unix_ms - received_unix_ms``. A zero deadline
    does nothing. One renew is not enough when the handler outlasts the lease.
    """

    deadline = batch.lease_deadline_unix_ms
    if not deadline:
        return
    received = batch.received_unix_ms or int(time.time() * 1000)
    lease = deadline - received
    if lease <= 0:
        return
    half_s = lease / 2000.0
    received_mono = batch.received_mono or time.monotonic()
    next_mono = received_mono + half_s
    while not stop.is_set():
        wait = next_mono - time.monotonic()
        if wait > 0 and stop.wait(wait):
            return
        if stop.is_set():
            return
        send(batch)
        next_mono = time.monotonic() + half_s


@dataclass
class Session:
    addr: str
    ca: str
    token: str
    group_id: str
    consumer_id: str
    max_in_flight: int = 1
    _outbound: queue.Queue = field(default_factory=queue.Queue, init=False, repr=False)
    _inbound: queue.Queue = field(default_factory=queue.Queue, init=False, repr=False)
    _channel: grpc.Channel | None = field(default=None, init=False, repr=False)
    _thread: threading.Thread | None = field(default=None, init=False, repr=False)
    _closed: bool = field(default=False, init=False, repr=False)
    _renews: int = field(default=0, init=False, repr=False)
    _renews_lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def connect(self) -> None:
        with open(self.ca, "rb") as handle:
            pem = handle.read()
        creds = grpc.ssl_channel_credentials(root_certificates=pem)
        self._channel = grpc.secure_channel(
            self.addr,
            creds,
            options=(("grpc.ssl_target_name_override", "localhost"),),
        )
        stub = data_pb2_grpc.DataPlaneStub(self._channel)
        hello = _envelope()
        hello.hello.protocol_version = 1
        self._outbound.put((hello, None))
        metadata = (("authorization", f"Bearer {self.token}"),)

        def requests():
            while True:
                item = self._outbound.get()
                if item is None:
                    return
                env, done = item
                yield env
                if done is not None:
                    done.set()

        def read() -> None:
            sent_flow = False
            try:
                for env in stub.Consume(requests(), metadata=metadata):
                    which = env.WhichOneof("body")
                    if which == "hello_ack":
                        join = _envelope()
                        join.join_group.group_id = self.group_id
                        join.join_group.consumer_id = self.consumer_id
                        self._outbound.put((join, None))
                    elif which == "joined":
                        if not sent_flow:
                            sent_flow = True
                            flow = _envelope()
                            flow.flow_control.max_in_flight = self.max_in_flight
                            self._outbound.put((flow, None))
                            self._inbound.put(("joined", None))
                    elif which == "record_batch":
                        records = [
                            Record(record_id=record.record_id, payload=bytes(record.payload))
                            for record in env.record_batch.records
                        ]
                        batch = Batch(
                            batch_id=env.record_batch.batch_id,
                            records=records,
                            attempt_id=env.record_batch.attempt_id,
                            lease_deadline_unix_ms=env.record_batch.lease_deadline_unix_ms,
                            received_unix_ms=int(time.time() * 1000),
                            received_mono=time.monotonic(),
                        )
                        self._inbound.put(("batch", batch))
                    elif which == "heartbeat":
                        beat = _envelope()
                        beat.heartbeat.SetInParent()
                        self._outbound.put((beat, None))
                    elif which == "error":
                        self._inbound.put(("error", (env.error.code, env.error.message)))
                        return
                    else:
                        self._inbound.put(("error", (2, f"unexpected frame {which}")))
                        return
                self._inbound.put(("done", None))
            except grpc.RpcError as exc:
                self._inbound.put(("grpc", (exc.code().name, exc.details() or "")))

        self._thread = threading.Thread(target=read, name="diavasi-client", daemon=True)
        self._thread.start()
        kind, payload = self._inbound.get(timeout=30)
        self._raise(kind, payload)

    def next_batch(self, timeout: float = 60) -> Batch | None:
        kind, payload = self._inbound.get(timeout=timeout)
        if kind == "batch":
            return payload
        if kind == "done":
            return None
        self._raise(kind, payload)
        return None

    def ack(self, batch: Batch | int) -> None:
        """Ack a batch id with attempt 0, or a ``Batch`` with its attempt id."""

        if isinstance(batch, Batch):
            self._send(ack_envelope(batch.batch_id, batch.attempt_id))
        else:
            self._send(ack_envelope(int(batch), 0))

    def nack(self, batch: Batch, decision: Decision) -> None:
        """Nack ``batch`` once. A bad reason raises ``InvalidReason`` and sends nothing."""

        self._send(nack_envelope(batch, decision))

    def renew(self, batch: Batch) -> None:
        """Extend the soft lease. Needs a server 0.15.0 or newer."""

        self._send(renew_envelope(batch))
        with self._renews_lock:
            self._renews += 1

    @property
    def renews(self) -> int:
        with self._renews_lock:
            return self._renews

    def run_with_renew(self, batch: Batch, fn, auto_renew: bool = False):
        """Run ``fn`` while renewing ``batch`` when ``auto_renew`` is set.

        A zero ``lease_deadline_unix_ms`` sends no Renew. The loop stops when
        ``fn`` returns, before the caller settles the batch.
        """

        stop = threading.Event()
        errors: list[BaseException] = []

        def send(item: Batch) -> None:
            try:
                self.renew(item)
            except Exception as exc:
                errors.append(exc)
                stop.set()

        thread: threading.Thread | None = None
        if auto_renew and batch.lease_deadline_unix_ms:
            thread = threading.Thread(
                target=_renew_until,
                args=(batch, stop, send),
                name="diavasi-renew",
                daemon=True,
            )
            thread.start()
        try:
            return fn()
        finally:
            stop.set()
            if thread is not None:
                thread.join(timeout=6)
            if errors:
                raise errors[0]

    def leave(self) -> None:
        env = _envelope()
        env.leave.SetInParent()
        self._send(env)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._outbound.put(None)
        if self._thread is not None:
            self._thread.join(timeout=5)
        if self._channel is not None:
            self._channel.close()

    def _send(self, env: data_pb2.Envelope) -> None:
        done = threading.Event()
        self._outbound.put((env, done))
        if not done.wait(5):
            raise CallError("UNAVAILABLE", "timed out sending a frame")

    def __enter__(self) -> Session:
        self.connect()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    @staticmethod
    def _raise(kind: str, payload) -> None:
        if kind == "joined":
            return
        if kind == "error":
            code, message = payload
            raise ProtocolError(code, message)
        if kind == "grpc":
            status, message = payload
            raise CallError(status, message)
        raise CallError("UNKNOWN", f"session ended during handshake ({kind})")


def _handler_decision(result):
    if result is None or isinstance(result, Ack):
        return Ack()
    if isinstance(result, (Retry, RetryAfter, Poison)):
        return result
    raise TypeError(f"handler must return None, Ack, Retry, RetryAfter, or Poison, got {result!r}")


def _on_handler_failure(on_handler_error: str) -> Decision:
    if on_handler_error == "retry":
        return Retry("handler_error")
    if on_handler_error == "poison":
        return Poison("handler_error")
    raise ValueError("on_handler_error must be raise, retry, or poison")


def consume(
    addr: str,
    ca: str,
    token: str,
    group_id: str,
    consumer_id: str,
    max_in_flight: int = 1,
    halt_after_acks: int | None = None,
    expect_records: int | None = None,
    *,
    handler=None,
    auto_renew: bool = False,
    on_handler_error: str = "raise",
):
    """Yield batches.

    With no ``handler``, continuing the iterator acks the batch just yielded,
    including its ``attempt_id``. ``handler`` is called with the batch and its
    return value is settled before the yield: ``None`` or ``Ack`` acks, and
    ``Retry``, ``RetryAfter``, or ``Poison`` nacks. Do not settle that batch
    again.

    ``on_handler_error`` is ``raise`` (default), ``retry``, or ``poison``.
    ``raise`` propagates the error and closes the stream without a Nack.
    ``retry`` and ``poison`` nack with reason ``handler_error``.

    ``auto_renew`` renews a non-zero lease while the handler runs, or while the
    caller is inside the yield when no handler is passed. It is off by default.

    ``halt_after_acks`` closes the stream after that many acks and does not
    send Leave. ``expect_records`` sends Leave once that many records have
    been acked.

    Nack and Renew need a Diavasi server 0.15.0 or newer. RetryAfter needs
    0.16.0 or newer.
    """

    if on_handler_error not in {"raise", "retry", "poison"}:
        raise ValueError("on_handler_error must be raise, retry, or poison")

    session = Session(addr, ca, token, group_id, consumer_id, max_in_flight)
    session.connect()
    acked = 0
    seen = 0
    try:
        while True:
            batch = session.next_batch()
            if batch is None:
                break
            if handler is None:
                stop = _start_renew(session, batch, auto_renew)
                try:
                    yield batch
                finally:
                    _stop_renew(stop)
                    session.ack(batch)
                acked += 1
                seen += len(batch.records)
            else:
                decision = _call_handler(session, batch, handler, auto_renew, on_handler_error)
                if isinstance(decision, Ack):
                    session.ack(batch)
                    acked += 1
                    seen += len(batch.records)
                else:
                    session.nack(batch, decision)
                yield batch
            if halt_after_acks is not None and acked >= halt_after_acks:
                return
            if expect_records is not None and seen >= expect_records:
                session.leave()
                return
        session.leave()
    finally:
        session.close()


def _start_renew(session: Session, batch: Batch, auto_renew: bool) -> threading.Event | None:
    if not auto_renew or not batch.lease_deadline_unix_ms:
        return None
    stop = threading.Event()

    def send(item: Batch) -> None:
        session.renew(item)

    thread = threading.Thread(
        target=_renew_until,
        args=(batch, stop, send),
        name="diavasi-renew",
        daemon=True,
    )
    thread.start()
    stop._thread = thread  # type: ignore[attr-defined]
    return stop


def _stop_renew(stop: threading.Event | None) -> None:
    if stop is None:
        return
    stop.set()
    thread = getattr(stop, "_thread", None)
    if thread is not None:
        thread.join(timeout=6)


def _call_handler(session: Session, batch: Batch, handler, auto_renew: bool, on_handler_error: str):
    try:
        result = session.run_with_renew(batch, lambda: handler(batch), auto_renew=auto_renew)
    except Exception:
        if on_handler_error == "raise":
            raise
        return _on_handler_failure(on_handler_error)
    return _handler_decision(result)
