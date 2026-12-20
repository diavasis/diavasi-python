"""Example: consume a group and print batch ids."""

from __future__ import annotations

import argparse
import queue
import sys
import time

from diavasi_client.client import (
    Ack,
    Batch,
    CallError,
    Poison,
    ProtocolError,
    Retry,
    RetryAfter,
    Session,
)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--addr", required=True)
    parser.add_argument("--ca", required=True)
    parser.add_argument("--token", required=True)
    parser.add_argument("--group", required=True)
    parser.add_argument("--consumer", default="python")
    parser.add_argument("--total", type=int, required=True)
    parser.add_argument("--max-in-flight", type=int, default=1)
    parser.add_argument("--halt-after", type=int, default=0)
    parser.add_argument("--nack-first", action="store_true")
    parser.add_argument("--poison-record", type=int)
    parser.add_argument("--retry-after-ms", type=int)
    parser.add_argument("--slow-ms", type=int, default=0)
    parser.add_argument("--auto-renew", action="store_true")
    args = parser.parse_args()

    session = Session(
        addr=args.addr,
        ca=args.ca,
        token=args.token,
        group_id=args.group,
        consumer_id=args.consumer,
        max_in_flight=args.max_in_flight,
    )
    record_ids: list[int] = []
    batch_ids: list[int] = []
    ack_attempts: list[int] = []
    deliveries: list[int] = []
    redelivered: list[tuple[int, int]] = []
    seen_attempt: dict[int, int] = {}
    announced: set[tuple[int, int]] = set()
    acked_ids: set[int] = set()
    poisoned_ids: set[int] = set()
    nack_first_done = False
    retry_after_done = False
    poisoned_once = False
    retry_t0: float | None = None
    retry_ids: set[int] = set()
    retry_gap_ms: int | None = None

    def enough() -> bool:
        if args.poison_record is not None:
            return len(acked_ids) + len(poisoned_ids) >= args.total
        return len(record_ids) >= args.total

    try:
        session.connect()
        while not enough():
            batch = session.next_batch()
            if batch is None:
                break
            deliveries.append(batch.attempt_id)
            for record in batch.records:
                previous = seen_attempt.get(record.record_id)
                if previous is not None and previous != batch.attempt_id:
                    pair = (previous, batch.attempt_id)
                    if pair not in announced:
                        announced.add(pair)
                        redelivered.append(pair)
                seen_attempt[record.record_id] = batch.attempt_id
            if (
                retry_t0 is not None
                and retry_gap_ms is None
                and any(record.record_id in retry_ids for record in batch.records)
            ):
                retry_gap_ms = int((time.monotonic() - retry_t0) * 1000)
            if args.slow_ms:
                session.run_with_renew(
                    batch,
                    lambda: time.sleep(args.slow_ms / 1000),
                    auto_renew=args.auto_renew,
                )
            decision = _decision(
                args,
                batch,
                nack_first_done=nack_first_done,
                retry_after_done=retry_after_done,
                poisoned_once=poisoned_once,
            )
            if isinstance(decision, Ack):
                session.ack(batch)
                ack_attempts.append(batch.attempt_id)
                batch_ids.append(batch.batch_id)
                for record in batch.records:
                    record_ids.append(record.record_id)
                    acked_ids.add(record.record_id)
            else:
                if isinstance(decision, RetryAfter):
                    retry_t0 = time.monotonic()
                    retry_ids = {record.record_id for record in batch.records}
                    retry_after_done = True
                elif isinstance(decision, Retry):
                    nack_first_done = True
                elif isinstance(decision, Poison):
                    poisoned_once = True
                    poisoned_ids.update(record.record_id for record in batch.records)
                session.nack(batch, decision)
            if args.halt_after and len(batch_ids) >= args.halt_after:
                try:
                    session.next_batch(timeout=5)
                except queue.Empty:
                    pass
                break
        else:
            session.leave()
        halted = bool(args.halt_after) and len(batch_ids) >= args.halt_after
        if not halted and not enough():
            sys.stderr.write(
                f"incomplete consume records={len(record_ids)} batches={len(batch_ids)}\n"
            )
            return 1
    except ProtocolError as exc:
        sys.stderr.write(f"{exc}\n")
        return exc.code if 1 <= exc.code <= 8 else 1
    except CallError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    finally:
        session.close()

    print("record_ids " + " ".join(str(record_id) for record_id in record_ids))
    print("batch_ids " + " ".join(str(batch_id) for batch_id in batch_ids))
    print(f"python consumed {len(record_ids)} records in {len(batch_ids)} batches")
    print("ack_attempts " + " ".join(str(attempt) for attempt in ack_attempts))
    print("deliveries " + " ".join(str(attempt) for attempt in deliveries))
    print(f"renews {session.renews}")
    for old, new in redelivered:
        print(f"redelivered {old} {new}")
    if args.retry_after_ms is not None and retry_gap_ms is not None:
        print(f"retry_gap_ms {retry_gap_ms}")
    return 0


def _decision(args, batch: Batch, *, nack_first_done: bool, retry_after_done: bool, poisoned_once: bool):
    ids = [record.record_id for record in batch.records]
    if args.poison_record is not None and not poisoned_once and args.poison_record in ids:
        return Poison("demo_poison")
    if args.nack_first and not nack_first_done:
        return Retry()
    if args.retry_after_ms is not None and not retry_after_done:
        return RetryAfter(args.retry_after_ms)
    return Ack()


if __name__ == "__main__":
    sys.exit(main())
