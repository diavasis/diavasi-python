"""Connect, read each batch, print each record, and report protocol or gRPC errors.

``decide`` shows a Retry and a Poison. ``main`` acks every batch. Pass
``handler=decide`` to ``consume`` to settle with those decisions instead.
Nack and Renew need a Diavasi server 0.15.0 or newer. RetryAfter needs 0.16.0
or newer.
"""

from __future__ import annotations

import sys

from diavasi_client import CallError, Poison, ProtocolError, Retry, consume


def decide(batch):
    """Ack, unless record 4 is poisoned or attempt 1 still holds record 1."""

    ids = {record.record_id for record in batch.records}
    if 4 in ids:
        return Poison("demo_poison")
    if batch.attempt_id == 1 and 1 in ids:
        return Retry()
    return None


def main() -> int:
    try:
        for batch in consume(
            addr="127.0.0.1:7710",
            ca="/tmp/diavasi-sdk/dataplane-ca.crt",
            token="sdk-demo",
            group_id="demo",
            consumer_id="python",
            expect_records=8,
        ):
            for record in batch.records:
                print(
                    f"batch {batch.batch_id} record {record.record_id} ({len(record.payload)} bytes)"
                )
    except ProtocolError as err:
        print(f"protocol {err.code}: {err.message}", file=sys.stderr)
        return err.code if 1 <= err.code <= 8 else 1
    except CallError as err:
        print(f"grpc {err.status}: {err.message}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
