# Python client

[![CI](https://github.com/diavasis/diavasi-python/actions/workflows/ci.yml/badge.svg)](https://github.com/diavasis/diavasi-python/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/diavasi-client.svg)](https://pypi.org/project/diavasi-client/)
[![Python](https://img.shields.io/pypi/pyversions/diavasi-client.svg)](https://pypi.org/project/diavasi-client/)
[![license](https://img.shields.io/github/license/diavasis/diavasi-python)](https://github.com/diavasis/diavasi-python/blob/main/LICENSE)

`diavasi_client.consume` is a thin client of `diavasi.data.v1`. It opens a TLS stream, sends the bearer token, Hello version 1, then JoinGroup. The iterator yields each batch. Continuing the iterator acks that `batch_id`. The client stores no cursor and does not dedupe on `record_id`. A dropped stream is how unacked batches return. Reconnect with the same `consumer_id` and the server replays them.

`proto/data.proto` in this repository is the copy of `diavasi.data.v1` from [github.com/diavasis/diavasi](https://github.com/diavasis/diavasi) tag `v0.16.0` (same bytes as `v0.17.0`). Package `diavasi-client` is version 0.2.0.

## Install

```bash
pip install diavasi-client==0.2.0
```

From a checkout of this repository:

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
export PYTHONPATH=.
```

## Library

```python
from diavasi_client import CallError, ProtocolError, consume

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
            print(f"batch {batch.batch_id} record {record.record_id} ({len(record.payload)} bytes)")
except ProtocolError as err:
    print(f"protocol {err.code}: {err.message}")
except CallError as err:
    print(f"grpc {err.status}: {err.message}")
```

The same program is `examples/process.py`. From the repo root, after the server and the `demo` group are up:

```bash
PYTHONPATH=. .venv/bin/python examples/process.py
```

`consume()` acks in a `finally` around the yield, so breaking out of the loop still acks the current batch, and the ack carries that batch's `attempt_id`. `expect_records` sends Leave once that many records are acked. `halt_after_acks` closes after that many acks and does not send Leave. `Session.ack(batch_id)` still sends attempt id 0. `Session.ack(batch)` sends the batch's attempt id. Settle each batch once: one Ack or one Nack, never both.

`handler=` settles the return value before the batch is yielded. `None` or `Ack` acks. `Retry` nacks as class `RETRYABLE` with `poison` false. `RetryAfter(ms)` nacks as class `RETRY_AFTER` and sets `retry_after_ms`. `Poison` nacks as class `POISON` and sets `poison` true. `on_handler_error` defaults to `"raise"`: the exception propagates and the stream closes with no Nack, as in 0.1.0. `"retry"` and `"poison"` nack with reason `handler_error`. A reason must be empty or at most 64 bytes of `[a-z0-9_.-]`. Anything else raises `InvalidReason` and sends nothing.

`auto_renew` defaults to off. While a handler runs, a non-zero `lease_deadline_unix_ms` is renewed at halfway to the deadline and then every half lease until the handler returns. A zero deadline sends no Renew. Nack and Renew need a Diavasi server 0.15.0 or newer. `RetryAfter` needs 0.16.0 or newer. This client does not read the server version.

```python
from diavasi_client import Poison, Retry, consume

def decide(batch):
    ids = {record.record_id for record in batch.records}
    if 4 in ids:
        return Poison("demo_poison")
    if batch.attempt_id == 1 and 1 in ids:
        return Retry()
    return None

for batch in consume(
    addr="127.0.0.1:7710",
    ca="/tmp/diavasi-sdk/dataplane-ca.crt",
    token="sdk-demo",
    group_id="demo",
    consumer_id="python",
    expect_records=8,
    handler=decide,
):
    pass
```

The same Retry and Poison choices are `decide` in `examples/process.py`.

`ProtocolError` carries the protocol code. `CallError` carries a gRPC status. A bad token raises `CallError` with status `UNAUTHENTICATED` and message `unauthorized`. A group that is not running raises `ProtocolError` with code 5.

| Code | Meaning |
| --- | --- |
| 1 | Bad version |
| 2 | Bad state |
| 3 | Unknown ack |
| 4 | Duplicate ack |
| 5 | Group is not running |
| 6 | Unsupported |
| 7 | Internal |
| 8 | Heartbeat timeout |

## Example

```bash
PYTHONPATH=. python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8
```

Flags: `--addr`, `--ca`, `--token`, `--group`, `--consumer`, `--total`, `--max-in-flight` (default 1), `--halt-after`, `--nack-first`, `--poison-record`, `--retry-after-ms`, `--slow-ms`, `--auto-renew`. The last occurrence of a flag wins. The example prints `record_ids`, `batch_ids`, `ack_attempts`, `deliveries`, and `renews`.

`--nack-first` is a Retry of the first batch with an empty reason. The redelivery and every other batch are acked. `--poison-record N` poisons the batch that contains record id `N` with reason `demo_poison`. Nack and Renew need server 0.15.0 or newer. `--retry-after-ms` is a RetryAfter of the first batch and needs server 0.16.0 or newer.

```bash
PYTHONPATH=. python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 --nack-first

PYTHONPATH=. python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 --poison-record 4
```

```bash
docker compose -f clients/docker-compose.yml --profile python up --abort-on-container-exit
```

## Test

From a checkout, after the install steps above:

```bash
PYTHONPATH=. .venv/bin/python -m unittest test_decision.py test_consume.py -v
```

That is the same command CI runs. `test_decision.py` needs no server. It covers reason tokens, Ack and Nack frames, and the renew loop.

`test_consume.py` skips until `DIAVASI_DATA_ADDR`, `DIAVASI_CA`, and `DIAVASI_API_TOKEN` are set. With those set, it consumes `DIAVASI_TOTAL` records (default 8) from `DIAVASI_GROUP` (default `sdk`, not `demo`) as consumer `python-test`. The other test joins `sdk-missing` and expects protocol error 5. A finished synthetic group leaves the consume test waiting on heartbeats. Pause, delete, create, and start that group before another live run. Delete returns 409 while the group is running, and start resumes the cursor.

Nack and Renew need a Diavasi server 0.15.0 or newer. `RetryAfter` needs 0.16.0 or newer. Use a server at 0.16.0 or newer for the full 0.2.0 suite.

### Local server

From the server repository, start a current build:

```bash
./target/debug/diavasi serve \
  --bind 127.0.0.1:7700 --data-bind 127.0.0.1:7710 \
  --store /tmp/diavasi-sdk/state --token sdk-demo
```

The data-plane CA is `/tmp/diavasi-sdk/dataplane-ca.crt`. Create a synthetic group, then start it:

```bash
curl -fsS -X POST -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo/pause || true
curl -fsS -X DELETE -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo || true
curl -fsS -H "Authorization: Bearer sdk-demo" -H "content-type: application/json" \
  -d '{"group_id":"demo","total_records":8,"payload_size":8,"max_buffer_records":64,"max_buffer_bytes":65536,"batch_max_records":4,"batch_timeout_ms":200,"ordering_contract":"synthetic-u64"}' \
  http://127.0.0.1:7700/v1/groups
curl -fsS -X POST -H "Authorization: Bearer sdk-demo" \
  http://127.0.0.1:7700/v1/groups/demo/start
```

Then run the live tests against that group:

```bash
export DIAVASI_DATA_ADDR=127.0.0.1:7710
export DIAVASI_CA=/tmp/diavasi-sdk/dataplane-ca.crt
export DIAVASI_API_TOKEN=sdk-demo
export DIAVASI_GROUP=demo
export DIAVASI_TOTAL=8
PYTHONPATH=. .venv/bin/python -m unittest test_consume.py -v
```

The same reset belongs before each CLI run in the Example section. After the live tests, `demo` has already delivered its 8 records, so a second consume of that group waits on heartbeats until you reset it.

Retry, poison, and RetryAfter use `batch_max_records` 1, so one nack affects one record. Renew uses `batch_max_records` 4 and `batch_timeout_ms` 1000. Recreate `demo` with those values before each of these runs:

```bash
# Retry: batch_max_records 1, batch_timeout_ms 1000. Prints redelivered.
PYTHONPATH=. .venv/bin/python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 --nack-first

# Poison record 3: batch_max_records 1. record_ids omits 3.
# GET /v1/groups/demo/quarantine has identity [{"U64": 3}], reason poison_nack, note demo_poison.
PYTHONPATH=. .venv/bin/python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 --poison-record 3

# RetryAfter: batch_max_records 1, batch_timeout_ms 1000. Prints retry_gap_ms.
PYTHONPATH=. .venv/bin/python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 --retry-after-ms 500

# Renew: batch_max_records 4, batch_timeout_ms 1000. Prints renews.
PYTHONPATH=. .venv/bin/python -m diavasi_client \
  --addr 127.0.0.1:7710 --ca /tmp/diavasi-sdk/dataplane-ca.crt \
  --token sdk-demo --group demo --consumer python --total 8 \
  --slow-ms 2500 --auto-renew
```

A successful basic run prints 8 `record_ids`, non-zero `ack_attempts`, and `renews 0`. `--nack-first` prints `redelivered` with two different attempt ids. `--retry-after-ms 500` prints `retry_gap_ms` of at least 500. `--slow-ms 2500 --auto-renew` prints `renews` of at least 1, and `deliveries` matches `ack_attempts`.

The reset commands and the same scenarios for every client are in the server repository's [clients/README.md](https://github.com/diavasis/diavasi/blob/main/clients/README.md).

## Stage 0 bench

The TCP bench client in this tree speaks a different protocol from `data.proto`.

```bash
mise install
mise exec -- python -m venv .venv
mise exec -- .venv/bin/pip install -r requirements.txt
mise exec -- .venv/bin/python -m diavasi_bench.gen_proto
```

```bash
# terminal 1
cargo run -p diavasi --bin diavasi-transport-bench --features transport-bench -- \
  --transport tcp --role server --listen 127.0.0.1:9800 --smoke

# terminal 2
PYTHONPATH=. .venv/bin/python -m diavasi_bench \
  --connect 127.0.0.1:9800 --total-records 200 \
  --output docs/bench/results.jsonl
```
