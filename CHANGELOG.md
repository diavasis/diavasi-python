# Changelog

## 0.2.0

* Record batches carry `attempt_id` and `lease_deadline_unix_ms`. An ack of a batch this client just received sends that attempt id. `Session.ack(batch_id)` still sends attempt id 0.
* `Ack`, `Retry`, `RetryAfter`, and `Poison`. `Session.nack` and `Session.renew`. A handler return of `None` acks. `on_handler_error` is `raise` (no Nack, same as 0.1.0), `retry`, or `poison`.
* `auto_renew` extends a non-zero soft lease until the handler returns.
* Nack and Renew need a Diavasi server 0.15.0 or newer. `RetryAfter` needs 0.16.0 or newer.

## 0.1.0

First release of the PyPI package `diavasi-client`.
