# Telemetry: concurrency limit and mean requests in flight

**Date**: 2026-12-14
**Crates**: `xet-client` (`AdaptiveConcurrencyController`, `TransferTelemetry`), `xet-data` (`telemetry` module)

## What changed

Every telemetry document (upload and download, summaries and heartbeats) gained two keys, and
`TELEMETRY_SCHEMA_VERSION` is now `5`.

| Key | Type | Value |
|---|---|---|
| `concurrency_limit` | `u64` | The concurrency controller's limit on requests in flight when the document was built. On the summary this is the final limit. |
| `mean_concurrency` | `f64` | Time-weighted mean of the requests in flight from the transfer's start until the document. |

Both describe the document's direction (upload or download) and the endpoint's controller, which
concurrent transfers to the same endpoint in one process share, as `peak_concurrency` already does.
Heartbeats carry the running values, so a transfer longer than five minutes shows how they move.

Upload documents now carry 54 metrics keys and download documents 29.

## API changes

- `AdaptiveConcurrencyController::slot_time()` returns a new `SlotTimeReading { at, held }`: the time
  the controller's slots have been held, summed over slots, since the controller was created.
  `SlotTimeReading::mean_in_flight_since(&earlier)` gives the mean number in flight between two readings.
  A `ConnectionPermit` now counts its slot from acquisition until the last permit sharing it is dropped.
- New `xet_client::cas_client::ConcurrencySnapshot { limit, mean_in_flight }`, returned by
  `TransferTelemetry::concurrency(direction)`.
- `xet_data::telemetry::TransferIdentity` has two new public fields, `upload_concurrency` and
  `download_concurrency`; `CommonMetrics` has `concurrency_limit` and `mean_concurrency`. Code that
  builds either with a struct literal must set them; `From<&TransferTelemetry>` and
  `CommonMetrics::new` fill them.
