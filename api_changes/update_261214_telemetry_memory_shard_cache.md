# Telemetry: system memory and shard cache size

**Date**: 2026-12-14
**Crates**: `xet-data` (`telemetry` module, `SessionShardInterface`)

## What changed

Telemetry documents gained four keys, and `TELEMETRY_SCHEMA_VERSION` is now `4`. Version 3 is left to
the resumed-download keys in #1109.

| Key | Documents | Value |
|---|---|---|
| `system_memory_bytes` | upload and download | Physical memory of the host or VM, from `xet_runtime::utils::system_memory::USABLE_MEMORY`; `0` when it cannot be read |
| `memory_limit_bytes` | upload and download | The process's cgroup memory limit (Linux only); `0` when no limit below the host total is set |
| `shard_cache_bytes` | upload | Size of the `*.mdb` files in the endpoint's shard cache when the session started, after pruning |
| `shard_cache_limit_bytes` | upload | The configured `shard.cache_size_limit` (`HF_XET_SHARD_CACHE_SIZE_LIMIT`) |

Upload documents now carry 52 metrics keys and download documents 25. All four are `u64` and end in
`_bytes`, so the `ds-xet-telemetry` dynamic template maps them as `long`; no server or index change is
needed.

## API changes

- New `xet_data::telemetry::ShardCacheUsage { bytes, limit_bytes }`.
- `UploadMetrics::new` takes a `ShardCacheUsage` after `XorbUploadPaths`.
- `CommonMetrics` has two new public fields, `system_memory_bytes` and `memory_limit_bytes`. Code that
  builds `CommonMetrics` with a struct literal must set them; `CommonMetrics::new` fills them.
- `SessionShardInterface::shard_cache_usage()` returns the measurement taken in `new`.
