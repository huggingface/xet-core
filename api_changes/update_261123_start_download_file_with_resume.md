# Resumable downloads: `XetFileDownloadGroup::start_download_file`; `download_file_to_path` deprecated

**Date**: 2026-11-23
**Crates**: `hf-xet` (`xet_session::XetFileDownloadGroup`), `xet-data` (`FileDownloadSession`,
`FileReconstructor`, `DataError`, `GroupProgress`, `GroupProgressReport`, `file_reconstruction` exports,
`telemetry`),
`xet-client` (`FileRange`), `hf_xet` (Python)

## What changed

File downloads can resume from a partial local file. The `hf-xet` API gains new methods that take a
`resume` flag, and the old methods are deprecated without changing their signatures. Group progress
reports and download telemetry count resumed files and files downloaded again after a failed resume.

Resume is driven by a **resume metadata file**: a small file, written alongside the download,
that records the length of every chunk already written to disk. The metadata file is what makes a resumed
file verifiable — a file uploaded by a different chunker cannot be re-chunked locally to reproduce
its xet hash, so the recorded lengths are the only way to recover the chunk sequence the hash was
built from. See "On-disk artifacts" below.

### New: `XetFileDownloadGroup::start_download_file` / `start_download_file_blocking`

```rust
pub async fn start_download_file(&self, file_info: XetFileInfo, dest_path: PathBuf, resume: bool)
    -> Result<XetFileDownload, XetError>;
pub fn start_download_file_blocking(&self, file_info: XetFileInfo, dest_path: PathBuf, resume: bool)
    -> Result<XetFileDownload, XetError>;
```

The same as `download_file_to_path` / `download_file_to_path_blocking` plus `resume`. Like them, they
return a `XetFileDownload` handle immediately; the download runs in the background and `finish`
waits for it. The name matches the Python method, `XetFileDownloadGroup.start_download_file`.

With `resume = false`, `dest_path` is truncated to zero and rewritten, exactly as before.

With `resume = true`:

- A missing or empty `dest_path` is a fresh download; the flag is dropped.
- Otherwise the session looks for the metadata belonging to this `(file hash, destination path)`
  pair. The resume point is the end of the last complete chunk recorded there that still fits
  within the file's current length. `dest_path` is truncated to that point and the download
  continues from it, so a partial trailing chunk is always refetched.
- **No usable metadata file means no resume.** A missing file, or one written for a different file
  hash or format version, resets the resume point to zero: `dest_path` is truncated and downloaded
  in full. This is not an error and is not logged as one. A file copied from elsewhere, or one
  whose metadata was deleted, therefore downloads from scratch even with `resume = true`.
- After a resume that actually appended bytes, the file's xet hash is recomputed from the
  metadata's chunk lengths and compared with `file_info`. On a mismatch, on a `ResumeMetadataError`
  raised while hashing, or if `file_info` carries a size and the file's size differs from it, a
  warning is logged and the file is downloaded again from scratch. The check reads and hashes every byte of the file, so a resume costs a full local
  read. Its memory use is bounded at a few tens of kilobytes regardless of file size.
- A file that is already complete appends zero bytes and is still verified.

### Deprecated: `download_file_to_path` / `download_file_to_path_blocking`

Signatures and behavior are unchanged; both carry `#[deprecated(since = "1.9.0")]`. They are
equivalent to the new methods with `resume = false`.

Migration:

```rust
// Before
let handle = group.download_file_to_path(info, dest).await?;
let handle = group.download_file_to_path_blocking(info, dest)?;

// After: same behavior
let handle = group.start_download_file(info, dest, false).await?;
let handle = group.start_download_file_blocking(info, dest, false)?;

// After: resume a partial file
let handle = group.start_download_file(info, dest, true).await?;
```

Builds that deny warnings, such as this workspace's `strict` feature, fail on calls to the
deprecated methods until they are migrated. Every caller in this repository has been migrated.

### Python: `start_download_file` gained an optional `resume` argument

```python
group.start_download_file(file_info, dest_path, resume=False)
```

Defaults to `False`, so existing calls are unaffected. `resume=True` behaves as described above.

## Progress accounting

For a resumed file, the item's `total_bytes` is the number of bytes still to download — the file
size minus the resume offset — not the full file size. The bytes already on disk are never counted
as completed.

A file that is already complete reports `total_bytes = 0` and so contributes nothing to the group
totals. A group in which every file is already present reports `0 / 0`; divide with care.

When verification fails, the file is downloaded again under the same item id, and the abandoned
attempt is dropped with `GroupProgress::remove_item` before the replacement is registered, so a
file is counted once however many attempts it took.

`remove_item` changed behaviour: it no longer unwinds the item's **transfer** bytes, only its
logical ones. Transfer bytes measure what actually crossed the network, and the telemetry payload
reports that counter as the session's network cost, so unwinding them would under-report real
traffic — by nearly half for a resume that failed verification. After such a retry
`total_transfer_bytes` therefore legitimately exceeds `total_bytes`. Both transfer counters keep
the removed item's share, so they stay balanced against each other and `assert_complete` still
holds.

### Resume counts in `GroupProgressReport`: **breaking for struct literals**

```rust
pub struct GroupProgressReport {
    // ... existing fields ...
    /// Downloads that reused a prefix already on disk. Always 0 for uploads.
    pub resumed_files: u64,
    /// Resumed downloads that failed verification and were downloaded again from scratch.
    /// A subset of `resumed_files`. Always 0 for uploads.
    pub resume_fallback_files: u64,
    pub shard: Option<ShardUploadProgressReport>,
}
```

A download counts as resumed only when it actually kept part of the local file, that is, when
usable resume metadata gave a non-zero resume point. With `resume = true`, a missing or empty
`dest_path`, or one without usable metadata (missing, or written for a different hash or format
version), downloads in full and is **not** counted. An already-complete file with matching
metadata is counted: it reuses the whole file and is verified.

A resumed download that fails verification (hash or size mismatch, or a `ResumeMetadataError`
while hashing) and is downloaded again counts in both fields. The counts are group-level, so the
fallback's `remove_item` does not affect them.

`GroupProgressReport` is not `#[non_exhaustive]`, so code that builds one with a struct literal must
add both fields (`0` is correct when nothing was resumed), or use `..Default::default()`. In this
repository that was only `xet_pkg/src/legacy/progress_tracking/callback_bridge.rs` (a test helper).

The report is a `pyclass(get_all)`, so Python callers see `report.resumed_files` and
`report.resume_fallback_files` on `XetFileDownloadGroup.progress()`, in progress callbacks, and in
the group's final report. Upload reports carry the same attributes with value `0`.

### Download telemetry: two new keys, schema version 3

| Key | Type | Source |
|---|---|---|
| `resumed_file_count` | `u64` | `GroupProgressReport::resumed_files` |
| `resume_fallback_count` | `u64` | `GroupProgressReport::resume_fallback_files` |

Both appear on every download document (terminal, heartbeat, and the `Drop` path); upload
documents are unchanged. A download document now carries 25 `metrics` keys, pinned by
`DOWNLOAD_KEYS` in `xet_data/src/telemetry/payload.rs`. `TELEMETRY_SCHEMA_VERSION` is bumped from 2
to 3. The `_count` suffix maps to `long` through the `ds-xet-telemetry` dynamic templates.

Byte metrics on a resumed download follow the progress semantics above: `total_bytes` and
`transfer_bytes` exclude the prefix already on disk, and after a fallback the file's logical bytes
are counted once at full size while the abandoned attempt's transfer bytes stay counted.

### Group totals are no longer monotonic

Worth checking in any downstream progress consumer. `GroupProgress::remove_item` could always
lower `total_bytes` and `total_bytes_completed`, but had no callers, so in practice those counters
only ever grew. This branch adds the first caller, so a decrease is now reachable. Code that turns
successive snapshots into increments must tolerate that — a
`saturating_sub` against a decreasing value yields a zero increment and silently keeps the older,
larger total, and then counts the recovery as new work.

`xet_pkg::legacy::progress_tracking` does exactly this (`callback_bridge.rs` derives increments
with `saturating_sub`; `ProgressUpdate::merge_in` keeps the `max` of absolute totals). The decrease
is only observable in the short window between an item being re-registered and its replacement
being sized. `download_file_with_id` keeps those two steps adjacent to keep that window small, but
a consumer that must be exact should read absolute values rather than accumulate increments.

## `xet-data`: changed in place, no deprecation period

`xet-data` is meant to be used through `hf-xet`, so its changes are not staged.

### `FileDownloadSession`

`download_file` and `download_file_background` take a third argument, `resume: bool`. Pass `false`
for the previous behavior; the return value is unchanged.

```rust
// Before
let (id, n_bytes) = session.download_file(&file_info, &path).await?;
// After
let (id, n_bytes) = session.download_file(&file_info, &path, false).await?;
```

### `GroupProgress` resume counters

`GroupProgress::inc_resumed_files()` and `inc_resume_fallback()` are new. `FileDownloadSession`
calls them; other code should not need to.

### `DownloadMetrics::new` takes the progress report

```rust
// Before
DownloadMetrics::new(common)
// After
DownloadMetrics::new(common, &progress)
```

### `DataError` gained a variant

```rust
DataError::ResumeMetadata(#[from] ResumeMetadataError)
```

`DataError` is not `#[non_exhaustive]`, so a downstream `match` without a wildcard arm stops
compiling until it handles the new variant.

### `FileReconstructor::reconstruct_to_file`

```rust
// Before
pub async fn reconstruct_to_file(self, path: &Path, write_offset: Option<u64>, truncate_file: bool)
    -> Result<u64>;
// After
pub async fn reconstruct_to_file(
    self,
    path: &Path,
    write_offset: Option<u64>,
    set_file_length: Option<u64>,
    resume_metadata_writer: Option<ResumeMetadataWriter>,
) -> Result<u64>;
```

`truncate_file: bool` became `set_file_length: Option<u64>`, which is applied with `set_len` before
reconstruction starts and can extend a file with zero bytes as well as shorten it:

| Before | After |
| --- | --- |
| `truncate_file: true` | `set_file_length: Some(0)` |
| `truncate_file: false` | `set_file_length: None` |
| — | `set_file_length: Some(n)` — new: start from an existing `n`-byte prefix |

The file is now always opened with `truncate(false)`; the length is set explicitly. The return
value is unchanged.

`resume_metadata_writer` is the new last argument. Pass `None` to keep the previous behavior; pass
`Some(writer)` to have each term's original chunk lengths appended to the metadata as that term is
written. Records are written only after the bytes they describe have been written, so the metadata
file can lag the data file but never lead it.

This parameter and the type are `#[cfg(not(target_family = "wasm"))]`; the wasm build has no
metadata files.

### New public exports from `xet_data::file_reconstruction`

- `ResumeMetadataWriter`, `ResumeMetadataReader`, `ResumeMetadataError` — non-wasm only.
- `ChunkData` (`{ offset: usize, size: usize }`), previously reachable only through
  `XorbBlockData::chunks`.

### Other internal signature changes that will conflict on merge

- `DataFuture` resolves to `(Bytes, Vec<u32>)` instead of `Bytes`; the second element is the
  original lengths of the chunks the data came from. A term that starts inside a chunk does **not**
  report that chunk — the term covering the bytes before it reports it in full — so concatenating
  the lengths across a file's terms yields each chunk exactly once, which is what makes them usable
  as the file's chunk boundaries. A term that ends inside a chunk still reports it in full, so the
  lengths can cover more bytes than the returned data when a range ends mid-chunk. The type is not
  re-exported from
  `file_reconstruction`, but `DataWriter::set_next_term_data_source` takes it, and
  `FileTerm::extract_bytes` and `XorbBlock` now produce it.
- `SequentialWriter::new` (crate-private) takes a fifth argument, `Option<ResumeMetadataWriter>`.
- `XorbBlockData::chunks` is `Vec<(usize, ChunkData)>`, replacing a flat byte-offset vector, so
  each chunk now carries its own size rather than being derived from the next offset.
- `ResumeMetadataWriter` and `ResumeMetadataReader` return `ResumeMetadataError` instead of
  `std::io::Error` for metadata operations. `ResumeMetadataReader::read_batch` also returns
  `Result<(), ResumeMetadataError>` instead of `std::io::Result<()>`. It rejects zero and oversized
  chunk lengths with
  `ResumeMetadataError::InvalidChunkLength`; file I/O failures use `ResumeMetadataError::Io`,
  which converts into `DataError::ResumeMetadata`.

## `xet-client`: `FileRange::from_offset`

```rust
pub fn from_offset(offset: u64) -> Self // == FileRange::new(offset, u64::MAX)
```

An open-ended range starting at `offset`. `FileRange::from_offset(0)` is equivalent to
`FileRange::full()`.

## On-disk artifacts

Resume metadata lives in a `resume_metadata` directory inside the parent of
`shard_cache_directory`, which makes it a sibling of the `shard-cache` directory in every session
layout. One file per download:

```
<parent of shard_cache_directory>/resume_metadata/<file hash hex>-<hash of absolute dest path hex>
```

For a default endpoint-backed session that is
`<xet cache root>/<endpoint tag>/resume_metadata/`, next to `<endpoint tag>/shard-cache/`.

The destination is mixed into the name so that two concurrent downloads of the same file to
different paths do not share metadata.

Format: `b"XET_RESUME_METADATA"` + a version byte (`1`) + the raw 32-byte xet hash, followed by
big-endian `u32` chunk lengths. The header is validated on open; a mismatch truncates the file and
starts over.

A metadata file is deleted once its download completes — including the case where verification failed and
the file was refetched. It is intentionally left behind when a download fails or is interrupted,
which is what makes the next attempt resumable. Deleting these files by hand is safe: it only
forces the next `resume = true` download of that file to start from zero.
