# Resumable downloads: `XetFileDownloadGroup::start_download_file`; `download_file_to_path` deprecated

**Date**: 2026-11-23
**Crates**: `hf-xet` (`xet_session::XetFileDownloadGroup`), `xet-data` (`FileDownloadSession`,
`FileReconstructor`, `DataError`, `GroupProgress`, `file_reconstruction` exports),
`xet-client` (`FileRange`), `hf_xet` (Python)

## What changed

File downloads can resume from a partial local file. The `hf-xet` API gains new methods that take a
`FileDownloadOptions` value, which carries the `resume` flag, an optional resume metadata log
path and a `truncate` flag, and the old methods are deprecated without changing their signatures.

Resume is driven by a **resume metadata file**: a small file, written alongside a `resume = true`
download, that records the length of every chunk already written to disk. The metadata file is what makes a resumed
file verifiable — a file uploaded by a different chunker cannot be re-chunked locally to reproduce
its xet hash, so the recorded lengths are the only way to recover the chunk sequence the hash was
built from. See "On-disk artifacts" below.

### New: `XetFileDownloadGroup::start_download_file` / `start_download_file_blocking`

```rust
pub async fn start_download_file(&self, file_info: XetFileInfo, dest_path: PathBuf, options: FileDownloadOptions)
    -> Result<XetFileDownload, XetError>;
pub fn start_download_file_blocking(&self, file_info: XetFileInfo, dest_path: PathBuf, options: FileDownloadOptions)
    -> Result<XetFileDownload, XetError>;
```

The same as `download_file_to_path` / `download_file_to_path_blocking` plus `options`. Like them, they
return a `XetFileDownload` handle immediately; the download runs in the background and `finish`
waits for it. The name matches the Python method, `XetFileDownloadGroup.start_download_file`.

### New: `FileDownloadOptions`

Defined in `xet_data::processing` and re-exported as `xet::xet_session::FileDownloadOptions`
(non-wasm only). Fields are private; build it from the default with its builder methods:

```rust
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileDownloadOptions { /* private */ }

impl FileDownloadOptions {
    pub fn new() -> Self; // == FileDownloadOptions::default()
    pub fn resume(self, resume: bool) -> Self;
    pub fn resume_metadata_log_path(self, path: impl Into<PathBuf>) -> Self;
    pub fn truncate(self, truncate: bool) -> Self;
}
```

- `FileDownloadOptions::default()` is `resume = false`, `truncate = false`, with no explicit log path.
- `resume_metadata_log_path` chooses where this download's resume metadata file lives. When it
  is not set, a `resume = true` download uses the default location described under "On-disk
  artifacts". Parent directories of the path are created automatically. A relative path is made absolute
  against the working directory when the download is queued, so a later change of working directory
  does not move the log. If the absolute path cannot be resolved, the resume log is not written. To
  resume, pass the same path the interrupted attempt used. A log belongs to one download, so
  concurrent downloads must not share a path. The path is only read, written and deleted with `resume = true`; a `resume = false`
  download never touches it.
- `truncate(true)` restarts a `resume = true` download from scratch: `dest_path` is truncated to zero
  and the metadata file is reset, discarding whatever an earlier attempt recorded, and the file is
  downloaded in full. Unlike `resume = false`, the new attempt records every chunk it writes, so it
  can be resumed if it is interrupted. Because every byte is rewritten, the post-resume hash
  verification is skipped. `truncate` has no effect with `resume = false`, which always truncates
  `dest_path` and records nothing.

With `resume = false`, `dest_path` is truncated to zero and rewritten, exactly as before. No
metadata is recorded, so a `resume = false` download that is interrupted cannot be resumed later;
the next `resume = true` call for it starts from zero. Metadata left over from an earlier
`resume = true` attempt is neither read nor deleted.

With `resume = true`:

- Every chunk written is recorded in the metadata file as the download runs, so this download can
  itself be resumed if it is interrupted. **A download is resumable only if the interrupted attempt
  was also started with `resume = true`.**
- A missing or empty `dest_path` is downloaded in full, and its chunks are recorded.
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
  warning is logged and the file is downloaded again from scratch, as if `truncate(true)` had been
  set. That re-download resets the metadata and records its chunks, so it can be resumed if it is
  interrupted. The check reads and hashes
  every byte of the file, so a resume costs a full local read. It reads up to 1024 recorded chunks
  per read, so its memory use is bounded by `1024 × MAX_CHUNK_SIZE` (128 MiB) regardless of file
  size.
- A file that is already complete appends zero bytes and is still verified.

### Deprecated: `download_file_to_path` / `download_file_to_path_blocking`

Signatures and behavior are unchanged; both carry `#[deprecated(since = "1.9.0")]`. They are
equivalent to the new methods with `FileDownloadOptions::default()`.

Migration:

```rust
// Before
let handle = group.download_file_to_path(info, dest).await?;
let handle = group.download_file_to_path_blocking(info, dest)?;

// After: same behavior
let handle = group.start_download_file(info, dest, FileDownloadOptions::default()).await?;
let handle = group.start_download_file_blocking(info, dest, FileDownloadOptions::default())?;

// After: resume a partial file
let options = FileDownloadOptions::new().resume(true);
let handle = group.start_download_file(info, dest, options).await?;

// After: resume, keeping the resume metadata log at a caller-chosen path
let options = FileDownloadOptions::new()
    .resume(true)
    .resume_metadata_log_path("out/file.bin.resume");
let handle = group.start_download_file(info, dest, options).await?;

// After: discard the partial file and start over, still resumable if interrupted
let options = FileDownloadOptions::new().resume(true).truncate(true);
let handle = group.start_download_file(info, dest, options).await?;
```

Builds that deny warnings, such as this workspace's `strict` feature, fail on calls to the
deprecated methods until they are migrated. Every caller in this repository has been migrated.

### Python: `start_download_file` gained optional `resume`, `resume_metadata_log_path` and `truncate` arguments

```python
group.start_download_file(file_info, dest_path, resume=False, resume_metadata_log_path=None, truncate=False)
```

`resume` defaults to `False`, so existing calls are unaffected. `resume=True` behaves as described above.
`resume_metadata_log_path` (a `str` or `os.PathLike`) is the Python counterpart of
`FileDownloadOptions::resume_metadata_log_path`; `None` uses the default location.
`truncate` is the counterpart of `FileDownloadOptions::truncate`: with `resume=True` it restarts the
download from scratch while still recording, and it has no effect with `resume=False`.
Because metadata is only recorded for `resume=True`, callers such as `huggingface_hub` must pass
`resume=True` on the first attempt too, not only when retrying, for an interrupted download to be
resumable.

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

### Verification progress: `total_verification_bytes` / `total_verification_bytes_completed`

Hashing a resumed file reads the whole file and can take a long time, after the item already reports
`bytes_completed == total_bytes`. It is reported on its own counters:

```rust
pub struct ItemProgressReport {
    pub item_name: String,
    pub total_bytes: u64,
    pub bytes_completed: u64,
    pub total_verification_bytes: u64, // new
    pub total_verification_bytes_completed: u64,  // new
}

pub struct GroupProgressReport {
    // ... existing fields ...
    pub total_verification_bytes: u64, // new: sum over items
    pub total_verification_bytes_completed: u64,  // new
    pub shard: Option<ShardUploadProgressReport>,
}
```

The same pair of atomics is added to `ItemProgress` and `GroupProgress`.

- When a resumed download is verified, its item's `total_verification_bytes` is set to the file's
  length and `total_verification_bytes_completed` advances as chunks are hashed. An item is verifying while
  `total_verification_bytes_completed < total_verification_bytes`.
- `bytes_completed` / `total_bytes`, the transfer counters and `total_bytes_completion_rate` do not
  move during verification.
- `GroupProgress::remove_item` now also removes the item's verification bytes from the group
  (transfer bytes are still kept). When verification fails or stops early (a hash mismatch, a
  `ResumeMetadataError`, or metadata covering only part of the file), the file is downloaded again
  and the abandoned attempt, verification included, leaves the group totals; the replacement item
  starts at zero.
- Both counters are zero for uploads and for downloads that did not resume.
- `GroupProgress::assert_complete` (debug builds) also checks the group verification counters are
  equal.

Python: the new fields are readable on the `ItemProgressReport` and `GroupProgressReport` objects
passed to progress callbacks. Rust code building either report with a struct literal must add the
new fields, set to zero.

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

`download_file` and `download_file_background` take a third argument, `options: FileDownloadOptions`.
Pass `FileDownloadOptions::default()` for the previous behavior; the return value is unchanged.

```rust
// Before
let (id, n_bytes) = session.download_file(&file_info, &path).await?;
// After
let (id, n_bytes) = session.download_file(&file_info, &path, FileDownloadOptions::default()).await?;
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
written. Resume will start from the maximum length logged in metadata that fits in the file's
current length.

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

Resume metadata is created only by `resume = true` downloads. Unless
`FileDownloadOptions::resume_metadata_log_path` names another file, it lives in a `resume_metadata` directory inside the parent of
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
native-endian `u32` chunk lengths. The header is validated on open; a mismatch truncates the file and
starts over.

A metadata file is deleted once its `resume = true` download completes — including the case where verification failed and
the file was refetched. It is intentionally left behind when a download fails or is interrupted,
which is what makes the next attempt resumable. Deleting these files by hand is safe: it only
forces the next `resume = true` download of that file to start from zero.
