# Seed downloads: `XetFileDownloadGroup::start_download_file_with_seed`

**Date**: 2026-12-16
**Crates**: `hf-xet` (`xet_session::XetFileDownloadGroup`), `xet-data` (`FileDownloadSession`,
`FileReconstructionError`), `hf_xet` (Python)

## What changed

A file download can read the chunks it shares with a local file, the **seed**, from disk instead of
downloading them. The seed is typically an older revision of the same file. All changes are
additive: existing calls compile and behave as before.

### New: `XetFileDownloadGroup::start_download_file_with_seed` / `start_download_file_with_seed_blocking`

```rust
pub async fn start_download_file_with_seed(&self, file_info: XetFileInfo, dest_path: PathBuf, seed_path: PathBuf)
    -> Result<XetFileDownload, XetError>;
pub fn start_download_file_with_seed_blocking(&self, file_info: XetFileInfo, dest_path: PathBuf, seed_path: PathBuf)
    -> Result<XetFileDownload, XetError>;
```

Like `start_download_file` with `resume = false`, with these differences:

- The seed is chunked locally and its xet hash is computed. If CAS knows that hash, the seed's
  reconstruction is fetched and indexed by `(xorb hash, chunk index)`.
- Each term of the new file is split at chunk granularity: chunks found in the seed are read from
  disk and verified against their chunk hash, the others are downloaded as byte ranges (up to 16
  in parallel). A seed chunk that fails verification is downloaded afterwards.
- A seed that cannot be used is ignored and the whole file is downloaded: unknown to CAS, missing,
  unreadable, not a regular file (named pipes are opened non-blocking and rejected), or under a
  path component that is a file.
- The seed is never written to. A `dest_path` that is, or cannot be told apart from, the seed
  (same path, symlink, hard link) fails with `XetError` before any write.
- `dest_path` is written in place, through one handle, and its length is set to the file size.
  Callers that need an atomic replacement download to a temporary path and rename it.
- Progress reports one item per file. Only downloaded bytes count as transfer bytes.

Not available on wasm.

### Python: `start_download_file` gained an optional `seed_path` argument

```python
group.start_download_file(file_info, dest_path, resume=False, seed_path=None)
```

Defaults to `None`, so existing calls are unaffected. `seed_path` with `resume=True` raises
`ValueError`. Callers can detect support with `"seed_path" in XetFileDownloadGroup.start_download_file.__text_signature__`.

## `xet-data`: changed in place

### `FileDownloadSession`

```rust
pub async fn download_file_with_seed(self: &Arc<Self>, file_info: &XetFileInfo, write_path: &Path, seed_path: &Path)
    -> Result<(UniqueId, u64, u64)>; // id, bytes written, bytes read from the seed
pub async fn download_file_with_seed_background(self: &Arc<Self>, file_info: XetFileInfo, write_path: PathBuf, seed_path: PathBuf)
    -> Result<(UniqueId, JoinHandle<Result<u64>>)>;
```

### `FileReconstructionError` gained a variant

```rust
FileReconstructionError::SeedIsDestination
```

The enum is `#[non_exhaustive]`, so downstream matches already have a wildcard arm.

### Progress internals

`ItemProgressUpdater` has a crate-private `new_part()`: an updater for one part of an item whose
completions and transfer bytes roll up into the item. It is how parallel ranges of one file report
into a single item.

## Dependencies

`same-file` (workspace dependency, non-wasm) and `libc` (Unix) are added to `xet-data`.
