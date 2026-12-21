# Opening a download stream and queuing a file download are synchronous

**Date**: 2026-12-16
**Crates**: `hf-xet` (`xet_session::XetDownloadStreamGroup`, `xet_session::XetFileDownloadGroup`),
`xet-data` (`FileDownloadSession`), `xet-runtime` (`XetRuntime`), `hf_xet_wasm`

## What changed

Opening a stream and queuing a file download only set up work and spawn a task; neither waits on
anything. They were `async` (with `_blocking` twins that block on the runtime) for no reason. They are
now plain synchronous methods that never block. One method serves async and sync callers, works
in Owned and External runtime mode, and can be called from inside any async runtime or executor.

## `hf-xet`: `XetDownloadStreamGroup`

New:

```rust
pub fn open_stream(&self, file_info: XetFileInfo, range: Option<Range<u64>>)
    -> Result<XetDownloadStream, XetError>;
pub fn open_unordered_stream(&self, file_info: XetFileInfo, range: Option<Range<u64>>)
    -> Result<XetUnorderedDownloadStream, XetError>;
```

Deprecated with `#[deprecated(since = "1.9.0")]`, signatures unchanged, now thin wrappers around the
methods above:

| Deprecated | Replacement |
| --- | --- |
| `download_stream(..).await` | `open_stream(..)` |
| `download_stream_blocking(..)` | `open_stream(..)` |
| `download_unordered_stream(..).await` | `open_unordered_stream(..)` |
| `download_unordered_stream_blocking(..)` | `open_unordered_stream(..)` |

```rust
// Before
let stream = group.download_stream(info, None).await?;
let stream = group.download_stream_blocking(info, None)?;
// After
let stream = group.open_stream(info, None)?;
```

Behavior change in the deprecated `_blocking` methods: they no longer return `WrongRuntimeMode` on
an External-mode session and no longer panic when called inside a tokio runtime on an Owned-mode
session. Errors are otherwise the same: `UserCancelled` after `abort`, and the range errors from
`FileDownloadSession`.

Builds that deny warnings (this workspace's `strict` feature) fail on the deprecated calls until
they are migrated. Every caller in this repository has been migrated.

## `hf-xet`: `XetFileDownloadGroup::start_download_file`

`start_download_file` has not been released, so it changed in place without deprecation. Compared
with [update_261123_start_download_file_with_resume.md](update_261123_start_download_file_with_resume.md):

```rust
// Before (unreleased)
pub async fn start_download_file(&self, file_info: XetFileInfo, dest_path: PathBuf, options: FileDownloadOptions)
    -> Result<XetFileDownload, XetError>;
pub fn start_download_file_blocking(&self, file_info: XetFileInfo, dest_path: PathBuf, options: FileDownloadOptions)
    -> Result<XetFileDownload, XetError>;
// After
pub fn start_download_file(&self, file_info: XetFileInfo, dest_path: PathBuf, options: FileDownloadOptions)
    -> Result<XetFileDownload, XetError>;
```

`start_download_file_blocking` is removed. Drop the `.await` from `start_download_file` calls and
rename `start_download_file_blocking` calls to `start_download_file`. The deprecated
`download_file_to_path` / `download_file_to_path_blocking` now delegate to
`start_download_file(.., FileDownloadOptions::default())`, with the same relaxed runtime-mode
behavior as the stream methods above.

## `hf_xet` (Python)

No API change. `XetDownloadStreamGroup.download_stream`, `download_unordered_stream` and
`XetFileDownloadGroup.start_download_file` call the new synchronous methods.

## `hf_xet_wasm`

`XetDownloadStreamGroup.downloadStream` returns `XetDownloadStream` instead of
`Promise<XetDownloadStream>`. Call it without `await`. Existing `await group.downloadStream(...)`
calls still get the stream, since awaiting a non-promise value returns it unchanged. Code that
chains `.then()` / `.catch()` on the result must change: `.then` is not defined on the stream, and
errors are thrown synchronously, so catch them with `try` / `catch`.

## `xet-data`: changed in place, no deprecation period

`FileDownloadSession::download_stream`, `download_unordered_stream`, `download_stream_range` and
`download_file_background` are no longer `async`; drop the `.await`. All four spawn on the session's
own runtime, so they can be called from any thread, with or without a tokio context.

## `xet-runtime`

- `XetRuntime::check_usable` is now public (native only). It returns an error after a SIGINT
  shutdown or in a forked child, the same checks `bridge_async` / `bridge_sync` run. Call it before
  spawning from synchronous code: a task spawned in a forked child never runs.
- `XetRuntime::spawn` now exists on wasm too, delegating to `tokio_with_wasm::task::spawn`.
