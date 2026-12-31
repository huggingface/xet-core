# Starting an upload is synchronous

**Date**: 2026-12-21
**Crates**: `hf-xet` (`xet_session::XetUploadCommit`), `xet-data` (`FileUploadSession`), `hf_xet_wasm`

## What changed

Starting a file, bytes or stream upload only sets up work and spawns a task; none of them waits on
anything. They were `async` (with `_blocking` twins that block on the runtime) for no reason. They are
now plain synchronous methods. One method serves async and sync callers, works in Owned and External
runtime mode, and can be called from inside any async runtime or executor. This follows the same
change to the download APIs in
[update_261216_sync_download_apis.md](update_261216_sync_download_apis.md).

## `hf-xet`: `XetUploadCommit`

New:

```rust
pub fn start_upload_file(&self, file_path: PathBuf, sha256: Sha256Policy) -> Result<XetFileUpload, XetError>;
pub fn start_upload_bytes(&self, bytes: Vec<u8>, sha256: Sha256Policy, tracking_name: Option<String>)
    -> Result<XetFileUpload, XetError>;
pub fn start_upload_stream(&self, tracking_name: Option<String>, sha256: Sha256Policy)
    -> Result<XetStreamUpload, XetError>;
```

`start_upload_file` is native only, like the methods it replaces. Deprecated with
`#[deprecated(since = "1.9.0")]`, signatures unchanged, now thin wrappers around the methods above:

| Deprecated | Replacement |
| --- | --- |
| `upload_from_path(..).await` | `start_upload_file(..)` |
| `upload_from_path_blocking(..)` | `start_upload_file(..)` |
| `upload_bytes(..).await` | `start_upload_bytes(..)` |
| `upload_bytes_blocking(..)` | `start_upload_bytes(..)` |
| `upload_stream(..).await` | `start_upload_stream(..)` |
| `upload_stream_blocking(..)` | `start_upload_stream(..)` |

```rust
// Before
let handle = commit.upload_from_path(path, Sha256Policy::Compute).await?;
let handle = commit.upload_bytes_blocking(bytes, Sha256Policy::Compute, None)?;
// After
let handle = commit.start_upload_file(path, Sha256Policy::Compute)?;
let handle = commit.start_upload_bytes(bytes, Sha256Policy::Compute, None)?;
```

Behavior change in the deprecated `_blocking` methods: they no longer return `WrongRuntimeMode` on
an External-mode session and no longer panic when called inside a tokio runtime on an Owned-mode
session. Errors are otherwise the same.

Builds that deny warnings (this workspace's `strict` feature) fail on the deprecated calls until
they are migrated. Every caller in this repository has been migrated.

## `hf_xet` (Python)

No API change. `XetUploadCommit.start_upload_file`, `start_upload_bytes` and `start_upload_stream`
call the new synchronous methods.

## `hf_xet_wasm`

`XetUploadCommit.uploadStream` returns `XetStreamUpload` instead of `Promise<XetStreamUpload>`.
Call it without `await`. Existing `await commit.uploadStream(...)` calls still get the stream, since
awaiting a non-promise value returns it unchanged. Code that chains `.then()` / `.catch()` on the
result must change: `.then` is not defined on the stream, and errors are thrown synchronously, so
catch them with `try` / `catch`. `uploadBytes` stays async.

## `xet-data`: changed in place, no deprecation period

`FileUploadSession::spawn_upload_from_path` (native only) and `spawn_upload_bytes` are no longer
`async`; drop the `.await`. Both spawn on the session's own runtime, so they can be called from any
thread, with or without a tokio context.
