//! Shared clean lifetime: one upload session, staging directory, and dedup source for many files.
//!
//! Git receives pointers before the session is finalized at process shutdown. Git aborts a command
//! on any required-filter error, so request failures never publish earlier pointers. Shutdown is
//! different: Git has already written the index and ignores the filter's exit status. A failed
//! finalization therefore tells the user which files to stage again. The Hub rejects pushes
//! containing pointers whose data is missing.
use std::fs::File;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use git_extension_common::{GitRepo, GitUrl, Interaction};
use tempfile::TempDir;
use tokio::sync::OnceCell;
use xet_client::cas_client::Client;
use xet_client::hub_client::{CredentialHelper, Operation};
use xet_data::processing::configurations::{SessionContext, TranslatorConfig};
use xet_data::processing::{FileUploadSession, UploadShardCachePolicy};
use xet_runtime::core::XetContext;

use crate::auth::resolve_credential;
use crate::constants::GIT_XET_PROGRAM;
use crate::hook::ensure_installed;
use crate::progress::Progress;
use crate::staging::{StagedDedupSource, StagingClient, lock_shared, staging_dir};
use crate::utils::path_from_bytes;
use crate::{GitXetError, Result, cas_token};

pub(crate) struct CleanSession {
    pub(crate) ctx: XetContext,
    state: OnceCell<Arc<CleanSessionState>>,
}

pub(crate) struct CleanSessionState {
    pub(crate) session: Arc<FileUploadSession>,
    pub(crate) dedup: Arc<StagedDedupSource>,
    /// Files and bytes cleaned so far; Git sends files one at a time, so there is no known total.
    pub(crate) progress: Progress,
    // Paths of the returned pointers that depend on this session's finalization.
    files: Mutex<Vec<PathBuf>>,
    // Keep temporary metadata alive until all file cleaners and finalization finish.
    _scratch: TempDir,
    // Where finalization writes staged data; named when it fails.
    staging: PathBuf,
    worktree: PathBuf,
    // Push must not remove staged shards this session's dedup may still read; `None` if the filesystem
    // has no file locks.
    _staging_lock: Option<File>,
}

impl CleanSessionState {
    pub(crate) fn record_file(&self, pathname: &[u8]) -> Result<()> {
        let path = path_from_bytes(pathname);
        self.files
            .lock()
            .map_err(|_| GitXetError::Internal("Clean session path lock poisoned".into()))?
            .push(path);
        Ok(())
    }
}

impl CleanSession {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            ctx: XetContext::default()?,
            state: OnceCell::new(),
        })
    }

    /// The session state, created on first use for the repository of the current directory.
    pub(crate) async fn state(&self) -> Result<Arc<CleanSessionState>> {
        self.state.get_or_try_init(|| self.create_state()).await.cloned()
    }

    async fn remote(
        ctx: &XetContext,
        url: &GitUrl,
        branch: Option<String>,
        credential: Arc<dyn CredentialHelper>,
        id: &str,
    ) -> Result<(Arc<dyn Client>, TranslatorConfig)> {
        let cas = cas_token::connect(ctx, url, branch, Operation::Download, credential, id).await?;
        let config = TranslatorConfig::new(
            ctx,
            SessionContext {
                endpoint: cas.endpoint,
                auth: cas.auth,
                custom_headers: None,
                repo_paths: vec![],
                session_id: Some(id.to_owned()),
                cache_root: None,
            },
        )?;
        Ok((cas.client, config))
    }

    async fn create_state(&self) -> Result<Arc<CleanSessionState>> {
        // The repository handle isn't Sync, so it is dropped before the first await.
        let (worktree, staging, scratch, remote, staging_lock) = {
            let repo = GitRepo::open_from_cur_dir()?;
            let worktree = repo
                .worktree_dir()?
                .ok_or_else(|| GitXetError::NotSupported("Cleaning requires a worktree".into()))?;
            // Staged data reaches the Hub only through the pre-push hook. A failure here must not block
            // `git add`: without the hook, the server rejects pushes of unbacked pointers.
            match ensure_installed(&worktree) {
                Ok(outcome) => {
                    if let Some(notice) = outcome.foreign_hook_notice() {
                        eprintln!("{GIT_XET_PROGRAM}: {notice}");
                    }
                },
                Err(error) => {
                    eprintln!(
                        "{GIT_XET_PROGRAM}: could not install the pre-push hook; staged files will not upload: {error}"
                    )
                },
            }
            let staging = staging_dir(&repo)?;
            let staging_lock = lock_shared(&staging)?;
            if staging_lock.is_none() {
                eprintln!(
                    "{GIT_XET_PROGRAM}: {} does not support file locks; continuing without one, so pushes will \
                     leave uploaded data staged. To free space, delete that directory once every commit is \
                     pushed, no worktree has staged changes, and no `git add` is running.",
                    staging.display()
                );
            }
            let scratch = tempfile::Builder::new().prefix("session-").tempdir_in(&staging)?;
            // Resolved outside the time budget below, which cannot interrupt blocking calls. Lookups
            // never prompt and bound themselves: 2 s for a credential helper, a connect timeout for SSH.
            let remote = repo.remote_url().ok().and_then(|url| {
                let credential = resolve_credential(&repo, &url, Operation::Download, Interaction::Never).ok()?;
                Some((url, repo.branch_name().ok()?, credential.helper()))
            });
            (worktree, staging, scratch, remote, staging_lock)
        };
        let id = scratch.path().file_name().unwrap().to_string_lossy().into_owned();
        let remote = match remote {
            Some((url, branch, credential)) => {
                tokio::time::timeout(Duration::from_secs(2), Self::remote(&self.ctx, &url, branch, credential, &id))
                    .await
                    .ok()
                    .and_then(|r| r.ok())
            },
            None => None,
        };
        let (remote, mut config) = match remote {
            Some((client, config)) => (Some(client), config),
            // Without a resolved CAS endpoint, no global cache namespace can safely be selected.
            None => (None, TranslatorConfig::memory_config(&self.ctx, scratch.path())?),
        };
        config.shard_session_directory = scratch.path().join("session");
        let client = StagingClient::new(self.ctx.clone(), &staging, remote)?;
        let dedup = StagedDedupSource::new(&self.ctx, &staging.join("shards")).await?;
        let session = FileUploadSession::new_with_client(
            Arc::new(config),
            client,
            Some(dedup.clone()),
            UploadShardCachePolicy::Skip,
        )
        .await?;
        Ok(Arc::new(CleanSessionState {
            session,
            dedup,
            progress: Progress::start("Staging Xet files", None, None),
            files: Mutex::new(Vec::new()),
            _scratch: scratch,
            staging,
            worktree,
            _staging_lock: staging_lock,
        }))
    }

    /// Finalizes staged work. On failure, the error names the affected paths and how to stage them
    /// again, because Git will not report it: the index already references the returned pointers.
    pub(crate) async fn finish(self) -> Result<()> {
        let Some(state) = self.state.into_inner() else {
            return Ok(());
        };
        let Err(error) = state.session.clone().finalize().await else {
            state.progress.finish();
            return Ok(());
        };
        let files = state
            .files
            .lock()
            .map_err(|_| GitXetError::Internal("Clean session path lock poisoned".into()))?;
        Err(finalize_failure(&error, &state.staging, &state.worktree, &files))
    }

    /// Cleans `data` as one request for `file`, blocking until done.
    #[cfg(test)]
    pub(crate) fn clean(&self, data: &[u8]) -> Result<Vec<u8>> {
        use crate::filter_protocol::{Content, flush_packet, write_data};

        self.ctx.runtime.handle().block_on(async {
            let mut wire = Vec::new();
            write_data(&mut wire, data).await?;
            flush_packet(&mut wire).await?;
            crate::cleaner::SelectingFileCleaner::new(self, b"file")
                .clean(&mut Content::new(&mut wire.as_slice()))
                .await
        })
    }

    #[cfg(test)]
    fn state_blocking(&self) -> Result<Arc<CleanSessionState>> {
        self.ctx.runtime.handle().block_on(self.state())
    }

    /// Finalizes, blocking until done.
    #[cfg(test)]
    pub(crate) fn finish_blocking(self) -> Result<()> {
        let runtime = self.ctx.runtime.clone();
        runtime.bridge_sync(self.finish())?
    }
}

/// Describes a failed finalization: its cause, the files staged as pointers without data, and how to
/// stage them again. Finalization writes only to the staging directory.
fn finalize_failure(
    error: &dyn std::fmt::Display,
    staging: &std::path::Path,
    worktree: &std::path::Path,
    files: &[PathBuf],
) -> GitXetError {
    let files: String = files.iter().map(|path| format!("  {}\n", path.display())).collect();
    GitXetError::Staging(format!(
        "could not write the data of newly staged files to {}: {error}\nThese files in {} are staged as \
         pointers without their data:\n{files}Fix the error above, then run `git add --renormalize -- <paths>` \
         in {} to stage these files again. The Hub rejects pushes containing pointers whose data is missing.",
        staging.display(),
        worktree.display(),
        worktree.display(),
    ))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;

    use git_extension_common::test_utils::TestRepo;
    use serial_test::serial;
    use xet_core_structures::merklehash::MerkleHash;
    use xet_core_structures::metadata_shard::streaming_shard::MDBMinimalShard;
    use xet_runtime::utils::CwdGuard;

    use super::*;
    use crate::{GitXetError, HexHash, PointerError, XetPointer};

    // The staging directory a session uses: its scratch directory is created there.
    fn staging_root(session: &CleanSession) -> anyhow::Result<std::path::PathBuf> {
        Ok(session.state_blocking()?.staging.clone())
    }

    // The file hash a clean output's pointer names.
    fn pointer_hash(pointer: &[u8]) -> anyhow::Result<MerkleHash> {
        Ok(MerkleHash::from_hex(XetPointer::parse(pointer)?.unwrap().hash.as_str())?)
    }
    use crate::selection::{BINARY_LIMIT, TEXT_LIMIT};

    // The Hub judges the first 512 bytes, so a binary byte past the pointer-sized prefix counts.
    #[test]
    #[serial(env_var_write_read)]
    fn binary_detection_uses_the_full_sample() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let session = CleanSession::new()?;
        let mut data = vec![b'a'; BINARY_LIMIT + 1];
        data[300] = 0;
        let out = session.clean(&data)?;
        assert!(XetPointer::parse(&out)?.is_some());
        data[300] = b'a';
        assert_eq!(session.clean(&data)?, data);
        session.finish_blocking()?;
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn concurrent_file_cleaners_share_aggregation() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let session = CleanSession::new()?;
        let pointers = std::thread::scope(|scope| {
            let first = scope.spawn(|| session.clean(&vec![0; BINARY_LIMIT + 1]));
            let second = scope.spawn(|| session.clean(&vec![1; BINARY_LIMIT + 1]));
            Ok::<_, GitXetError>([first.join().unwrap()?, second.join().unwrap()?])
        })?;
        assert_ne!(pointers[0], pointers[1]);
        let root = staging_root(&session)?;
        session.finish_blocking()?;
        assert_eq!(fs::read_dir(root.join("xorbs"))?.count(), 1);
        let files = fs::read_dir(root.join("shards"))?
            .map(|entry| {
                let shard = MDBMinimalShard::from_reader(&mut Cursor::new(fs::read(entry?.path())?), true, true)?;
                Ok::<_, anyhow::Error>(shard.num_files())
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        assert_eq!(files.iter().sum::<usize>(), 2);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn completed_sessions_are_shared_for_dedup() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let mut a = vec![b'a'; BINARY_LIMIT + 1];
        a[0] = 0;
        let mut b = vec![b'b'; BINARY_LIMIT + 1];
        b[0] = 0;
        let first = CleanSession::new()?;
        let a_pointer = first.clean(&a)?;
        let a_hash = pointer_hash(&a_pointer)?;
        let second = CleanSession::new()?;
        second.clean(&b)?;
        assert_ne!(first.state_blocking()?._scratch.path(), second.state_blocking()?._scratch.path());
        assert_eq!(staging_root(&first)?, staging_root(&second)?);
        let root = staging_root(&first)?;
        first.finish_blocking()?;
        let first_xorb = fs::read_dir(root.join("xorbs"))?.next().unwrap()?.file_name();
        assert_eq!(second.clean(&a)?, a_pointer);
        second.finish_blocking()?;
        assert_eq!(fs::read_dir(root.join("xorbs"))?.count(), 2);
        // Both the original and later file records must reference A's existing xorb.
        let mut matches = 0;
        for entry in fs::read_dir(root.join("shards"))? {
            let shard = MDBMinimalShard::from_reader(&mut Cursor::new(fs::read(entry?.path())?), true, true)?;
            for i in 0..shard.num_files() {
                let file = shard.file(i).unwrap();
                if file.file_hash() == a_hash {
                    matches += 1;
                    assert_eq!(file.num_entries(), 1);
                    assert_eq!(std::ffi::OsString::from(format!("{}.xorb", file.entry(0).xorb_hash.hex())), first_xorb);
                }
            }
        }
        assert_eq!(matches, 2);
        let third = CleanSession::new()?;
        // Initialize the new session, then forbid any xorb writes: a repeated file needs none.
        third.state_blocking()?;
        fs::rename(root.join("xorbs"), root.join("saved-xorbs"))?;
        fs::write(root.join("xorbs"), b"not a directory")?;
        assert_eq!(third.clean(&a)?, a_pointer);
        third.finish_blocking()?;
        fs::remove_file(root.join("xorbs"))?;
        fs::rename(root.join("saved-xorbs"), root.join("xorbs"))?;
        // Only `shards`, `xorbs`, and the lock file remain; session directories are removed.
        assert_eq!(fs::read_dir(root)?.count(), 3);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn finalize_failure_leaves_no_staged_record() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let cleaner = CleanSession::new()?;
        let data = vec![b'a'; TEXT_LIMIT + 1];
        let result = cleaner.clean(&data)?;
        assert_eq!(XetPointer::parse(&result)?.unwrap().size, data.len() as u64);
        let root = staging_root(&cleaner)?;
        // The remaining partial xorb is written at finalization. Make that destination unwritable.
        fs::rename(root.join("xorbs"), root.join("saved-xorbs"))?;
        fs::write(root.join("xorbs"), b"not a directory")?;
        // The pointer above is unbacked: the error names its cause and file, and no shard records it.
        let Err(GitXetError::Staging(message)) = cleaner.finish_blocking() else {
            panic!("expected a staging error");
        };
        assert!(message.contains(&format!("to {}: ", root.display())), "{message}");
        assert!(message.contains("\n  file\n") && message.contains("--renormalize"), "{message}");
        assert_eq!(fs::read_dir(root.join("shards"))?.count(), 0);
        Ok(())
    }

    // Git's checkout conversion can give a pointer CRLF endings; clean stores it with LF endings.
    #[test]
    #[serial(env_var_write_read)]
    fn crlf_pointers_are_stored_with_lf_endings() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let cleaner = CleanSession::new()?;
        let pointer = XetPointer::new(HexHash::from_hex(&MerkleHash::default().hex()).unwrap(), 42)
            .to_string()
            .replace("size 42\n", "size 42\nextension hello\n");
        let crlf = pointer.replace('\n', "\r\n");
        assert_eq!(cleaner.clean(crlf.as_bytes())?, pointer.as_bytes());
        // CRLF is undone, but the pointer must still be valid.
        let broken = crlf.replace("size 42", "size x");
        assert!(matches!(
            cleaner.clean(broken.as_bytes()),
            Err(GitXetError::InvalidPointer {
                source: PointerError::InvalidSize,
                ..
            })
        ));
        assert!(cleaner.state.get().is_none());
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn selection_and_persistent_shared_xorbs() -> anyhow::Result<()> {
        let repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(repo.path())?;
        let cleaner = CleanSession::new()?;
        for data in [Vec::new(), vec![b'a'; TEXT_LIMIT], vec![0; BINARY_LIMIT]] {
            assert_eq!(cleaner.clean(&data)?, data);
        }
        assert!(cleaner.state.get().is_none());
        let pointer = XetPointer::new(HexHash::from_hex(&MerkleHash::default().hex()).unwrap(), 42)
            .to_string()
            .replace("size 42\n", "size 42\nextension hello\n");
        assert_eq!(cleaner.clean(pointer.as_bytes())?, pointer.as_bytes());
        assert!(cleaner.clean(b"version https://hf.co/spec/xet/v1\n").is_err());
        let mut hashes = Vec::new();
        for byte in [b'a', b'b'] {
            let mut data = vec![byte; BINARY_LIMIT + 1];
            data[0] = 0;
            let out = cleaner.clean(&data)?;
            hashes.push(pointer_hash(&out)?);
        }
        let root = staging_root(&cleaner)?;
        assert_eq!(fs::read_dir(root.join("shards"))?.count(), 0);
        cleaner.finish_blocking()?;
        assert_eq!(fs::read_dir(root.join("xorbs"))?.count(), 1);
        let mut found = Vec::new();
        for entry in fs::read_dir(root.join("shards"))? {
            let shard = MDBMinimalShard::from_reader(&mut Cursor::new(fs::read(entry?.path())?), true, true)?;
            for i in 0..shard.num_files() {
                found.push(shard.file(i).unwrap().file_hash());
            }
        }
        hashes.sort();
        found.sort();
        assert_eq!(found, hashes);
        let second = CleanSession::new()?;
        let mut data = vec![0; BINARY_LIMIT + 1];
        data[1] = 17;
        second.clean(&data)?;
        second.finish_blocking()?;
        // Only `shards`, `xorbs`, and the lock file remain; session directories are removed.
        assert_eq!(fs::read_dir(&root)?.count(), 3);
        assert_eq!(fs::read_dir(root.join("xorbs"))?.count(), 2);
        Ok(())
    }
}
