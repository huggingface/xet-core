//! Reconstructs the files of indexed Xet pointers into the worktree from local Xet data, without
//! network access.
//!
//! Candidates are stage-zero index entries for regular files whose blob is a pointer. Unmerged,
//! submodule, symlink, and sparse-excluded (skip-worktree) entries are skipped. A worktree file is
//! replaced only while it still holds its pointer, with LF or CRLF line endings, unless forced. Any
//! other content, such as a file an earlier checkout replaced or one edited since, is silently left
//! untouched, as Git LFS does. Every file to replace must be available locally before any is replaced.
//!
//! Checkout changes worktree content outside Git, so it records each replaced file's stat data in
//! the index. Otherwise Git would see the files as modified and rerun the clean filter over each.
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use xet_runtime::utils::UniqueId;

use crate::constants::GIT_XET_PROGRAM;
use crate::file_cache::FileCache;
use crate::progress::{Progress, Total};
use crate::utils::crlf_to_lf;
use crate::{GitXetError, MAX_POINTER_SIZE, Result, XetPointer};

/// `GIT_INDEX_ENTRY_SKIP_WORKTREE`, in an index entry's extended flags.
const SKIP_WORKTREE: u16 = 1 << 14;
/// `GIT_INDEX_ENTRY_STAGEMASK`, in an index entry's flags.
const STAGE_MASK: u16 = 0x3000;
/// Paths listed in a message before the rest are counted.
const LISTED_PATHS: usize = 10;

/// Counts reported after a checkout.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CheckoutSummary {
    pub(crate) files: usize,
    pub(crate) bytes: u64,
    /// Replaced files that were copied because the filesystem cannot clone them.
    pub(crate) copied: usize,
}

struct Target {
    /// Repository-relative path, as Git stores it.
    path: Vec<u8>,
    blob: git2::Oid,
    /// The pointer blob's exact content.
    blob_data: Vec<u8>,
    pointer: XetPointer,
}

impl Target {
    fn display(&self) -> String {
        String::from_utf8_lossy(&self.path).into_owned()
    }
}

/// Replaces the worktree files of indexed pointers under `pathspecs` (repository-relative paths;
/// empty selects everything) with their reconstructed content.
pub(crate) fn checkout(wd: &Path, cache: &FileCache, pathspecs: &[Vec<u8>], force: bool) -> Result<CheckoutSummary> {
    CheckoutPlan::new(wd, pathspecs, force)?.apply(cache)
}

/// The worktree files a checkout replaces, chosen once so that pull fetches exactly the data the
/// checkout then needs. Applying the plan rechecks each file, so changes made meanwhile are kept.
pub(crate) struct CheckoutPlan {
    repo: git2::Repository,
    selected: Vec<(Target, PathBuf)>,
    force: bool,
}

impl CheckoutPlan {
    /// Selects the indexed pointers under `pathspecs` (repository-relative paths; empty selects
    /// everything) whose worktree files still hold their pointer, or all of them when forced.
    pub(crate) fn new(wd: &Path, pathspecs: &[Vec<u8>], force: bool) -> Result<Self> {
        let repo = git2::Repository::discover(wd)?;
        let workdir = repo
            .workdir()
            .ok_or_else(|| GitXetError::NotSupported("checkout requires a worktree".into()))?
            .canonicalize()?;
        let mut selected = Vec::new();
        for target in indexed_pointers(&repo, pathspecs)? {
            let path = path_from_git(&target.path)?;
            if !is_regular_file_in(&workdir, &path)? {
                continue;
            }
            let dest = workdir.join(path);
            if force || holds(&dest, &target.blob_data)? {
                selected.push((target, dest));
            }
        }
        Ok(Self { repo, selected, force })
    }

    /// The distinct pointers of the selected files that are not available locally.
    pub(crate) fn missing(&self, cache: &FileCache) -> Vec<XetPointer> {
        let mut missing = BTreeMap::new();
        for (target, _) in &self.selected {
            if !cache.contains(&target.pointer) {
                missing
                    .entry(target.pointer.hash.as_str().to_owned())
                    .or_insert_with(|| target.pointer.clone());
            }
        }
        missing.into_values().collect()
    }

    /// Replaces the selected files. Fails before replacing any if some file is not available locally.
    pub(crate) fn apply(self, cache: &FileCache) -> Result<CheckoutSummary> {
        let missing: Vec<_> = self
            .selected
            .iter()
            .filter(|(target, _)| !cache.contains(&target.pointer))
            .map(|(target, _)| target.display())
            .collect();
        if !missing.is_empty() {
            return Err(GitXetError::NotCached(format!(
                "{} files; run `git xet fetch` first:\n{}",
                missing.len(),
                list_paths(&missing)
            )));
        }

        let mut summary = CheckoutSummary::default();
        let mut written = Vec::new();
        let total = Total {
            files: Some(self.selected.len() as u64),
            bytes: self.selected.iter().map(|(target, _)| target.pointer.size).sum(),
        };
        let progress = Progress::start("Checking out Xet files", Some(total), None);
        for (target, dest) in self.selected {
            let expected = (!self.force).then_some(target.blob_data.as_slice());
            // A file that changed since it was selected is left untouched.
            let materialized = materialize(&cache.path(&target.pointer.hash), &dest, expected)?;
            progress.add_file();
            progress.add_bytes(target.pointer.size);
            if let Some(cloned) = materialized {
                summary.files += 1;
                summary.bytes += target.pointer.size;
                summary.copied += usize::from(!cloned);
                written.push((target, dest));
            }
        }
        progress.finish();
        refresh_index(&self.repo, &written)?;
        Ok(summary)
    }
}

/// Formats paths one per line, listing at most [`LISTED_PATHS`].
fn list_paths(paths: &[String]) -> String {
    let mut lines: Vec<_> = paths.iter().take(LISTED_PATHS).map(|path| format!("  {path}")).collect();
    if paths.len() > LISTED_PATHS {
        lines.push(format!("  ... and {} more", paths.len() - LISTED_PATHS));
    }
    lines.join("\n")
}

fn indexed_pointers(repo: &git2::Repository, pathspecs: &[Vec<u8>]) -> Result<Vec<Target>> {
    let index = repo.index()?;
    let odb = repo.odb()?;
    let mut targets = Vec::new();
    let mut invalid = Vec::new();
    let mut matched = vec![false; pathspecs.len()];
    for entry in index.iter() {
        for (spec, matched) in pathspecs.iter().zip(&mut matched) {
            *matched |= matches(&entry.path, spec);
        }
        if entry.flags & STAGE_MASK != 0
            || entry.mode & 0o170000 != 0o100000
            || entry.flags_extended & SKIP_WORKTREE != 0
            || !is_selected(&entry.path, pathspecs)
        {
            continue;
        }
        let (size, _) = odb.read_header(entry.id)?;
        if size > MAX_POINTER_SIZE {
            continue;
        }
        let blob_data = odb.read(entry.id)?.data().to_vec();
        match XetPointer::parse(&blob_data) {
            Ok(Some(pointer)) => targets.push(Target {
                path: entry.path,
                blob: entry.id,
                blob_data,
                pointer,
            }),
            Ok(None) => {},
            Err(error) => invalid.push(format!("{}: {error}", String::from_utf8_lossy(&entry.path))),
        }
    }
    // Like Git, a pathspec must name some index entry, matched by exact bytes even when the
    // filesystem ignores case: a typo or wrong case fails instead of silently selecting nothing.
    if let Some(i) = matched.iter().position(|matched| !matched) {
        return Err(GitXetError::UnmatchedPathspec(String::from_utf8_lossy(&pathspecs[i]).into_owned()));
    }
    if !invalid.is_empty() {
        return Err(GitXetError::NotSupported(format!(
            "the index contains pointers {GIT_XET_PROGRAM} cannot check out:\n{}",
            list_paths(&invalid)
        )));
    }
    Ok(targets)
}

fn is_selected(path: &[u8], pathspecs: &[Vec<u8>]) -> bool {
    pathspecs.is_empty() || pathspecs.iter().any(|spec| matches(path, spec))
}

/// Whether `spec` names `path` or a directory containing it; the empty spec is the worktree root.
fn matches(path: &[u8], spec: &[u8]) -> bool {
    spec.is_empty() || path == spec || (path.starts_with(spec) && path[spec.len()] == b'/')
}

fn path_from_git(path: &[u8]) -> Result<PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Ok(PathBuf::from(std::ffi::OsStr::from_bytes(path)))
    }
    #[cfg(not(unix))]
    {
        let path = std::str::from_utf8(path).map_err(|_| GitXetError::Internal("Non-UTF-8 index path".into()))?;
        Ok(PathBuf::from(path))
    }
}

/// Whether `path` (relative to `workdir`) is a regular file under real directories. Like Git, never
/// follows a symlinked directory: Git reports files behind one as deleted.
fn is_regular_file_in(workdir: &Path, path: &Path) -> Result<bool> {
    let mut current = workdir.to_path_buf();
    let mut components = path.components().peekable();
    while let Some(component) = components.next() {
        current.push(component);
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        let expected = if components.peek().is_some() {
            metadata.is_dir()
        } else {
            metadata.is_file()
        };
        if !expected {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether `path` holds the pointer `data`, exactly or with CRLF line endings: Git's EOL conversion
/// can check a pointer out with CRLF, as the clean filter also accepts. Reads the file only when its
/// size allows either form.
fn holds(path: &Path, data: &[u8]) -> Result<bool> {
    match fs::metadata(path) {
        Ok(metadata) if (data.len() as u64..=2 * data.len() as u64).contains(&metadata.len()) => {
            let content = fs::read(path)?;
            Ok(content == data || crlf_to_lf(&content) == data)
        },
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

// Removes a partially written file unless it was renamed into place.
struct Partial(PathBuf);

impl Drop for Partial {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// Replaces `dest` with a clone (copy-on-write) or copy of `source`, keeping `dest`'s permissions.
/// Unlike a hardlink, the result is independent of `source`: writing one never changes the other.
/// With `expected`, replaces `dest` only if it still holds exactly those bytes. Returns whether
/// `source` was cloned, or `None` if `dest` changed or was deleted since it was selected.
fn materialize(source: &Path, dest: &Path, expected: Option<&[u8]>) -> Result<Option<bool>> {
    let permissions = match fs::metadata(dest) {
        Ok(metadata) => metadata.permissions(),
        Err(error) if matches!(error.kind(), std::io::ErrorKind::NotFound) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let name = dest.file_name().unwrap().to_string_lossy();
    // Cloning requires a destination that does not exist yet.
    let temp = Partial(dest.with_file_name(format!(".{name}.{GIT_XET_PROGRAM}-{}.tmp", UniqueId::new())));
    let cloned = reflink_copy::reflink_or_copy(source, &temp.0)?.is_none();
    fs::set_permissions(&temp.0, permissions)?;
    if let Some(expected) = expected
        && !holds(dest, expected)?
    {
        return Ok(None);
    }
    fs::rename(&temp.0, dest)?;
    Ok(Some(cloned))
}

/// Records the stat data of the files checkout wrote in their index entries, unless another process
/// changed an entry meanwhile.
fn refresh_index(repo: &git2::Repository, written: &[(Target, PathBuf)]) -> Result<()> {
    if written.is_empty() {
        return Ok(());
    }
    let mut stats = HashMap::new();
    let mut latest = UNIX_EPOCH;
    for (target, dest) in written {
        let metadata = fs::symlink_metadata(dest)?;
        latest = latest.max(metadata.modified()?);
        stats.insert(target.path.as_slice(), (target.blob, metadata));
    }
    // Git rechecks the content of an entry whose file is not older than the index, to the second,
    // which would run the clean filter again.
    wait_past_second_of(latest);

    let mut index = repo.index()?;
    let index_path = index
        .path()
        .map(Path::to_path_buf)
        .ok_or_else(|| GitXetError::Internal("The repository index has no file".into()))?;
    index.read(true)?;
    let updated: Vec<_> = index
        .iter()
        .filter_map(|mut entry| {
            let (blob, metadata) = stats.get(entry.path.as_slice())?;
            if entry.flags & STAGE_MASK != 0 || entry.id != *blob {
                return None;
            }
            set_stat(&mut entry, metadata);
            Some(entry)
        })
        .collect();
    for entry in &updated {
        index.add(entry)?;
    }
    // File timestamps come from the filesystem's clock, which can lag the system clock (Linux uses a
    // coarse clock), so the index may still be stamped within the files' second.
    loop {
        index.write()?;
        if second_of(fs::metadata(&index_path)?.modified()?) > second_of(latest) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn second_of(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn wait_past_second_of(time: SystemTime) {
    let next = UNIX_EPOCH + Duration::from_secs(second_of(time) + 1);
    if let Ok(remaining) = next.duration_since(SystemTime::now()) {
        std::thread::sleep(remaining);
    }
}

// Git stores 32-bit stat fields, truncating larger values.
#[cfg(unix)]
fn set_stat(entry: &mut git2::IndexEntry, metadata: &fs::Metadata) {
    use std::os::unix::fs::MetadataExt;
    entry.ctime = git2::IndexTime::new(metadata.ctime() as i32, metadata.ctime_nsec() as u32);
    entry.mtime = git2::IndexTime::new(metadata.mtime() as i32, metadata.mtime_nsec() as u32);
    entry.dev = metadata.dev() as u32;
    entry.ino = metadata.ino() as u32;
    entry.uid = metadata.uid();
    entry.gid = metadata.gid();
    entry.file_size = metadata.len() as u32;
}

#[cfg(not(unix))]
fn set_stat(entry: &mut git2::IndexEntry, metadata: &fs::Metadata) {
    let time = |time: std::io::Result<SystemTime>| {
        let since = time.ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).unwrap_or_default();
        git2::IndexTime::new(since.as_secs() as i32, since.subsec_nanos())
    };
    // Git for Windows reports the creation time as ctime.
    entry.ctime = time(metadata.created());
    entry.mtime = time(metadata.modified());
    entry.file_size = metadata.len() as u32;
}

#[cfg(test)]
mod tests {
    use git_extension_common::process_wrapping::{run_git_captured, run_git_captured_with_input_and_output};
    use git_extension_common::test_utils::TestRepo;
    use serial_test::serial;

    use super::*;
    use crate::HexHash;

    struct Fixture {
        repo: TestRepo,
        cache: FileCache,
        files: Vec<(&'static str, Vec<u8>, XetPointer)>,
    }

    // Commits a pointer for each file and caches the files whose `cached` flag is set.
    fn fixture(files: &[(&'static str, &[u8], bool)]) -> anyhow::Result<Fixture> {
        let repo = TestRepo::new("main")?;
        let cache = FileCache::new(&repo.path().join(".git"))?;
        let mut committed = Vec::new();
        for (i, (path, data, cached)) in files.iter().enumerate() {
            let pointer =
                XetPointer::new(HexHash::from_hex(&format!("{:02x}", i + 1).repeat(32)).unwrap(), data.len() as u64);
            let dest = repo.path().join(path);
            fs::create_dir_all(dest.parent().unwrap())?;
            fs::write(&dest, pointer.to_string())?;
            if *cached {
                let temp = cache.temp_path()?;
                fs::write(&temp, data)?;
                cache.publish(temp, &pointer.hash)?;
            }
            committed.push((*path, data.to_vec(), pointer));
        }
        run_git_captured(repo.path(), "add", ["-A"])?;
        run_git_captured(repo.path(), "commit", ["-m", "pointers"])?;
        Ok(Fixture {
            repo,
            cache,
            files: committed,
        })
    }

    fn status(repo: &TestRepo) -> anyhow::Result<String> {
        let (out, _) =
            run_git_captured_with_input_and_output(repo.path(), "status", ["--porcelain"])?.wait_with_output()?;
        Ok(String::from_utf8(out)?)
    }

    #[test]
    #[serial(env_var_write_read)]
    fn replaces_pointers_and_refreshes_the_index() -> anyhow::Result<()> {
        let f = fixture(&[
            ("a", b"alpha data", true),
            ("dir/b", b"beta data", true),
            ("c", b"gamma", true),
        ])?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            run_git_captured(f.repo.path(), "update-index", ["--chmod=+x", "dir/b"])?;
            fs::set_permissions(f.repo.path().join("dir/b"), fs::Permissions::from_mode(0o755))?;
            run_git_captured(f.repo.path(), "commit", ["-m", "exec"])?;
        }
        fs::write(f.repo.path().join("c"), b"edited")?;

        let summary = checkout(f.repo.path(), &f.cache, &[], false)?;
        assert_eq!((summary.files, summary.bytes), (2, 19));
        assert_eq!(fs::read(f.repo.path().join("a"))?, b"alpha data");
        assert_eq!(fs::read(f.repo.path().join("dir/b"))?, b"beta data");
        assert_eq!(fs::read(f.repo.path().join("c"))?, b"edited");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(f.repo.path().join("dir/b"))?.permissions().mode() & 0o111, 0o111);
        }
        // Without the clean filter, Git would report a and dir/b as modified unless their stat data
        // were recorded.
        assert_eq!(status(&f.repo)?, " M c\n");

        // A second run leaves the replaced files alone.
        assert_eq!(checkout(f.repo.path(), &f.cache, &[], false)?.files, 0);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn force_replaces_edited_and_materialized_files() -> anyhow::Result<()> {
        let f = fixture(&[("a", b"alpha", true), ("b", b"beta", true)])?;
        fs::write(f.repo.path().join("b"), b"edited")?;
        assert_eq!(checkout(f.repo.path(), &f.cache, &[], false)?.files, 1);

        // Neither file holds its pointer now: a was materialized and b was edited.
        assert_eq!(checkout(f.repo.path(), &f.cache, &[], true)?.files, 2);
        assert_eq!(fs::read(f.repo.path().join("a"))?, b"alpha");
        assert_eq!(fs::read(f.repo.path().join("b"))?, b"beta");
        assert_eq!(status(&f.repo)?, "");
        Ok(())
    }

    // Git's EOL conversion can check a pointer out with CRLF endings; it still counts as the pointer.
    #[test]
    #[serial(env_var_write_read)]
    fn replaces_pointers_checked_out_with_crlf() -> anyhow::Result<()> {
        let f = fixture(&[("a", b"alpha data", true)])?;
        run_git_captured(f.repo.path(), "config", ["core.autocrlf", "true"])?;
        fs::remove_file(f.repo.path().join("a"))?;
        run_git_captured(f.repo.path(), "checkout", ["--", "a"])?;
        let pointer = f.files[0].2.to_string();
        assert_eq!(fs::read(f.repo.path().join("a"))?, pointer.replace('\n', "\r\n").as_bytes());

        let summary = checkout(f.repo.path(), &f.cache, &[], false)?;
        assert_eq!(summary.files, 1);
        assert_eq!(fs::read(f.repo.path().join("a"))?, b"alpha data");
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn missing_cache_entries_fail_before_any_replacement() -> anyhow::Result<()> {
        let f = fixture(&[("a", b"alpha", true), ("b", b"beta", false)])?;
        let error = checkout(f.repo.path(), &f.cache, &[], false).unwrap_err();
        assert!(matches!(&error, GitXetError::NotCached(message) if message.contains("  b")), "{error}");
        for (path, _, pointer) in &f.files {
            assert_eq!(fs::read(f.repo.path().join(path))?, pointer.to_string().as_bytes());
        }
        // Restricting the checkout to cached paths succeeds.
        assert_eq!(checkout(f.repo.path(), &f.cache, &[b"a".to_vec()], false)?.files, 1);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn selects_paths_like_git() -> anyhow::Result<()> {
        let f = fixture(&[
            ("dir/a", b"alpha", true),
            ("dir2/b", b"beta", true),
            ("dir/c", b"gamma", true),
        ])?;
        // `dir` selects dir/a and dir/c but not dir2/b.
        let summary = checkout(f.repo.path(), &f.cache, &[b"dir".to_vec()], false)?;
        assert_eq!(summary.files, 2);
        assert_eq!(fs::read(f.repo.path().join("dir/a"))?, b"alpha");
        assert_eq!(fs::read(f.repo.path().join("dir/c"))?, b"gamma");
        assert_eq!(fs::read(f.repo.path().join("dir2/b"))?, f.files[1].2.to_string().as_bytes());

        // A pathspec naming no index entry fails, including one differing only in case.
        for spec in [&b"DIR"[..], b"dir/missing", b"di"] {
            let error = checkout(f.repo.path(), &f.cache, &[b"dir".to_vec(), spec.to_vec()], false).unwrap_err();
            assert!(matches!(&error, GitXetError::UnmatchedPathspec(s) if s.as_bytes() == spec), "{error}");
        }
        // A skip-worktree entry still counts as a match, though it is never replaced.
        run_git_captured(f.repo.path(), "update-index", ["--skip-worktree", "dir2/b"])?;
        assert_eq!(checkout(f.repo.path(), &f.cache, &[b"dir2/b".to_vec()], false)?.files, 0);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn skips_files_git_would_not_write() -> anyhow::Result<()> {
        let f = fixture(&[
            ("dir/a", b"alpha", true),
            ("skipped", b"beta", true),
            ("deleted", b"gamma", true),
        ])?;
        run_git_captured(f.repo.path(), "update-index", ["--skip-worktree", "skipped"])?;
        fs::remove_file(f.repo.path().join("deleted"))?;
        // A skip-worktree file is never replaced, and a deleted file stays deleted.
        assert_eq!(checkout(f.repo.path(), &f.cache, &[], false)?.files, 1);
        assert_eq!(fs::read(f.repo.path().join("skipped"))?, f.files[1].2.to_string().as_bytes());
        assert!(!f.repo.path().join("deleted").exists());

        // Never writes through a symlinked directory, even one inside the worktree.
        #[cfg(unix)]
        {
            fs::rename(f.repo.path().join("dir"), f.repo.path().join("real"))?;
            fs::write(f.repo.path().join("real/a"), f.files[0].2.to_string())?;
            std::os::unix::fs::symlink("real", f.repo.path().join("dir"))?;
            assert_eq!(checkout(f.repo.path(), &f.cache, &[], false)?.files, 0);
            assert_eq!(fs::read(f.repo.path().join("real/a"))?, f.files[0].2.to_string().as_bytes());
        }
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn plans_report_each_missing_file_once() -> anyhow::Result<()> {
        let f = fixture(&[("a", b"alpha", false), ("b", b"beta", true), ("c", b"gamma", false)])?;
        let (a, c) = (&f.files[0].2, &f.files[2].2);
        fs::write(f.repo.path().join("copy-of-a"), a.to_string())?;
        run_git_captured(f.repo.path(), "add", ["-A"])?;
        run_git_captured(f.repo.path(), "commit", ["-m", "copy"])?;
        fs::write(f.repo.path().join("c"), b"edited")?;

        // a and copy-of-a share one entry; b is cached; the edited c is needed only when forced.
        assert_eq!(CheckoutPlan::new(f.repo.path(), &[], false)?.missing(&f.cache), std::slice::from_ref(a));
        assert_eq!(CheckoutPlan::new(f.repo.path(), &[], true)?.missing(&f.cache), [a.clone(), c.clone()]);
        Ok(())
    }

    // Pull plans, downloads what is missing, then applies the same plan; the worktree may change while
    // it downloads.
    #[test]
    #[serial(env_var_write_read)]
    fn applying_a_plan_keeps_changes_made_after_planning() -> anyhow::Result<()> {
        let f = fixture(&[("a", b"alpha", false), ("b", b"beta", true), ("c", b"gamma", true)])?;
        let plan = CheckoutPlan::new(f.repo.path(), &[], false)?;
        let temp = f.cache.temp_path()?;
        fs::write(&temp, b"alpha")?;
        f.cache.publish(temp, &f.files[0].2.hash)?;
        fs::write(f.repo.path().join("b"), b"edited meanwhile")?;
        fs::remove_file(f.repo.path().join("c"))?;

        // a is replaced and recorded in the index; the edited b and deleted c are left as they are.
        assert_eq!(plan.apply(&f.cache)?.files, 1);
        assert_eq!(fs::read(f.repo.path().join("a"))?, b"alpha");
        assert_eq!(fs::read(f.repo.path().join("b"))?, b"edited meanwhile");
        assert!(!f.repo.path().join("c").exists());
        assert_eq!(status(&f.repo)?, " M b\n D c\n");
        Ok(())
    }

    #[test]
    fn materialized_files_are_independent_and_temporaries_are_removed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
        fs::write(&source, b"content")?;
        fs::write(&dest, b"pointer")?;
        assert!(materialize(&source, &dest, Some(b"pointer"))?.is_some());
        assert_eq!(fs::read(&dest)?, b"content");
        fs::write(&dest, b"modified")?;
        assert_eq!(fs::read(&source)?, b"content");
        let mut names: Vec<_> = fs::read_dir(dir.path())?.map(|e| e.unwrap().file_name()).collect();
        names.sort();
        assert_eq!(names, ["dest", "source"]);
        Ok(())
    }

    // A destination edited or deleted after selection is not replaced, and a deleted one is not
    // recreated even when forced. Skipping leaves no temporary behind.
    #[test]
    fn materialize_skips_changed_or_deleted_destinations() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (source, dest) = (dir.path().join("source"), dir.path().join("dest"));
        fs::write(&source, b"content")?;
        fs::write(&dest, b"edited")?;
        assert_eq!(materialize(&source, &dest, Some(b"pointer"))?, None);
        assert_eq!(fs::read(&dest)?, b"edited");

        let deleted = dir.path().join("deleted");
        assert_eq!(materialize(&source, &deleted, Some(b"pointer"))?, None);
        assert_eq!(materialize(&source, &deleted, None)?, None);
        let mut names: Vec<_> = fs::read_dir(dir.path())?.map(|e| e.unwrap().file_name()).collect();
        names.sort();
        assert_eq!(names, ["dest", "source"]);
        Ok(())
    }
}
