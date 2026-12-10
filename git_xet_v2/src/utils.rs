use std::path::{Path, PathBuf};

use git_extension_common::process_wrapping::{check_command_output, run_git_captured_with_input_and_output};

use crate::Result;

/// Reads every value for a key, preserving empty values and embedded newlines through NUL separators.
/// Explicit --local/--global scope skips included files by default. Status 1 with no output means the key is
/// missing; stderr is ignored then, because it may hold `GIT_TRACE` lines or warnings about unreadable config
/// files. Git also uses status 1 for invalid keys, which therefore read as missing. Other errors propagate.
pub(crate) fn git_get_all_config_values(wd: &Path, loc_profile: &str, key: &str) -> Result<Vec<Vec<u8>>> {
    let output = run_git_captured_with_input_and_output(wd, "config", [loc_profile, "--null", "--get-all", key])?
        .wait_with_status()?;
    if output.status.code() == Some(1) && output.stdout.is_empty() {
        return Ok(Vec::new());
    }
    let (stdout, _) = check_command_output(output)?;
    Ok(stdout
        .split_inclusive(|&byte| byte == 0)
        .map(|value| value.strip_suffix(&[0]).unwrap_or(value).to_vec())
        .collect())
}

/// A path as bytes: its native bytes on Unix, UTF-8 elsewhere.
pub(crate) fn path_to_bytes(path: &Path) -> Result<Vec<u8>> {
    #[cfg(unix)]
    {
        Ok(std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()).to_vec())
    }
    #[cfg(not(unix))]
    {
        Ok(path
            .to_str()
            .ok_or_else(|| crate::GitXetError::NotSupported(format!("non-UTF-8 path {}", path.display())))?
            .as_bytes()
            .to_vec())
    }
}

/// Converts a path Git sent as bytes, such as a filter pathname, or one from [`path_to_bytes`]. Git uses
/// UTF-8 paths on non-Unix platforms; invalid sequences there become U+FFFD.
pub(crate) fn path_from_bytes(bytes: &[u8]) -> PathBuf {
    #[cfg(unix)]
    {
        PathBuf::from(<std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(bytes))
    }
    #[cfg(not(unix))]
    {
        PathBuf::from(String::from_utf8_lossy(bytes).into_owned())
    }
}

/// Git resolves the empty tree of either format without storing it, so a commit on it, such as one made by
/// `git commit --allow-empty` on an orphan branch, may lack it. libgit2 resolves only the SHA-1 one
/// (`odb_hardcoded_type` in `odb.c`).
pub(crate) fn open_repository(wd: &Path) -> Result<git2::Repository> {
    let repo = git2::Repository::discover(wd)?;
    if repo.object_format() == git2::ObjectFormat::Sha256 {
        let odb = repo.odb()?;
        odb.add_new_mempack_backend(1000)?;
        odb.write(git2::ObjectType::Tree, &[])?;
    }
    Ok(repo)
}

/// Whether Git selects a repository for this directory, following the same rules as `git config --local`.
pub(crate) fn is_inside_repository(wd: &Path) -> Result<bool> {
    let output = run_git_captured_with_input_and_output(wd, "rev-parse", ["--git-dir"])?.wait_with_status()?;
    Ok(output.status.success())
}

/// Replaces each CRLF pair with LF, keeping lone CRs, like Git's `crlf_to_git`.
pub(crate) fn crlf_to_lf(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    for (i, &byte) in data.iter().enumerate() {
        if byte != b'\r' || data.get(i + 1) != Some(&b'\n') {
            out.push(byte);
        }
    }
    out
}

/// Points HEAD at a root commit on the empty tree without storing that tree, as `git commit --allow-empty`
/// does on an orphan branch.
#[cfg(test)]
pub(crate) fn commit_unstored_empty_tree(repo: &git_extension_common::test_utils::TestRepo) -> anyhow::Result<()> {
    let format = git2::Repository::open(repo.path())?.object_format();
    let empty_tree = git2::Oid::hash_object_ext(git2::ObjectType::Tree, &[], format)?.to_string();
    let (commit, _) =
        run_git_captured_with_input_and_output(repo.path(), "commit-tree", [empty_tree.as_str(), "-m", "empty"])?
            .wait_with_output()?;
    git_extension_common::process_wrapping::run_git_captured(
        repo.path(),
        "update-ref",
        ["HEAD", String::from_utf8(commit)?.trim()],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use git_extension_common::process_wrapping::run_git_captured;
    use git_extension_common::test_utils::{TempHome, TestRepo};
    use serial_test::serial;
    use xet_runtime::utils::EnvVarGuard;

    use super::{crlf_to_lf, git_get_all_config_values};
    use crate::GitXetError;

    #[test]
    #[serial(env_var_write_read)]
    fn test_get_git_all_config_values_reads_values_and_missing_keys() -> Result<()> {
        let test_repo = TestRepo::new("main")?;
        test_repo.set_config("test.value", "first\nsecond")?;
        run_git_captured(test_repo.path(), "config", ["--add", "test.value", ""])?;
        assert_eq!(
            git_get_all_config_values(test_repo.path(), "--local", "test.value")?,
            vec![b"first\nsecond".to_vec(), Vec::new()]
        );
        assert!(git_get_all_config_values(test_repo.path(), "--local", "test.missing")?.is_empty());
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_get_git_all_config_values_reports_command_errors() -> Result<()> {
        let home = TempHome::new()?;
        // Stop repository discovery at the temporary home, so --local has no repository to read.
        let _ceiling = EnvVarGuard::set("GIT_CEILING_DIRECTORIES", home.path());
        // Git fails with "--local can only be used inside a git repository" and exit 128, not a missing-key status 1.
        assert!(matches!(
            git_get_all_config_values(home.path(), "--local", "test.value"),
            Err(GitXetError::CommandFailed { .. })
        ));
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_get_git_all_config_values_ignores_trace_output_for_missing_keys() -> Result<()> {
        let test_repo = TestRepo::new("main")?;
        let _trace = EnvVarGuard::set("GIT_TRACE", "1");
        assert!(git_get_all_config_values(test_repo.path(), "--local", "test.missing")?.is_empty());
        Ok(())
    }

    #[test]
    fn crlf_to_lf_keeps_lone_carriage_returns() {
        assert_eq!(crlf_to_lf(b"a\r\nb\rc\r\r\n\r"), b"a\nb\rc\r\n\r");
    }
}
