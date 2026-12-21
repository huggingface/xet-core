//! Tells how a repository stores its large files, from the `.gitattributes` file at its root.
//!
//! A repository whose root `.gitattributes` sets `filter=xet` stores its large files as Xet pointers, as the
//! Hub writes that file for Xet repositories. Any other repository is treated as a Git LFS repository,
//! including one that tracks nothing yet. The file is read from the index, or from `HEAD` when the index
//! doesn't have it, as after `git clone --no-checkout`. `.gitattributes` files in subdirectories, and
//! attribute files that are not part of the repository, such as `.git/info/attributes`, are ignored.
//!
//! Git reads the file, rather than libgit2: libgit2 rejects a sparse index, and cannot fetch a blob missing
//! from a partial clone.
use std::path::Path;

use git_extension_common::process_wrapping::{check_command_output, run_git_captured_with_input_and_output};

use crate::{GitXetError, Result};

/// How a repository stores its large files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepoKind {
    /// Git LFS: the root `.gitattributes` doesn't set `filter=xet`, or doesn't exist.
    Lfs,
    /// Xet pointers: the root `.gitattributes` sets `filter=xet`.
    Xet,
}

impl RepoKind {
    /// Detects the kind of the repository containing `wd`.
    pub fn detect(wd: &Path) -> Result<Self> {
        git2::Repository::discover(wd).map_err(|source| GitXetError::NoGitRepo {
            path: wd.to_path_buf(),
            source,
        })?;
        Ok(match root_attributes(wd)? {
            Some(content) if sets_xet_filter(&content) => RepoKind::Xet,
            _ => RepoKind::Lfs,
        })
    }
}

/// The content of the root `.gitattributes` file: from the index, or from `HEAD` when the index doesn't
/// have it. `None` when neither has it, as in a repository without commits.
fn root_attributes(wd: &Path) -> Result<Option<Vec<u8>>> {
    let oid = match resolve(wd, ":.gitattributes")? {
        Some(oid) => oid,
        None => match resolve(wd, "HEAD:.gitattributes")? {
            Some(oid) => oid,
            None => return Ok(None),
        },
    };
    let (content, _) = run_git_captured_with_input_and_output(wd, "cat-file", ["blob", &oid])?.wait_with_output()?;
    Ok(Some(content))
}

/// The object ID that `name` resolves to, or `None` if it names no object. Resolving reads only the index
/// or the trees, so it needs no blob a partial clone left out.
fn resolve(wd: &Path, name: &str) -> Result<Option<String>> {
    let output =
        run_git_captured_with_input_and_output(wd, "rev-parse", ["--verify", "--quiet", name])?.wait_with_status()?;
    // `--verify --quiet` exits with 1, printing nothing, for a name that resolves to no object.
    if output.status.code() == Some(1) {
        return Ok(None);
    }
    let (oid, _) = check_command_output(output)?;
    Ok(Some(String::from_utf8_lossy(&oid).trim().to_owned()))
}

/// Whether a `.gitattributes` file sets `filter=xet`. Each line is a pattern, possibly quoted, followed by
/// attributes; macro definitions count as setting their attributes.
fn sets_xet_filter(content: &[u8]) -> bool {
    content.split(|&b| b == b'\n').any(|line| {
        let line = line.trim_ascii();
        !line.is_empty()
            && line[0] != b'#'
            && skip_pattern(line)
                .split(u8::is_ascii_whitespace)
                .any(|attribute| attribute == b"filter=xet")
    })
}

/// The part of a non-empty attribute line after its pattern. A quoted pattern ends at its closing
/// unescaped quote; any other pattern at the first whitespace.
fn skip_pattern(line: &[u8]) -> &[u8] {
    if line[0] != b'"' {
        return line.iter().position(u8::is_ascii_whitespace).map_or(&[], |end| &line[end..]);
    }
    let mut i = 1;
    while i < line.len() {
        match line[i] {
            b'\\' => i += 2,
            b'"' => return &line[(i + 1).min(line.len())..],
            _ => i += 1,
        }
    }
    &[]
}

#[cfg(test)]
mod tests {
    use std::fs;

    use anyhow::Result;
    use git_extension_common::process_wrapping::run_git_captured;
    use git_extension_common::test_utils::TestRepo;
    use serial_test::serial;

    use super::*;

    #[test]
    fn finds_the_xet_filter_after_the_pattern() {
        let sets = |content: &str| sets_xet_filter(content.as_bytes());
        assert!(sets("* filter=xet diff=xet merge=xet -text\r\n.gitattributes filter=\r\n"));
        assert!(sets("\"a file\" filter=xet\n"));
        assert!(sets("[attr]big filter=xet -text\n"));
        assert!(!sets("*.bin filter=lfs diff=lfs merge=lfs -text\n"));
        assert!(!sets("\"a \\\" filter=xet\" -text\n"));
        // Comments, patterns, unset and other filters don't count.
        assert!(!sets("# * filter=xet\nfilter=xet\n* -filter !filter filter=other filter=xetx\n"));
    }

    fn commit_attributes(repo: &TestRepo, path: &str, content: &str) -> Result<()> {
        let path = repo.path().join(path);
        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(path, content)?;
        run_git_captured(repo.path(), "add", ["-A"])?;
        run_git_captured(repo.path(), "commit", ["-q", "-m", "attributes"])?;
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn detects_kind_from_the_root_attributes() -> Result<()> {
        let repo = TestRepo::new("main")?;
        // An unborn branch with an empty index.
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, "a.txt", "a\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        // Subdirectories don't count.
        commit_attributes(&repo, "sub/.gitattributes", "* filter=xet -text\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, ".gitattributes", "*.bin filter=lfs -text\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, ".gitattributes", "* filter=xet -text\n")?;
        assert_eq!(RepoKind::detect(&repo.path().join("sub"))?, RepoKind::Xet);
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Xet);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn ignores_files_outside_the_index() -> Result<()> {
        let repo = TestRepo::new("main")?;
        commit_attributes(&repo, ".gitattributes", "* filter=xet -text\n")?;
        // An unstaged change doesn't count.
        fs::write(repo.path().join(".gitattributes"), "*.bin filter=lfs\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Xet);
        // Once staged, the change counts.
        run_git_captured(repo.path(), "add", [".gitattributes"])?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        // The local attributes file doesn't count.
        fs::write(repo.path().join(".git/info/attributes"), "* filter=xet\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn reads_head_when_the_index_is_empty() -> Result<()> {
        let repo = TestRepo::new("main")?;
        commit_attributes(&repo, ".gitattributes", "* filter=xet -text\n")?;
        run_git_captured(repo.path(), "read-tree", ["--empty"])?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Xet);
        Ok(())
    }

    // libgit2 rejects a sparse index.
    #[test]
    #[serial(env_var_write_read)]
    fn reads_a_sparse_index() -> Result<()> {
        let repo = TestRepo::new("main")?;
        commit_attributes(&repo, "a/a.txt", "a\n")?;
        commit_attributes(&repo, "b/b.txt", "b\n")?;
        commit_attributes(&repo, ".gitattributes", "* filter=xet -text\n")?;
        run_git_captured(repo.path(), "sparse-checkout", ["init", "--cone", "--sparse-index"])?;
        run_git_captured(repo.path(), "sparse-checkout", ["set", "a"])?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Xet);
        Ok(())
    }

    // libgit2 can't fetch a blob missing from a partial clone.
    #[test]
    #[serial(env_var_write_read)]
    fn fetches_the_attributes_missing_from_a_partial_clone() -> Result<()> {
        let source = TestRepo::new("main")?;
        commit_attributes(&source, ".gitattributes", "* filter=xet -text\n")?;
        run_git_captured(source.path(), "config", ["uploadpack.allowFilter", "true"])?;
        let dir = tempfile::tempdir()?;
        let url = format!("file://{}", source.path().display());
        run_git_captured(dir.path(), "clone", ["-q", "--no-checkout", "--filter=blob:none", &url, "clone"])?;
        assert_eq!(RepoKind::detect(&dir.path().join("clone"))?, RepoKind::Xet);
        Ok(())
    }

    #[test]
    fn fails_outside_a_repository() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert!(matches!(RepoKind::detect(dir.path()), Err(GitXetError::NoGitRepo { .. })));
        Ok(())
    }
}
