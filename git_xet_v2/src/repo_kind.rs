//! Tells how a repository stores its large files, from its committed `.gitattributes` files.
//!
//! Git reads a `.gitattributes` file in any directory, each applying to the paths under it. A repository in
//! which any of them, at the root or in a subdirectory, sets `filter=xet` stores its large files as Xet
//! pointers; any other repository is treated as a Git LFS repository, including one that tracks nothing
//! yet. The attribute files are read from the index, or from `HEAD` when the index has no entries, as after
//! `git clone --no-checkout`. Attribute files that are not part of the repository, such as
//! `.git/info/attributes` or `core.attributesFile`, are ignored.
use std::path::Path;

use crate::{GitXetError, Result};

const ATTRIBUTES_FILE: &[u8] = b".gitattributes";

/// How a repository stores its large files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepoKind {
    /// Git LFS: no `.gitattributes` file sets `filter=xet`.
    Lfs,
    /// Xet pointers: a `.gitattributes` file, at the root or in a subdirectory, sets `filter=xet`.
    Xet,
}

impl RepoKind {
    /// Detects the kind of the repository containing `wd`.
    pub fn detect(wd: &Path) -> Result<Self> {
        let repo = git2::Repository::discover(wd).map_err(|source| GitXetError::NoGitRepo {
            path: wd.to_path_buf(),
            source,
        })?;
        for blob in attribute_blobs(&repo)? {
            if sets_xet_filter(repo.find_blob(blob)?.content()) {
                return Ok(RepoKind::Xet);
            }
        }
        Ok(RepoKind::Lfs)
    }
}

/// The blobs of the repository's `.gitattributes` files, in every directory: from the index, or from `HEAD` when the
/// index has no entries. A repository without either has none.
fn attribute_blobs(repo: &git2::Repository) -> Result<Vec<git2::Oid>> {
    if !repo.is_bare() {
        let index = repo.index()?;
        if !index.is_empty() {
            return Ok(index
                .iter()
                .filter(|entry| entry.mode & 0o170000 == 0o100000 && is_attributes_file(&entry.path))
                .map(|entry| entry.id)
                .collect());
        }
    }
    let tree = match repo.head() {
        Ok(head) => head.peel_to_tree()?,
        Err(error) if error.code() == git2::ErrorCode::UnbornBranch => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut blobs = Vec::new();
    tree.walk(git2::TreeWalkMode::PreOrder, |_, entry| {
        if entry.kind() == Some(git2::ObjectType::Blob) && entry.name_bytes() == ATTRIBUTES_FILE {
            blobs.push(entry.id());
        }
        git2::TreeWalkResult::Ok
    })?;
    Ok(blobs)
}

fn is_attributes_file(path: &[u8]) -> bool {
    path.strip_suffix(ATTRIBUTES_FILE)
        .is_some_and(|dir| dir.is_empty() || dir.ends_with(b"/"))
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

    #[test]
    fn attributes_file_paths() {
        assert!(is_attributes_file(b".gitattributes"));
        assert!(is_attributes_file(b"sub/dir/.gitattributes"));
        assert!(!is_attributes_file(b"x.gitattributes"));
        assert!(!is_attributes_file(b".gitattributes/x"));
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
    fn detects_kind_from_committed_attributes() -> Result<()> {
        let repo = TestRepo::new("main")?;
        // An unborn branch with an empty index.
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, "a.txt", "a\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, ".gitattributes", "*.bin filter=lfs -text\n")?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Lfs);
        commit_attributes(&repo, "sub/.gitattributes", "* filter=xet -text\n")?;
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
        commit_attributes(&repo, "sub/.gitattributes", "* filter=xet -text\n")?;
        run_git_captured(repo.path(), "read-tree", ["--empty"])?;
        assert_eq!(RepoKind::detect(repo.path())?, RepoKind::Xet);
        Ok(())
    }

    #[test]
    fn fails_outside_a_repository() -> Result<()> {
        let dir = tempfile::tempdir()?;
        assert!(matches!(RepoKind::detect(dir.path()), Err(GitXetError::NoGitRepo { .. })));
        Ok(())
    }
}
