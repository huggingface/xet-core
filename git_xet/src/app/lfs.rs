//! Commands in Git LFS repositories, every repository whose large files are not stored with Xet, including one
//! that tracks nothing yet: each runs the matching `git lfs` command. `--force` only applies to Xet
//! repositories and is ignored.
use std::ffi::OsString;

use git_extension_common::process_wrapping::{run_git, run_git_captured};
use git_xet_v2::{CheckoutArgs, FetchArgs, PullArgs};

use crate::errors::{GitXetError, Result};

/// Runs `git lfs fetch [remote [revision]]`.
pub(super) fn fetch(args: &FetchArgs) -> Result<()> {
    let mut lfs_args = vec![OsString::from("fetch")];
    if let Some(remote) = &args.remote {
        lfs_args.extend([remote.into(), (&args.revision).into()]);
    }
    git_lfs(lfs_args)
}

/// Runs `git lfs pull [remote]`.
pub(super) fn pull(args: &PullArgs) -> Result<()> {
    let mut lfs_args = vec![OsString::from("pull")];
    lfs_args.extend(args.remote.iter().map(OsString::from));
    git_lfs(lfs_args)
}

/// Runs `git lfs checkout [paths...]`.
pub(super) fn checkout(args: &CheckoutArgs) -> Result<()> {
    let mut lfs_args = vec![OsString::from("checkout")];
    if !args.paths.is_empty() {
        lfs_args.push("--".into());
        lfs_args.extend(args.paths.iter().map(OsString::from));
    }
    git_lfs(lfs_args)
}

/// Runs `git lfs track` with `args` unchanged.
pub(super) fn track(args: &[String]) -> Result<()> {
    git_lfs([OsString::from("track")].into_iter().chain(args.iter().map(OsString::from)))
}

/// Runs `git lfs` with `args` in the current directory, sharing this process's standard streams.
fn git_lfs(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let wd = std::env::current_dir()?;
    if run_git_captured(&wd, "lfs", ["version"]).is_err() {
        return Err(GitXetError::NotSupported(
            "this repository doesn't store its large files with Xet, so this command runs git-lfs; install git-lfs \
             (https://git-lfs.com)"
                .into(),
        ));
    }
    let args: Vec<OsString> = [OsString::from("lfs")].into_iter().chain(args).collect();
    Ok(run_git(&wd, args, &[])?)
}
