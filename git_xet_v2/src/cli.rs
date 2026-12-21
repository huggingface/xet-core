use std::ffi::OsString;
use std::path::PathBuf;

use clap::{Args, Subcommand};

use crate::Result;

mod checkout;
mod clone;
mod fetch;
mod filter_process;
pub mod install;
mod pre_push;
mod pull;
pub mod uninstall;

/// Commands of the native Xet client, for `git-xet` to include in its command line.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Clone a V2 repository and materialize its Xet files.
    ///
    /// With GIT_XET_SKIP_SMUDGE=1 or GIT_LFS_SKIP_SMUDGE=1, leaves Xet and LFS files as pointers; run `pull`
    /// later to download them.
    Clone(CloneArgs),
    /// Download the Xet files of a local Git revision into the repository's cache, without checkout.
    ///
    /// In a repository whose root .gitattributes doesn't set filter=xet, runs `git lfs fetch [remote [revision]]`
    /// instead.
    Fetch(FetchArgs),
    /// Reconstruct the files of indexed Xet pointers from local Xet data, without network access.
    ///
    /// In a repository whose root .gitattributes doesn't set filter=xet, runs `git lfs checkout [paths...]` instead.
    Checkout(CheckoutArgs),
    /// Fetch Xet content for the current checkout and materialize it; does not run git pull.
    ///
    /// In a repository whose root .gitattributes doesn't set filter=xet, runs `git lfs pull [remote]` instead.
    Pull(PullArgs),
    /// Internal required Git process filter.
    #[command(hide = true)]
    FilterProcess(FilterArgs),
    /// Internal pre-push hook; reads ref updates from stdin.
    #[command(hide = true)]
    PrePush(PrePushArgs),
}

#[derive(Debug, Args)]
pub struct CloneArgs {
    /// Arguments for git clone, passed to it unchanged.
    #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
    git_args: Vec<OsString>,
}

#[derive(Debug, Args)]
pub struct FetchArgs {
    /// Git remote to use; defaults to the repository's selected remote.
    pub remote: Option<String>,
    /// Local Git revision whose Xet files are cached; no Git refs are fetched.
    #[arg(default_value = "HEAD")]
    pub revision: String,
}

#[derive(Debug, Args)]
pub struct CheckoutArgs {
    /// Also replace files that no longer hold their pointer, discarding their changes. Only applies to
    /// Xet repositories.
    #[arg(long)]
    pub force: bool,
    /// Limit checkout to these tracked files or directories; defaults to all eligible index entries.
    pub paths: Vec<PathBuf>,
}

#[derive(Debug, Args)]
pub struct PullArgs {
    /// Git remote to use; defaults to the repository's selected remote.
    pub remote: Option<String>,
    /// Also replace files that no longer hold their pointer, discarding their changes. Only applies to
    /// Xet repositories.
    #[arg(long)]
    pub force: bool,
}

#[derive(Debug, Args)]
pub struct FilterArgs {
    /// Accepted for compatibility with installed configurations and ignored: smudge always returns
    /// the stored bytes unchanged.
    #[arg(long = "smudge-passthrough")]
    _smudge_passthrough: bool,
}

#[derive(Debug, Args)]
pub struct PrePushArgs {
    /// Remote name supplied by Git.
    remote: String,
    /// Remote location supplied by Git, including a possible push URL.
    location: OsString,
}

impl Command {
    /// Restores clone's arguments from the full argument list `args` the command was parsed from. Clap
    /// consumes a `--` right after `clone`, but Git must receive the arguments unchanged. Every argument
    /// after `clone` belongs to the clone, so they are the tail of `args`.
    pub fn restore_clone_args(&mut self, args: &[OsString]) {
        let Command::Clone(clone) = self else {
            return;
        };
        let mut start = args.len() - clone.git_args.len();
        if start > 0 && args[start - 1] == "--" {
            start -= 1;
        }
        clone.git_args = args[start..].to_vec();
    }

    /// The command's name on the command line.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Clone(_) => "clone",
            Command::Fetch(_) => "fetch",
            Command::Checkout(_) => "checkout",
            Command::Pull(_) => "pull",
            Command::FilterProcess(_) => "filter-process",
            Command::PrePush(_) => "pre-push",
        }
    }

    /// Executes the command.
    pub fn run(self) -> Result<()> {
        match self {
            Command::Clone(args) => clone::run(&args.git_args),
            Command::Fetch(args) => fetch::run(args.remote.as_deref(), &args.revision),
            Command::Checkout(args) => checkout::run(&args.paths, args.force),
            Command::Pull(args) => pull::run(args.remote.as_deref(), args.force),
            Command::FilterProcess(_) => filter_process::run(),
            Command::PrePush(args) => pre_push::run(&args.remote, &args.location),
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct TestApp {
        #[command(subcommand)]
        command: Command,
    }

    fn args(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    #[test]
    fn cli_definition_is_valid() {
        use clap::CommandFactory;
        TestApp::command().debug_assert();
    }

    #[test]
    fn name_matches_command_line() {
        for (name, rest) in [
            ("clone", &["url"][..]),
            ("fetch", &[]),
            ("checkout", &[]),
            ("pull", &[]),
            ("filter-process", &[]),
            ("pre-push", &["origin", "url"]),
        ] {
            let app = TestApp::try_parse_from(args(&[&["git-xet", name][..], rest].concat())).unwrap();
            assert_eq!(app.command.name(), name);
        }
    }

    #[test]
    fn clone_keeps_raw_git_args() {
        for tail in [
            &["--", "-weird", "dir"][..],
            &["--depth", "1", "url", "dir"],
            &["--", "--"],
            &["url", "--", "x"],
        ] {
            let all = args(&[&["git-xet", "clone"][..], tail].concat());
            let mut app = TestApp::try_parse_from(&all).unwrap();
            app.command.restore_clone_args(&all);
            let Command::Clone(clone) = app.command else {
                panic!("expected clone")
            };
            assert_eq!(clone.git_args, args(tail));
        }
    }
}
