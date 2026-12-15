use std::ffi::OsString;
use std::path::PathBuf;

use clap::{ArgAction, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use git_xet_v2::{BINARY_LIMIT, RepoKind, TEXT_LIMIT};
use xet_agent::XetAgent;

use crate::constants::{CURRENT_VERSION, GIT_XET_PROGRAM};
use crate::errors::Result;
use crate::lfs_agent_protocol::lfs_protocol_loop;

mod install;
mod lfs;
mod uninstall;
mod xet_agent;

#[derive(Subcommand, Debug)]
#[non_exhaustive]
enum Command {
    /// Register git-xet as the "xet" Git filter and as a Git LFS custom transfer agent.
    #[clap(
        long_about = r#"Perform the following actions to register Git-Xet in the global Git config, or
the config selected by "--system" or "--local":

Set up the required "xet" process filter under "filter.xet" with the below
values
    process = git-xet filter-process --smudge-passthrough
    required = true

Set up the "xet" transfer agent under the name "lfs.customtransfer.xet" with
the below values
    path = git-xet
    args = transfer
    concurrent = <according to value from option "--concurrency" (default true)>

If "--concurrency" is specified, set "lfs.concurrenttransfers" to this number."#
    )]
    Install(InstallArg),

    /// Remove git-xet's "xet" Git filter and Git LFS custom transfer agent configuration.
    #[clap(
        long_about = r#"Perform the following actions to unregister Git-Xet from the global Git config,
or the config selected by "--system", "--local" or "--all":

Remove "filter.xet" entirely. With "--local", also remove the pre-push hook
git-xet installed.

Remove "lfs.customtransfer.xet" entirely.

Remove "lfs.concurrenttransfers"."#
    )]
    Uninstall(UninstallArg),

    /// Run this program as a LFS custom transfer agent. This is not meant
    /// to be used directly by users, but instead to be invoked by git-lfs.
    #[command(hide = true)]
    Transfer,

    /// Start tracking the given patterns(s) through Git LFS by calling "git lfs track" with the
    /// given options and args. Xet repositories need no patterns.
    Track(TrackArg),

    #[command(flatten)]
    Xet(git_xet_v2::Command),

    /// Run any arguments passed in as a command. This is a feature only for
    /// integration tests.
    #[cfg(feature = "git-xet-for-integration-test")]
    RunAny(RunAnyArg),
}

#[derive(Args, Debug)]
struct InstallArg {
    /// Set the "xet" transfer agent and the number of concurrent LFS transfers in the
    /// system git config, e.g. /etc/gitconfig instead of the global git config (~/.gitconfig).
    #[clap(long)]
    system: bool,

    /// Set the "xet" transfer agent and the number of concurrent LFS transfers in the
    /// local repository's git config, instead of the global git config (~/.gitconfig).
    #[clap(long)]
    local: bool,

    /// The number of concurrent LFS uploads/downloads. Default 8.
    #[clap(long)]
    concurrency: Option<u32>,
}

#[derive(Args, Debug)]
struct UninstallArg {
    /// Remove the "xet" transfer agent and the number of concurrent LFS transfers configuration
    /// from all git config locations, including the system, the global and the local repository.
    #[clap(long)]
    all: bool,

    /// Remove the "xet" transfer agent and the number of concurrent LFS transfers configuration
    /// from the system git config, e.g. /etc/gitconfig instead of the global git config (~/.gitconfig).
    #[clap(long)]
    system: bool,

    /// Remove the "xet" transfer agent and the number of concurrent LFS transfers configuration
    /// from the local repository's git config, instead of the global git config (~/.gitconfig).
    #[clap(long)]
    local: bool,
}

#[derive(Args, Debug)]
struct TrackArg {
    // The below arg attributes instruct git-xet to bypass parsing any options (arg with prefix "-") and
    // passing them directly to "git lfs track".
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args_to_git_lfs_track: Vec<String>,
}

#[derive(Args, Debug)]
#[cfg(feature = "git-xet-for-integration-test")]
struct RunAnyArg {
    program: String,
    args: Option<Vec<String>>,
}

#[derive(Args, Debug)]
struct CliOverrides {
    /// Increase verbosity of output (-v, -vv, etc.)
    #[clap(long, short = 'v', action = ArgAction::Count)]
    pub verbose: u8,

    /// Set the output log directory. Writes to stderr if not provided.
    #[clap(long, short)]
    pub log: Option<PathBuf>,
}

/// Git-Xet uploads and downloads the large files of Git repositories using the Xet protocol.
/// To start, run "git-xet install".
///
/// In repositories whose large files are stored as Xet pointers, Git-Xet is the required "xet" Git filter:
/// "git add" stores large files with Xet, and its pre-push hook uploads them on "git push". "git xet clone",
/// "git xet fetch", "git xet pull" and "git xet checkout" download them.
///
/// In repositories that use Git LFS, Git-Xet registers itself as a custom transfer agent to Git LFS by name "xet".
/// On "git push", "git fetch" or "git pull", git-lfs negotiates with the remote server to determine the transfer
/// agent to use. During this process, git-lfs sends to the server all locally registered agent names in the Batch API
/// request, and the server replies with exactly one agent name in the response. Should "xet" be picked, git-lfs
/// delegates the uploading or downloading operation to Git-Xet through a sequential protocol.
///
/// For more details, see https://github.com/git-lfs/git-lfs/blob/main/docs/api/batch.md and
/// https://github.com/git-lfs/git-lfs/blob/main/docs/custom-transfers.md.
#[derive(Parser, Debug)]
#[clap(name = GIT_XET_PROGRAM, version = CURRENT_VERSION, propagate_version = true, verbatim_doc_comment)]
pub struct GitXetApp {
    #[clap(flatten)]
    overrides: CliOverrides,

    #[clap(subcommand)]
    command: Command,
}

impl GitXetApp {
    /// Parses process arguments, printing Clap help/version or usage errors as appropriate.
    pub fn parse_args() -> Self {
        Self::try_parse_args_from(std::env::args_os()).unwrap_or_else(|error| error.exit())
    }

    /// Parses arguments while preserving the original Git clone argument list.
    pub fn try_parse_args_from(args: impl IntoIterator<Item = OsString>) -> std::result::Result<Self, clap::Error> {
        let args: Vec<_> = args.into_iter().collect();
        let mut app = Self::from_arg_matches(&Self::command().try_get_matches_from(&args)?)?;
        if let Command::Xet(command) = &mut app.command {
            command.restore_clone_args(&args);
        }
        Ok(app)
    }

    pub fn run(self) -> Result<()> {
        self.command.run()
    }
}

impl Command {
    pub fn run(self) -> Result<()> {
        match self {
            Command::Install(args) => install_command(args),
            Command::Uninstall(args) => uninstall_command(args),
            Command::Transfer => tokio::runtime::Runtime::new()?.block_on(transfer_command()),
            Command::Track(args) => track_command(args),
            Command::Xet(command) => xet_command(command),
            #[cfg(feature = "git-xet-for-integration-test")]
            Command::RunAny(args) => run_any_command(args),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Command::Install(_) => "install",
            Command::Uninstall(_) => "uninstall",
            Command::Transfer => "transfer",
            Command::Track(_) => "track",
            Command::Xet(command) => command.name(),
            #[cfg(feature = "git-xet-for-integration-test")]
            Command::RunAny(_) => "runany",
        }
    }
}

fn install_command(args: InstallArg) -> Result<()> {
    if args.system as u8 + args.local as u8 > 1 {
        eprintln!("Error: at most one configuration location can be specified.");
        return Ok(());
    }

    if let Some(c) = args.concurrency
        && c == 0
    {
        eprintln!(r#"Error: "--concurrency" should be a number greater than 0."#);
        return Ok(());
    }

    if args.system {
        git_xet_v2::install::system()?;
        install::system(args.concurrency)?;
        println!("{} installed to system config!", GIT_XET_PROGRAM);
    } else if args.local {
        git_xet_v2::install::local()?;
        install::local(args.concurrency)?;
        println!("{} installed to local repository config!", GIT_XET_PROGRAM);
    } else {
        git_xet_v2::install::global()?;
        install::global(args.concurrency)?;
        println!("{} installed to global config!", GIT_XET_PROGRAM);
    }

    Ok(())
}

fn uninstall_command(args: UninstallArg) -> Result<()> {
    if args.all as u8 + args.system as u8 + args.local as u8 > 1 {
        eprintln!("Error: at most one configuration location can be specified.");
        return Ok(());
    }

    // Remove both the "xet" filter and the LFS transfer agent, even if the first fails; the filter's error is
    // reported first. A scope without git-xet's configuration is not an error.
    let (v2_ret, v1_ret, scope) = if args.system {
        (git_xet_v2::uninstall::system(), uninstall::system(), "system config")
    } else if args.local {
        (git_xet_v2::uninstall::local(), uninstall::local(), "local repository config")
    } else if args.all {
        (git_xet_v2::uninstall::all(), uninstall::all(), "all config")
    } else {
        (git_xet_v2::uninstall::global(), uninstall::global(), "global config")
    };
    v2_ret?;
    v1_ret?;
    println!("{GIT_XET_PROGRAM} uninstalled from {scope}!");

    Ok(())
}

async fn transfer_command() -> Result<()> {
    let mut agent = XetAgent::default();

    let input = std::io::stdin();
    let output = std::io::stdout();

    lfs_protocol_loop(input.lock(), output, &mut agent).await?;

    Ok(())
}

/// Runs a native command in a Xet repository, or the matching `git lfs` command in any other.
fn xet_command(command: git_xet_v2::Command) -> Result<()> {
    use git_xet_v2::Command as Xet;
    let is_lfs = || -> Result<bool> { Ok(repo_kind()? == RepoKind::Lfs) };
    match command {
        Xet::Fetch(args) if is_lfs()? => lfs::fetch(&args),
        Xet::Pull(args) if is_lfs()? => lfs::pull(&args),
        Xet::Checkout(args) if is_lfs()? => lfs::checkout(&args),
        // These commands create their own runtimes.
        command => Ok(command.run()?),
    }
}

fn track_command(args: TrackArg) -> Result<()> {
    match repo_kind()? {
        RepoKind::Lfs => lfs::track(&args.args_to_git_lfs_track),
        RepoKind::Xet => {
            let ignored = if args.args_to_git_lfs_track.is_empty() {
                ""
            } else {
                " The given patterns were ignored."
            };
            println!(
                "This repository stores large files with Xet, which needs no patterns: {GIT_XET_PROGRAM} stores files \
                 larger than {} MiB, and binary files larger than {} kB, with Xet automatically.{ignored}",
                TEXT_LIMIT >> 20,
                BINARY_LIMIT / 1000
            );
            Ok(())
        },
    }
}

/// How the repository containing the current directory stores its large files.
fn repo_kind() -> Result<RepoKind> {
    Ok(RepoKind::detect(&std::env::current_dir()?)?)
}

#[cfg(feature = "git-xet-for-integration-test")]
fn run_any_command(args: RunAnyArg) -> Result<()> {
    let mut cmd = std::process::Command::new(args.program);
    if let Some(args) = args.args {
        cmd.args(args);
    }
    let _ = cmd.status()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    // Clap checks the command definition at run time, and only for the subcommand being run. This checks the whole
    // tree, such as duplicate names from the flattened git_xet_v2 commands or duplicate flags, which compile fine.
    #[test]
    fn cli_definition_is_valid() {
        GitXetApp::command().debug_assert();
    }

    // Git receives clone's arguments unchanged, including an initial `--`, after any git-xet options.
    #[test]
    fn clone_keeps_raw_git_args() {
        for head in [
            &["git-xet", "clone"][..],
            &["git-xet", "-vv", "--log", "clone", "clone"],
        ] {
            for tail in [&["--", "-weird", "dir"][..], &["--depth", "1", "url", "dir"]] {
                let app = GitXetApp::try_parse_args_from(args(&[head, tail].concat())).unwrap();
                let Command::Xet(command) = app.command else {
                    panic!("expected clone")
                };
                assert_eq!(format!("{command:?}"), format!("Clone(CloneArgs {{ git_args: {:?} }})", args(tail)));
            }
        }
    }
}
