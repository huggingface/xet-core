use git_extension_common::process_wrapping::{run_git_captured, run_git_captured_with_input_and_output};

use crate::app::Command::Transfer;
use crate::constants::{GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME, GIT_XET_PROGRAM};
use crate::errors::{GitXetError, Result};

#[derive(Default)]
pub(crate) enum ConfigLocation {
    System,
    #[default]
    Global,
    Local,
}

impl ConfigLocation {
    // The `git config` scope option. --local follows Git's repository selection for the current directory.
    pub(crate) fn profile(&self) -> &'static str {
        match self {
            ConfigLocation::System => "--system",
            ConfigLocation::Global => "--global",
            ConfigLocation::Local => "--local",
        }
    }
}

// Install git-xet in the system Git config.
pub fn system(concurrency: Option<u32>) -> Result<()> {
    install_impl(ConfigLocation::System, concurrency)
}

// Install git-xet in the global Git config.
pub fn global(concurrency: Option<u32>) -> Result<()> {
    install_impl(ConfigLocation::Global, concurrency)
}

// Install git-xet in the Git config of the repository Git selects for the current directory.
pub fn local(concurrency: Option<u32>) -> Result<()> {
    install_impl(ConfigLocation::Local, concurrency)
}

/// Returns true if the git-lfs CLI is available (e.g. `git lfs version` succeeds).
/// Used by install/uninstall tests to skip when git-lfs is not installed.
#[allow(dead_code)]
pub fn git_lfs_available() -> bool {
    let cwd = match std::env::current_dir() {
        Ok(c) => c,
        Err(_) => return false,
    };
    run_git_captured(&cwd, "lfs", ["version"]).is_ok()
}

// Set up the "xet" transfer agent under the name "lfs.customtransfer.xet" in
// the Git config specified by `location` with the below values
//     path = git-xet
//     args = transfer
//     concurrent = <according to value from `concurrency` (default true)>
//
// If `concurrency` is specified with a value greater than 1, set "lfs.concurrenttransfers" in the same
// Git config as above to this number.
fn install_impl(location: ConfigLocation, concurrency: Option<u32>) -> Result<()> {
    let wd = std::env::current_dir()?;
    let loc_profile = location.profile();

    let concurrent = if let Some(c) = concurrency {
        if c == 0 {
            return Err(GitXetError::config_error("concurrency can't be 0"));
        }
        if c == 1 {
            "false"
        } else {
            run_git_captured(&wd, "config", [loc_profile, "lfs.concurrenttransfers", &c.to_string()])?;
            "true"
        }
    } else {
        "true"
    };

    run_git_captured(
        &wd,
        "config",
        [
            loc_profile,
            &format!("lfs.customtransfer.{}.path", GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME),
            GIT_XET_PROGRAM,
        ],
    )?;

    run_git_captured(
        &wd,
        "config",
        [
            loc_profile,
            &format!("lfs.customtransfer.{}.args", GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME),
            Transfer.name(),
        ],
    )?;

    run_git_captured(
        &wd,
        "config",
        [
            loc_profile,
            &format!("lfs.customtransfer.{}.concurrent", GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME),
            concurrent,
        ],
    )?;

    // If git-lfs is not configured ("git config --get" exits with error code 1), run "git lfs install",
    // but ignoring errors in case users intend to install and configure manually:
    // - if git-xet is installed from brew, git-lfs should be installed automatically and this configures git-lfs;
    // - if git-xet is installed using the install.sh script, user may opt out of the automatic git-lfs installation.
    // "--skip-repo" keeps git-lfs from writing its hooks into the current repository: in a Xet repository, its
    // pre-push hook would take the place of the one that uploads Xet files. Git LFS repositories still get the
    // hooks from git-lfs commands such as "git lfs track" and "git lfs pull".
    if run_git_captured_with_input_and_output(&wd, "config", ["--get", "filter.lfs.process"])?
        .wait_with_output()
        .is_err()
        && run_git_captured(&wd, "lfs", ["install", "--skip-repo"]).is_err()
    {
        eprintln!("WARNING: git-lfs is not properly installed, please install git-lfs for {GIT_XET_PROGRAM} to work.");
    }

    Ok(())
}

#[cfg(test)]
pub mod tests {
    use std::io::{BufRead, BufReader, Cursor};
    use std::path::Path;

    use anyhow::Result;
    use git_extension_common::GitRepo;
    use git_extension_common::process_wrapping::{run_git_captured, run_git_captured_with_input_and_output};
    use git_extension_common::test_utils::TestRepo;
    use serial_test::serial;
    use xet_runtime::utils::CwdGuard;

    use super::{global, local};

    pub fn get_lfs_env(env_list: &[u8], key: &str) -> Result<Option<String>> {
        let reader = BufReader::new(Cursor::new(env_list));

        for line in reader.lines() {
            let mut line = line?;
            line.retain(|c| !c.is_whitespace());

            if let Some(value) = line.strip_prefix(&format!("{key}=")) {
                return Ok(Some(value.to_owned()));
            }
        }

        Ok(None)
    }

    pub fn git_lfs_available(repo_path: &Path) -> bool {
        run_git_captured(repo_path, "lfs", ["env"]).is_ok()
    }

    fn test_install_with_default_concurrency<F>(install_fn: F) -> Result<()>
    where
        F: FnOnce(Option<u32>) -> crate::errors::Result<()>,
    {
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install with default concurrency
        let _cwd = CwdGuard::set(test_repo.path())?;
        install_fn(None)?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is registered
        assert!(get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "xet" transfer agent has the desired concurrency
        let repo = GitRepo::open(test_repo.path())?;
        assert_eq!(repo.config()?.get_bool("lfs.customtransfer.xet.concurrent")?, true);
        assert_eq!(get_lfs_env(&env_list, "ConcurrentTransfers")?.unwrap(), "8");

        Ok(())
    }

    fn test_install_with_no_concurrency<F>(install_fn: F) -> Result<()>
    where
        F: FnOnce(Option<u32>) -> crate::errors::Result<()>,
    {
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install with concurrency disabled
        let _cwd = CwdGuard::set(test_repo.path())?;
        install_fn(Some(1))?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is registered
        assert!(get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "xet" transfer agent has the desired concurrency
        let repo = GitRepo::open(test_repo.path())?;
        assert_eq!(repo.config()?.get_bool("lfs.customtransfer.xet.concurrent")?, false);

        Ok(())
    }

    fn test_install_with_custom_concurrency<F>(install_fn: F) -> Result<()>
    where
        F: FnOnce(Option<u32>) -> crate::errors::Result<()>,
    {
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install with concurrency = 16
        let _cwd = CwdGuard::set(test_repo.path())?;
        install_fn(Some(16))?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is registered
        assert!(get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "xet" transfer agent has the desired concurrency
        let repo = GitRepo::open(test_repo.path())?;
        assert_eq!(repo.config()?.get_bool("lfs.customtransfer.xet.concurrent")?, true);
        assert_eq!(get_lfs_env(&env_list, "ConcurrentTransfers")?.unwrap(), "16");

        Ok(())
    }

    fn test_install_with_bad_concurrency<F>(install_fn: F) -> Result<()>
    where
        F: FnOnce(Option<u32>) -> crate::errors::Result<()>,
    {
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install with concurrency = 0
        let _cwd = CwdGuard::set(test_repo.path())?;
        let ret = install_fn(Some(0));

        assert!(ret.is_err());

        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_local_install_with_default_concurrency() -> Result<()> {
        if !super::git_lfs_available() {
            return Ok(());
        }
        test_install_with_default_concurrency(local)
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_local_install_with_no_concurrency() -> Result<()> {
        if !super::git_lfs_available() {
            return Ok(());
        }
        test_install_with_no_concurrency(local)
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_local_install_with_custom_concurrency() -> Result<()> {
        if !super::git_lfs_available() {
            return Ok(());
        }
        test_install_with_custom_concurrency(local)
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_local_install_with_bad_concurrency() -> Result<()> {
        test_install_with_bad_concurrency(local)
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_install_precedence() -> Result<()> {
        if !super::git_lfs_available() {
            return Ok(());
        }
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install local + global
        let _cwd = CwdGuard::set(test_repo.path())?;
        local(Some(16))?;
        global(Some(32))?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is registered
        assert!(get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "xet" transfer agent has the desired concurrency: the local config has precedence
        let repo = GitRepo::open(test_repo.path())?;
        assert_eq!(repo.config()?.get_bool("lfs.customtransfer.xet.concurrent")?, true);
        assert_eq!(get_lfs_env(&env_list, "ConcurrentTransfers")?.unwrap(), "16");

        Ok(())
    }

    // git-lfs's pre-push hook would take the place of the one that uploads Xet files.
    #[test]
    #[serial(env_var_write_read)]
    fn test_install_writes_no_hooks_into_the_current_repo() -> Result<()> {
        if !super::git_lfs_available() {
            return Ok(());
        }
        let test_repo = TestRepo::new("main")?;
        let _cwd = CwdGuard::set(test_repo.path())?;
        global(None)?;

        // git-lfs is configured, but the repository has no hooks.
        let (process, _err) =
            run_git_captured_with_input_and_output(test_repo.path(), "config", ["--get", "filter.lfs.process"])?
                .wait_with_output()?;
        assert_eq!(String::from_utf8(process)?.trim(), "git-lfs filter-process");
        assert!(!test_repo.path().join(".git/hooks/pre-push").exists());

        Ok(())
    }
}
