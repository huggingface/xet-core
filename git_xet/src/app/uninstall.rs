use git_extension_common::process_wrapping::run_git_captured;

use super::install::ConfigLocation;
use crate::constants::GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME;
use crate::errors::Result;

// Remove git-xet registration from the system Git config.
pub fn system() -> Result<()> {
    uninstall_impl(ConfigLocation::System)
}

// Remove git-xet registration from the global Git config.
pub fn global() -> Result<()> {
    uninstall_impl(ConfigLocation::Global)
}

// Remove git-xet registration from the Git config of the repository Git selects for the current directory.
pub fn local() -> Result<()> {
    uninstall_impl(ConfigLocation::Local)
}

// Remove git-xet registration from all Git config locations.
pub fn all() -> Result<()> {
    system()?;
    global()?;
    local()
}

// Remove "lfs.customtransfer.xet" entirely from the Git config specified by `location`.
// Remove "lfs.concurrenttransfers" from the same Git config as above.
// Ignore errors if git-xet is not installed at the specified config.
fn uninstall_impl(location: ConfigLocation) -> Result<()> {
    let wd = std::env::current_dir()?;
    let loc_profile = location.profile();

    let _ = run_git_captured(
        &wd,
        "config",
        [
            loc_profile,
            "--remove-section",
            &format!("lfs.customtransfer.{}", GIT_LFS_CUSTOM_TRANSFER_AGENT_NAME),
        ],
    );

    let _ = run_git_captured(&wd, "config", [loc_profile, "--unset", "lfs.concurrenttransfers"]);

    Ok(())
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use git_extension_common::process_wrapping::run_git_captured_with_input_and_output;
    use git_extension_common::test_utils::TestRepo;
    use serial_test::serial;
    use xet_runtime::utils::CwdGuard;

    use super::{all, local};
    use crate::app::install;
    use crate::app::install::tests::{get_lfs_env, git_lfs_available};

    #[test]
    #[serial(env_var_write_read)]
    fn test_uninstall_local() -> Result<()> {
        if !install::git_lfs_available() {
            return Ok(());
        }
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install with custom concurrency
        let _cwd = CwdGuard::set(test_repo.path())?;
        install::local(Some(16))?;

        // uninstall
        local()?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is unregistered
        assert!(!get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(!get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "lfs.concurrenttransfers" is reset to default
        assert_eq!(get_lfs_env(&env_list, "ConcurrentTransfers")?.unwrap(), "8");

        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_uninstall_ignores_error_even_if_not_installed() -> Result<()> {
        let test_repo = TestRepo::new("main")?;

        let _cwd = CwdGuard::set(test_repo.path())?;
        local()?;

        Ok(())
    }

    #[test]
    #[serial(env_var_write_read)]
    fn test_uninstall_all() -> Result<()> {
        if !install::git_lfs_available() {
            return Ok(());
        }
        // set up repo
        let test_repo = TestRepo::new("main")?;
        if !git_lfs_available(test_repo.path()) {
            return Ok(());
        }

        // install local + global
        let _cwd_guard = CwdGuard::set(test_repo.path())?;
        install::local(Some(16))?;
        install::global(Some(32))?;

        // uninstall all
        all()?;

        let git_lfs_env = run_git_captured_with_input_and_output(test_repo.path(), "lfs", &["env"])?;
        let (env_list, _err) = git_lfs_env.wait_with_output()?;

        // test the "xet" transfer agent is unregistered
        assert!(!get_lfs_env(&env_list, "UploadTransfers")?.unwrap().contains("xet"));
        assert!(!get_lfs_env(&env_list, "DownloadTransfers")?.unwrap().contains("xet"));

        // test the "lfs.concurrenttransfers" is reset to default
        assert_eq!(get_lfs_env(&env_list, "ConcurrentTransfers")?.unwrap(), "8");

        Ok(())
    }
}
