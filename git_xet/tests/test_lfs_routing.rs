use std::fs;
use std::path::Path;
use std::process::Output;

use anyhow::Result;
use git_extension_common::process_wrapping::run_git_captured;
use git_extension_common::test_utils::TestRepo;
use serial_test::serial;

fn git_xet(dir: &Path, args: &[&str]) -> Result<Output> {
    Ok(std::process::Command::new(env!("CARGO_BIN_EXE_git-xet"))
        .current_dir(dir)
        .args(args)
        .output()?)
}

fn repo_with_attributes(content: &str) -> Result<TestRepo> {
    let repo = TestRepo::new("main")?;
    fs::write(repo.path().join(".gitattributes"), content)?;
    run_git_captured(repo.path(), "add", [".gitattributes"])?;
    run_git_captured(repo.path(), "commit", ["-q", "-m", "attributes"])?;
    Ok(repo)
}

fn git_lfs_available(dir: &Path) -> bool {
    run_git_captured(dir, "lfs", ["version"]).is_ok()
}

#[test]
#[serial(env_var_write_read)]
fn track_explains_that_xet_repositories_need_no_patterns() -> Result<()> {
    let content = "* filter=xet -text\n.gitattributes filter=\n";
    let repo = repo_with_attributes(content)?;
    let output = git_xet(repo.path(), &["track", "*.bin"])?;
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout)?;
    assert!(stdout.contains("needs no patterns"), "{stdout}");
    assert!(stdout.contains("The given patterns were ignored."), "{stdout}");
    assert_eq!(fs::read_to_string(repo.path().join(".gitattributes"))?, content);
    Ok(())
}

#[test]
#[serial(env_var_write_read)]
fn track_runs_git_lfs_in_repositories_without_the_xet_filter() -> Result<()> {
    let repo = TestRepo::new("main")?;
    if !git_lfs_available(repo.path()) {
        return Ok(());
    }
    let output = git_xet(repo.path(), &["track", "*.bin"])?;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(fs::read_to_string(repo.path().join(".gitattributes"))?.contains("*.bin filter=lfs"));
    Ok(())
}

#[test]
#[serial(env_var_write_read)]
fn lfs_repositories_run_git_lfs() -> Result<()> {
    let remote = repo_with_attributes("*.bin filter=lfs diff=lfs merge=lfs -text\n")?;
    if !git_lfs_available(remote.path()) {
        return Ok(());
    }
    let repo = TestRepo::clone_from(&remote)?;

    let output = git_xet(repo.path(), &["track", "*.dat"])?;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(fs::read_to_string(repo.path().join(".gitattributes"))?.contains("*.dat filter=lfs"));

    // --force only applies to Xet repositories and is ignored.
    for args in [
        &["fetch"][..],
        &["fetch", "origin", "HEAD"],
        &["pull", "--force"],
        &["pull", "origin"],
        &["checkout", "--force"],
        &["checkout", "a.bin"],
    ] {
        let output = git_xet(repo.path(), args)?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{args:?}: {stderr}");
        // The native commands report the Xet files they handled.
        assert!(!stderr.contains("Xet files"), "{args:?}: {stderr}");
    }
    Ok(())
}

#[test]
#[serial(env_var_write_read)]
fn the_xet_filter_wins_over_lfs() -> Result<()> {
    let repo = repo_with_attributes("*.bin filter=lfs\n* filter=xet\n")?;
    let output = git_xet(repo.path(), &["track", "*.dat"])?;
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout)?.contains("needs no patterns"));
    Ok(())
}
