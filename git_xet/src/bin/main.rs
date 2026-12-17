use std::process::ExitCode;

use git_xet::app::GitXetApp;
use git_xet_v2::GIT_XET_PROGRAM;

fn main() -> ExitCode {
    let app = GitXetApp::parse_args();
    match app.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{GIT_XET_PROGRAM}: {error}");
            ExitCode::FAILURE
        },
    }
}
