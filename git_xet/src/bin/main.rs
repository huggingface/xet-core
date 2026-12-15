use std::process::ExitCode;

use git_xet::app::GitXetApp;

fn main() -> ExitCode {
    let app = GitXetApp::parse_args();
    match app.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("git-xet: {error}");
            ExitCode::FAILURE
        },
    }
}
