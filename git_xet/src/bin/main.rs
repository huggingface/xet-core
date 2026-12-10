use std::process::ExitCode;

use git_xet::app::XetAgentApp;

fn main() -> ExitCode {
    let app = XetAgentApp::parse_args();
    match app.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("git-xet: {error}");
            ExitCode::FAILURE
        },
    }
}
