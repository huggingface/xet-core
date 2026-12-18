//! A progress line on stderr, redrawn in place like git-lfs's, for the clean filter and the transfer commands.
//!
//! The line is shown only when stderr is a terminal, so scripts and logs see no change. It is first drawn
//! after one redraw interval, so work that ends sooner prints nothing. As in Git and git-lfs, work that
//! completes leaves its final line on screen with `, done.`; work that fails erases it, so the error follows
//! on a clean line.
use std::collections::VecDeque;
use std::io::{IsTerminal, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use xet_runtime::utils::output_bytes;

const REDRAW_INTERVAL: Duration = Duration::from_millis(200);
/// How far back the speed is measured.
const SPEED_WINDOW: Duration = Duration::from_secs(3);

/// Reads the completed bytes from elsewhere, such as a download session's own progress.
pub(crate) type BytesSource = Box<dyn Fn() -> u64 + Send + Sync>;

/// Sizes of the whole work, when known up front.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Total {
    /// `None` when the work has no meaningful file count, such as uploading data blocks.
    pub(crate) files: Option<u64>,
    pub(crate) bytes: u64,
}

/// A progress line that redraws until [`Progress::finish`] or until dropped, which counts as a failure.
pub(crate) struct Progress {
    shared: Arc<Shared>,
    drawer: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Running,
    Done,
    Failed,
}

struct Shared {
    label: &'static str,
    total: Option<Total>,
    files: AtomicU64,
    bytes: AtomicU64,
    bytes_source: Option<BytesSource>,
    state: Mutex<State>,
    wake: Condvar,
}

impl Shared {
    fn bytes(&self) -> u64 {
        match &self.bytes_source {
            Some(source) => source(),
            None => self.bytes.load(Ordering::Relaxed),
        }
    }
}

impl Progress {
    /// Starts a line labeled `label`. With `bytes_source`, completed bytes are read from it rather than
    /// counted with [`Self::add_bytes`].
    pub(crate) fn start(label: &'static str, total: Option<Total>, bytes_source: Option<BytesSource>) -> Self {
        let shared = Arc::new(Shared {
            label,
            total,
            files: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            bytes_source,
            state: Mutex::new(State::Running),
            wake: Condvar::new(),
        });
        let drawer = std::io::stderr().is_terminal().then(|| {
            let shared = shared.clone();
            std::thread::spawn(move || draw(&shared))
        });
        Self {
            shared,
            drawer: Mutex::new(drawer),
        }
    }

    pub(crate) fn add_bytes(&self, bytes: u64) {
        self.shared.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn add_file(&self) {
        self.shared.files.fetch_add(1, Ordering::Relaxed);
    }

    /// Marks the work complete: a line already on screen is redrawn with the final counts and `, done.`
    /// and kept. Later calls do nothing.
    pub(crate) fn finish(&self) {
        self.stop(State::Done);
    }

    fn stop(&self, end: State) {
        let Some(drawer) = self.drawer.lock().ok().and_then(|mut drawer| drawer.take()) else {
            return;
        };
        if let Ok(mut state) = self.shared.state.lock() {
            *state = end;
        }
        self.shared.wake.notify_one();
        let _ = drawer.join();
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        self.stop(State::Failed);
    }
}

/// Redraws the line until the progress stops, then keeps it with `, done.` or erases it. A line never drawn
/// stays undrawn.
fn draw(shared: &Shared) {
    let mut speed = Speed::default();
    let mut drawn = 0;
    let Ok(mut state) = shared.state.lock() else {
        return;
    };
    loop {
        let Ok((guard, _)) = shared.wake.wait_timeout(state, REDRAW_INTERVAL) else {
            return;
        };
        state = guard;
        let bytes = shared.bytes();
        let rate = speed.update(Instant::now(), bytes);
        let text = line(shared.label, shared.total, shared.files.load(Ordering::Relaxed), bytes, rate);
        match *state {
            State::Running => drawn = redraw(&text, drawn),
            State::Done if drawn > 0 => {
                redraw(&format!("{text}, done.\n"), drawn);
                return;
            },
            State::Done => return,
            State::Failed => {
                if drawn > 0 {
                    redraw("", drawn);
                }
                return;
            },
        }
    }
}

/// Writes `text` over a line of `drawn` characters, padding with spaces rather than using terminal escapes,
/// as git-lfs does. An empty `text` erases the line and returns the cursor to its start; a `text` ending in a
/// newline is padded before it. Returns the drawn length.
fn redraw(text: &str, drawn: usize) -> usize {
    let (text, newline) = match text.strip_suffix('\n') {
        Some(text) => (text, "\n"),
        None => (text, ""),
    };
    let len = text.chars().count();
    let pad = drawn.saturating_sub(len);
    let end = if text.is_empty() { "\r" } else { newline };
    let mut stderr = std::io::stderr().lock();
    let _ = write!(stderr, "\r{text}{:pad$}{end}", "");
    let _ = stderr.flush();
    len
}

/// The progress text, as `Label: 45% (3/7), 1.20 GiB | 25.00 MiB/s` when the total is known and
/// `Label: 3 files, 1.20 GiB | 25.00 MiB/s` when it isn't.
fn line(label: &str, total: Option<Total>, files: u64, bytes: u64, rate: Option<u64>) -> String {
    let speed = rate.map(|rate| format!(" | {}/s", output_bytes(rate))).unwrap_or_default();
    let Some(total) = total else {
        let unit = if files == 1 { "file" } else { "files" };
        return format!("{label}: {files} {unit}, {}{speed}", output_bytes(bytes));
    };
    let percent = match (total.bytes, total.files) {
        (0, Some(0) | None) => 100,
        (0, Some(total_files)) => files.min(total_files) * 100 / total_files,
        (total_bytes, _) => (bytes.min(total_bytes) as u128 * 100 / total_bytes as u128) as u64,
    };
    let count = total
        .files
        .map(|total_files| format!(" ({files}/{total_files})"))
        .unwrap_or_default();
    format!("{label}: {percent}%{count}, {}{speed}", output_bytes(bytes))
}

/// Bytes per second over the last [`SPEED_WINDOW`].
#[derive(Default)]
struct Speed {
    samples: VecDeque<(Instant, u64)>,
}

impl Speed {
    /// Records `bytes` completed at `now`; `None` until two samples are far enough apart to measure.
    fn update(&mut self, now: Instant, bytes: u64) -> Option<u64> {
        self.samples.push_back((now, bytes));
        while self.samples.len() > 2 && now.duration_since(self.samples[1].0) >= SPEED_WINDOW {
            self.samples.pop_front();
        }
        let (start, start_bytes) = *self.samples.front()?;
        let elapsed = now.duration_since(start).as_secs_f64();
        (elapsed > 0.0).then(|| (bytes.saturating_sub(start_bytes) as f64 / elapsed) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_known_and_unknown_totals() {
        let total = Total {
            files: Some(7),
            bytes: 2_097_152,
        };
        assert_eq!(
            line("Downloading Xet files", Some(total), 3, 1_048_576, Some(524_288)),
            "Downloading Xet files: 50% (3/7), 1 MiB | 512 KiB/s"
        );
        let blocks = Total {
            files: None,
            bytes: 4096,
        };
        assert_eq!(line("Uploading Xet data", Some(blocks), 0, 1024, None), "Uploading Xet data: 25%, 1 KiB");
        assert_eq!(line("Staging Xet files", None, 1, 500, None), "Staging Xet files: 1 file, 500 bytes");
        assert_eq!(line("Staging Xet files", None, 2, 0, Some(0)), "Staging Xet files: 2 files, 0 bytes | 0 bytes/s");
    }

    #[test]
    fn percent_handles_empty_and_overshooting_totals() {
        let files_only = Total {
            files: Some(4),
            bytes: 0,
        };
        assert_eq!(line("L", Some(files_only), 1, 0, None), "L: 25% (1/4), 0 bytes");
        let empty = Total {
            files: Some(0),
            bytes: 0,
        };
        assert_eq!(line("L", Some(empty), 0, 0, None), "L: 100% (0/0), 0 bytes");
        let total = Total { files: None, bytes: 10 };
        assert_eq!(line("L", Some(total), 0, 20, None), "L: 100%, 20 bytes");
    }

    #[test]
    fn speed_covers_the_recent_window() {
        let start = Instant::now();
        let mut speed = Speed::default();
        assert_eq!(speed.update(start, 0), None);
        assert_eq!(speed.update(start + Duration::from_secs(1), 1000), Some(1000));
        // Samples older than the window are dropped, so a stall shows as a falling speed.
        assert_eq!(speed.update(start + Duration::from_secs(4), 4000), Some(1000));
        assert_eq!(speed.update(start + Duration::from_secs(8), 4000), Some(0));
    }
}
