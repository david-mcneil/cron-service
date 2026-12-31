//! Writes logs to standard error without ever waiting for whoever reads them.
//!
//! A pipe whose reader has stopped makes every write to it wait. If the threads
//! that serve requests and deliver events wrote to it themselves, all of them
//! would soon be stuck. They only put lines in a queue here, and a thread of its
//! own writes them out. Once the queue is full, lines are dropped and counted.
//!
//! Nothing else in this program writes to standard error once logging has
//! started.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::io;
use std::panic::{self, PanicHookInfo};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{OnceLock, mpsc};
use std::thread;
use std::time::Duration;

use tracing_appender::non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::EnvFilter;

/// At some hundred bytes each, these take a few megabytes. They cover several
/// seconds at the highest load of a server.
const MOST_QUEUED_LINES: usize = 20_000;

/// How long the end of the process may wait for the last lines to be written.
const MAX_LAST_WRITE: Duration = Duration::from_secs(2);

/// The log belongs to the process and not to one server in it, and so do these.
static DROPPED: OnceLock<ErrorCounter> = OnceLock::new();
static REPORTED: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// One object for each line, for programs.
    Json,
    /// For people.
    Text,
}

/// Writes out what is in the queue when it is dropped, or gives up after
/// `MAX_LAST_WRITE`.
#[must_use]
pub struct Logs {
    writer: Option<WorkerGuard>,
}

impl Drop for Logs {
    fn drop(&mut self) {
        // If the queue is full, the library prints a message, which can wait for
        // a reader as well. The process must end all the same.
        let (writer, (ended, has_ended)) = (self.writer.take(), mpsc::channel::<()>());
        thread::spawn(move || {
            drop(writer);
            drop(ended);
        });
        #[expect(
            clippy::let_underscore_must_use,
            reason = "the process ends in any case"
        )]
        let _ = has_ended.recv_timeout(MAX_LAST_WRITE);
    }
}

/// Starts logging, also of panics. The variable `RUST_LOG` sets the level.
pub fn start(format: Format) -> Logs {
    let (queue, writer) = queue(io::stderr(), MOST_QUEUED_LINES);
    DROPPED.get_or_init(|| queue.error_counter());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(queue);
    match format {
        Format::Json => logs.json().init(),
        Format::Text => logs.init(),
    }
    panic::set_hook(Box::new(log_panic));
    Logs {
        writer: Some(writer),
    }
}

/// Without this, a panic is written to standard error directly. The task that
/// panicked could then wait there for ever, and nobody would notice that it has
/// ended.
fn log_panic(panic: &PanicHookInfo<'_>) {
    // Is empty unless the variable `RUST_BACKTRACE` asks for it.
    let backtrace = Backtrace::capture();
    let has_backtrace = backtrace.status() == BacktraceStatus::Captured;
    tracing::error!(
        reason = panic.payload_as_str(),
        location = panic.location().map(ToString::to_string),
        backtrace = has_backtrace.then(|| backtrace.to_string()),
        "a panic, which is a bug in this program"
    );
}

/// Lets lines wait until `output` takes them. If too many wait, new ones are
/// dropped, so that logging never holds up the server.
fn queue(output: impl io::Write + Send + 'static, most: usize) -> (NonBlocking, WorkerGuard) {
    NonBlockingBuilder::default()
        .lossy(true)
        .buffered_lines_limit(most)
        .finish(output)
}

/// How many lines were dropped since the last call.
pub(crate) fn newly_dropped() -> usize {
    let dropped = DROPPED.get().map_or(0, ErrorCounter::dropped_lines);
    dropped.saturating_sub(REPORTED.fetch_max(dropped, Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::mpsc;

    use super::*;

    /// Waits for the reader to go on before each write.
    struct Stalled {
        may_go_on: mpsc::Receiver<()>,
        written: mpsc::Sender<Vec<u8>>,
    }

    impl io::Write for Stalled {
        #[expect(clippy::let_underscore_must_use, reason = "the test may have ended")]
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let _ = self.may_go_on.recv();
            let _ = self.written.send(bytes.to_vec());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_stalled_reader_costs_lines_and_no_time() {
        let (go_on, may_go_on) = mpsc::channel();
        let (sender, written) = mpsc::channel();
        let output = Stalled {
            may_go_on,
            written: sender,
        };
        let (mut queue, _writer) = queue(output, 10);
        for _ in 0..100 {
            queue.write_all(b"x").unwrap();
        }
        // The thread may already have taken one line out of the queue.
        let dropped = queue.error_counter().dropped_lines();
        assert!((89..=90).contains(&dropped), "{dropped}");
        // The others are written once the reader goes on.
        drop(go_on);
        for _ in dropped..100 {
            written.recv().unwrap();
        }
    }
}
