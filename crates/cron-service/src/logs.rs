//! Writes logs to standard error without ever waiting for whoever reads them.
//!
//! A pipe whose reader has stopped makes every write to it wait. If the threads
//! that serve requests and deliver events wrote to it themselves, all of them
//! would soon be stuck. They only put lines in a queue here, and a thread of its
//! own writes them out. Once the queue is full, lines are dropped and counted.

use std::io;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use tracing_appender::non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::EnvFilter;

/// At some hundred bytes each, these take a few megabytes. They cover several
/// seconds at the highest load of a server.
const MOST_QUEUED_LINES: usize = 20_000;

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

/// Writes out what is in the queue when it is dropped, for about a second at
/// most.
#[must_use]
pub struct Logs {
    _writer: WorkerGuard,
}

/// Starts logging. The variable `RUST_LOG` sets the level.
pub fn start(format: Format) -> Logs {
    let (queue, writer) = queue(io::stderr(), MOST_QUEUED_LINES);
    let _ = DROPPED.set(queue.error_counter());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(queue);
    match format {
        Format::Json => logs.json().init(),
        Format::Text => logs.init(),
    }
    Logs { _writer: writer }
}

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
