//! What the code under test logs.

use crate::lock;
use std::io;
use std::sync::{Arc, Mutex};
use tokio::runtime::{Handle, RuntimeFlavor};
use tracing::subscriber::DefaultGuard;
use tracing::Level;

/// Everything logged while this value lives, at the most detailed level.
///
/// Only the current thread is heard, which is the whole test under
/// `#[tokio::test]`.
pub struct Logs {
    text: Arc<Mutex<Vec<u8>>>,
    _guard: DefaultGuard,
}

impl Logs {
    /// Start listening.
    ///
    /// # Panics
    ///
    /// In a multi-threaded runtime, where a part of the logs would be missed
    /// without a sign.
    pub fn capture() -> Self {
        if let Ok(handle) = Handle::try_current() {
            assert_eq!(
                handle.runtime_flavor(),
                RuntimeFlavor::CurrentThread,
                "logs are captured on one thread only"
            );
        }
        let text = Arc::new(Mutex::new(Vec::new()));
        let sink = text.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(Level::TRACE)
            .with_ansi(false)
            .with_writer(move || Sink(sink.clone()))
            .finish();
        Self {
            text,
            _guard: tracing::subscriber::set_default(subscriber),
        }
    }

    /// The log so far.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&lock(&self.text)).into_owned()
    }
}

struct Sink(Arc<Mutex<Vec<u8>>>);

impl io::Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        lock(&self.0).extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spawned_tasks_are_heard_at_every_level() {
        let logs = Logs::capture();
        tokio::spawn(async { tracing::trace!(number = 7, "from a task") })
            .await
            .unwrap();
        let text = logs.text();
        assert!(
            text.contains("from a task") && text.contains("number=7"),
            "{text}"
        );
    }
}
