use anyhow::{Context, Result};
use detector::CandidateEvent;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use tracing::info;

/// Appends [`CandidateEvent`]s as newline-delimited JSON to a single file.
///
/// The file is opened in append mode so that restarts never overwrite prior
/// events. Each [`write`] call flushes immediately, ensuring no data is lost
/// on an unexpected shutdown.
pub struct EventSink {
    path: String,
    file: File,
}

impl EventSink {
    /// Open (or create) the log file at `path`, creating parent directories
    /// as needed.
    pub fn new(path: &str) -> Result<Self> {
        if let Some(parent) = Path::new(path).parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create log directory: {}", parent.display()))?;
        }

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("failed to open event log: {path}"))?;

        info!(path, "event sink opened");
        Ok(Self {
            path: path.to_string(),
            file,
        })
    }

    /// Serialize `event` as JSON and append it as a single line, then flush.
    pub fn write(&mut self, event: &CandidateEvent) -> Result<()> {
        let mut line = serde_json::to_string(event).context("failed to serialize event")?;
        line.push('\n');

        self.file
            .write_all(line.as_bytes())
            .with_context(|| format!("failed to write to event log: {}", self.path))?;

        self.file
            .flush()
            .with_context(|| format!("failed to flush event log: {}", self.path))?;

        Ok(())
    }
}
