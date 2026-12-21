//! Optional bounded raw-sample capture. See module tests for the contract.

use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::thread::JoinHandle;

pub(crate) const RAW_PATH_ENV: &str = "EPICO_RAW_TELEMETRY_PATH";
pub(crate) const RAW_QUEUE_ENV: &str = "EPICO_RAW_TELEMETRY_QUEUE";
pub(crate) const RAW_MAX_BYTES_ENV: &str = "EPICO_RAW_TELEMETRY_MAX_BYTES";
const DEFAULT_QUEUE: usize = 1_024;
const DEFAULT_MAX_BYTES: u64 = 1_073_741_824;
pub(crate) const MAX_RECORD_BYTES: usize = 1_048_576;

struct BudgetWriter<W> {
    inner: W,
    written: u64,
    limit: u64,
}

impl<W: Write> BudgetWriter<W> {
    fn new(inner: W, limit: u64) -> Self {
        Self { inner, written: 0, limit }
    }

    fn write_record(&mut self, record: &[u8]) -> std::io::Result<()> {
        let record_bytes = u64::try_from(record.len())
            .ok()
            .and_then(|length| length.checked_add(1))
            .ok_or_else(|| std::io::Error::other("raw record size overflow"))?;
        let next = self.written.checked_add(record_bytes)
            .ok_or_else(|| std::io::Error::other("raw capture size overflow"))?;
        if next > self.limit {
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("raw telemetry limit of {} bytes reached", self.limit),
            ));
        }
        self.inner.write_all(record)?;
        self.inner.write_all(b"\n")?;
        self.written = next;
        Ok(())
    }
}

pub(crate) struct RawCapture {
    sender: Option<SyncSender<Vec<u8>>>,
    writer: Option<JoinHandle<std::io::Result<()>>>,
    pub(crate) path: PathBuf,
    pub(crate) queue_capacity: usize,
    pub(crate) max_bytes: u64,
}

impl std::fmt::Debug for RawCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawCapture").field("path", &self.path).finish()
    }
}

impl RawCapture {
    pub(crate) fn from_env(run_dir: &Path) -> std::io::Result<Option<Self>> {
        let Some(configured) = std::env::var_os(RAW_PATH_ENV) else {
            return Ok(None);
        };
        let configured = PathBuf::from(configured);
        let path = if configured.is_absolute() { configured } else { run_dir.join(configured) };
        let queue = parse_positive_env(RAW_QUEUE_ENV, DEFAULT_QUEUE as u64)? as usize;
        let max_bytes = parse_positive_env(RAW_MAX_BYTES_ENV, DEFAULT_MAX_BYTES)?;
        Self::start(&path, queue, max_bytes).map(Some)
    }

    pub(crate) fn start(path: &Path, queue: usize, max_bytes: u64) -> std::io::Result<Self> {
        if queue == 0 || max_bytes == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "raw queue and byte limit must be positive",
            ));
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create_new(true).write(true).open(path)?;
        let (sender, receiver) = mpsc::sync_channel::<Vec<u8>>(queue);
        let writer = std::thread::Builder::new()
            .name("epico-raw-telemetry".into())
            .spawn(move || {
                let mut output = BudgetWriter::new(BufWriter::new(file), max_bytes);
                while let Ok(record) = receiver.recv() {
                    output.write_record(&record)?;
                }
                output.inner.flush()?;
                output.inner.get_ref().sync_data()?;
                Ok(())
            })?;
        Ok(Self {
            sender: Some(sender),
            writer: Some(writer),
            path: path.to_path_buf(),
            queue_capacity: queue,
            max_bytes,
        })
    }

    /// Non-blocking by contract: a full bounded queue is a fatal capture
    /// failure rather than hidden pipeline backpressure or silent sample loss.
    pub(crate) fn try_record(&mut self, record: Vec<u8>) -> std::io::Result<()> {
        if record.len() > MAX_RECORD_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "raw telemetry record is {} bytes; maximum is {}",
                    record.len(),
                    MAX_RECORD_BYTES,
                ),
            ));
        }
        match self.sender.as_ref().expect("capture already finished").try_send(record) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "raw telemetry writer queue is full",
            )),
            Err(TrySendError::Disconnected(_)) => Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "raw telemetry writer stopped",
            )),
        }
    }

    pub(crate) fn finish(&mut self) -> std::io::Result<()> {
        self.sender.take();
        match self.writer.take() {
            Some(writer) => writer.join().map_err(|_| {
                std::io::Error::other("raw telemetry writer panicked")
            })?,
            None => Ok(()),
        }
    }
}

impl Drop for RawCapture {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}

fn parse_positive_env(name: &str, default: u64) -> std::io::Result<u64> {
    let Some(value) = std::env::var_os(name) else { return Ok(default) };
    let value = value.to_string_lossy();
    let parsed = value.parse::<u64>().map_err(|_| std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("{name} must be a positive integer, got {value:?}"),
    ))?;
    if parsed == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{name} must be positive"),
        ));
    }
    Ok(parsed)
}
