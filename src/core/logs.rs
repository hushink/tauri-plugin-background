use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{RecvTimeoutError, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::core::events::LogStream;
use crate::core::service::ServiceId;

const FILE_WRITER_QUEUE: usize = 4096;
const FILE_FLUSH_INTERVAL: Duration = Duration::from_millis(50);
const TAIL_BYTES_PER_LINE: u64 = 1024;
const MAX_TAIL_BYTES: u64 = 8 * 1024 * 1024;

/// Default rotation threshold for a per-service log file.
pub const DEFAULT_MAX_LOG_FILE_BYTES: u64 = 10_000_000;

/// One persisted log line.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceLog {
    pub id: ServiceId,
    pub stream: LogStream,
    pub line: String,
    /// Unix timestamp in milliseconds.
    ///
    /// [`LogBuffer`] keeps this strictly increasing per service: a line
    /// observed in the same millisecond as its predecessor (or after a
    /// wall-clock rollback) is advanced by one millisecond. This makes the
    /// exclusive `after` cursor lossless.
    #[cfg_attr(test, ts(type = "number"))]
    pub timestamp: u64,
}

struct Inner {
    entries: HashMap<ServiceId, VecDeque<ServiceLog>>,
    hydrated: HashSet<ServiceId>,
    suppressed: HashSet<ServiceId>,
    suppress_all: bool,
    /// Highest stored timestamp per service. Cursor pagination uses
    /// millisecond timestamps, so keeping them strictly increasing prevents
    /// same-millisecond lines (or a wall-clock rollback) from being skipped.
    last_timestamps: HashMap<ServiceId, u64>,
}

impl Inner {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            hydrated: HashSet::new(),
            suppressed: HashSet::new(),
            suppress_all: false,
            last_timestamps: HashMap::new(),
        }
    }
}

/// Bounded in-memory log history with optional append-only JSON-lines files.
///
/// Memory is capped per service. File writes are best-effort and offloaded to
/// a dedicated thread; if the file queue is full, the line is still retained in
/// memory but may not reach disk.
pub struct LogBuffer {
    capacity: usize,
    inner: Mutex<Inner>,
    file_tx: Option<SyncSender<ServiceLog>>,
    file_dir: Option<PathBuf>,
    #[cfg(test)]
    flush_count: Arc<AtomicUsize>,
}

impl LogBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner::new()),
            file_tx: None,
            file_dir: None,
            #[cfg(test)]
            flush_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Creates a buffer that also appends logs to `<dir>/<sanitized-id>.log`.
    pub fn with_file_dir(capacity: usize, dir: impl AsRef<Path>) -> std::io::Result<Self> {
        Self::with_file_options(capacity, dir, DEFAULT_MAX_LOG_FILE_BYTES)
    }

    /// Creates a file-backed buffer with a rotation threshold. `0` disables
    /// rotation.
    pub fn with_file_options(
        capacity: usize,
        dir: impl AsRef<Path>,
        max_file_bytes: u64,
    ) -> std::io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;

        let (file_tx, file_rx) = sync_channel::<ServiceLog>(FILE_WRITER_QUEUE);
        let writer_dir = dir.clone();
        #[cfg(test)]
        let flush_count = Arc::new(AtomicUsize::new(0));
        #[cfg(test)]
        let thread_flush_count = Some(flush_count.clone());
        #[cfg(not(test))]
        let thread_flush_count = None;
        std::thread::Builder::new()
            .name("background-log-writer".into())
            .spawn(move || {
                file_writer_loop(file_rx, writer_dir, max_file_bytes, thread_flush_count)
            })?;

        Ok(Self {
            capacity: capacity.max(1),
            inner: Mutex::new(Inner::new()),
            file_tx: Some(file_tx),
            file_dir: Some(dir),
            #[cfg(test)]
            flush_count,
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Records a log line and returns the timestamp that was stored.
    ///
    /// Timestamps are strictly increasing per service. A line observed in the
    /// same millisecond as the previous one (or after a wall-clock rollback) is
    /// advanced by one millisecond, so a timestamp cursor cannot silently skip
    /// lines that share a millisecond.
    pub fn record(&self, mut log: ServiceLog) -> u64 {
        {
            let mut inner = self.inner();
            let timestamp = match inner.last_timestamps.get(&log.id).copied() {
                Some(last) if log.timestamp <= last => last.saturating_add(1),
                Some(_) => log.timestamp,
                // Cursor zero means "from the beginning"; a stored zero
                // timestamp could never be returned by `get_since(0, ..)`.
                None if log.timestamp == 0 => 1,
                None => log.timestamp,
            };
            log.timestamp = timestamp;
            inner.last_timestamps.insert(log.id.clone(), log.timestamp);

            let queue = inner.entries.entry(log.id.clone()).or_default();
            if queue.len() >= self.capacity {
                queue.pop_front();
            }
            queue.push_back(log.clone());
        }

        let timestamp = log.timestamp;
        if let Some(file_tx) = &self.file_tx {
            match file_tx.try_send(log) {
                Ok(()) | Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {}
            }
        }
        timestamp
    }

    /// Returns retained lines oldest-first. `limit` selects the newest `N`.
    ///
    /// On the first query after opening a file-backed buffer, the tail of the
    /// service's log file (and its one backup) is loaded into memory.
    pub fn get(&self, id: &ServiceId, limit: Option<usize>) -> Vec<ServiceLog> {
        let mut inner = self.inner();
        self.hydrate(&mut inner, id);
        let Some(queue) = inner.entries.get(id) else {
            return Vec::new();
        };

        match limit {
            None => queue.iter().cloned().collect(),
            Some(limit) => {
                let skip = queue.len().saturating_sub(limit);
                queue.iter().skip(skip).cloned().collect()
            }
        }
    }

    /// Returns up to `limit` lines with `timestamp > after`, oldest-first so
    /// callers can advance a cursor without gaps.
    ///
    /// Stored timestamps are strictly increasing per service (see
    /// [`ServiceLog::timestamp`]), so advancing `after` to the last returned
    /// timestamp never skips lines that share a millisecond.
    pub fn get_since(&self, id: &ServiceId, after: u64, limit: Option<usize>) -> Vec<ServiceLog> {
        let mut inner = self.inner();
        self.hydrate(&mut inner, id);
        let Some(queue) = inner.entries.get(id) else {
            return Vec::new();
        };

        let iter = queue.iter().filter(|log| log.timestamp > after);
        match limit {
            None => iter.cloned().collect(),
            Some(limit) => iter.take(limit).cloned().collect(),
        }
    }

    pub fn len(&self, id: &ServiceId) -> usize {
        self.get(id, None).len()
    }

    pub fn is_empty(&self, id: &ServiceId) -> bool {
        self.len(id) == 0
    }

    /// Clears the in-memory history. Persisted files are left untouched and
    /// will not be reloaded for this process after a clear.
    pub fn clear(&self, id: &ServiceId) {
        let mut inner = self.inner();
        inner.entries.remove(id);
        inner.suppressed.insert(id.clone());
    }

    pub fn clear_all(&self) {
        let mut inner = self.inner();
        inner.entries.clear();
        inner.suppress_all = true;
    }

    fn hydrate(&self, inner: &mut Inner, id: &ServiceId) {
        if inner.entries.contains_key(id)
            || inner.suppress_all
            || inner.suppressed.contains(id)
            || !inner.hydrated.insert(id.clone())
        {
            return;
        }

        let Some(dir) = &self.file_dir else {
            return;
        };
        let mut loaded = load_history(dir, id, self.capacity);
        // Files written by older versions may contain duplicate millisecond
        // timestamps. Normalize on load so cursor pagination is lossless for
        // persisted history too.
        let mut previous = None;
        for entry in &mut loaded {
            if let Some(previous) = previous {
                if entry.timestamp <= previous {
                    entry.timestamp = previous.saturating_add(1);
                }
            } else if entry.timestamp == 0 {
                entry.timestamp = 1;
            }
            previous = Some(entry.timestamp);
        }
        if let Some(last) = loaded.back().map(|entry| entry.timestamp) {
            inner
                .last_timestamps
                .entry(id.clone())
                .and_modify(|current| *current = (*current).max(last))
                .or_insert(last);
        }
        if !loaded.is_empty() {
            inner.entries.insert(id.clone(), loaded);
        }
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct LogFile {
    writer: BufWriter<File>,
    bytes: u64,
}

fn file_writer_loop(
    rx: std::sync::mpsc::Receiver<ServiceLog>,
    dir: PathBuf,
    max_file_bytes: u64,
    flush_count: Option<Arc<AtomicUsize>>,
) {
    let mut writers: HashMap<ServiceId, LogFile> = HashMap::new();

    loop {
        match rx.recv_timeout(FILE_FLUSH_INTERVAL) {
            Ok(log) => {
                if write_log(&mut writers, &dir, &log, max_file_bytes).is_err() {
                    writers.remove(&log.id);
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                flush_writers(&mut writers, flush_count.as_ref());
            }
            Err(RecvTimeoutError::Disconnected) => {
                flush_writers(&mut writers, flush_count.as_ref());
                break;
            }
        }
    }
}

fn flush_writers(
    writers: &mut HashMap<ServiceId, LogFile>,
    flush_count: Option<&Arc<AtomicUsize>>,
) {
    for file in writers.values_mut() {
        let _ = file.writer.flush();
    }
    if let Some(flush_count) = flush_count {
        flush_count.fetch_add(1, Ordering::Relaxed);
    }
}

fn write_log(
    writers: &mut HashMap<ServiceId, LogFile>,
    dir: &Path,
    log: &ServiceLog,
    max_file_bytes: u64,
) -> std::io::Result<()> {
    if max_file_bytes > 0
        && writers
            .get(&log.id)
            .is_some_and(|file| file.bytes >= max_file_bytes)
    {
        if let Some(mut file) = writers.remove(&log.id) {
            let _ = file.writer.flush();
        }
        rotate_log(dir, &log.id)?;
    }

    if !writers.contains_key(&log.id) {
        writers.insert(log.id.clone(), open_log(dir, &log.id)?);
    }

    let mut line = serde_json::to_vec(log).map_err(std::io::Error::other)?;
    line.push(b'\n');

    let file = writers
        .get_mut(&log.id)
        .expect("log writer was just inserted");
    file.writer.write_all(&line)?;
    file.bytes = file.bytes.saturating_add(line.len() as u64);
    Ok(())
}

fn open_log(dir: &Path, id: &ServiceId) -> std::io::Result<LogFile> {
    let path = log_path(dir, id);
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let bytes = file.metadata()?.len();
    Ok(LogFile {
        writer: BufWriter::new(file),
        bytes,
    })
}

fn rotate_log(dir: &Path, id: &ServiceId) -> std::io::Result<()> {
    let current = log_path(dir, id);
    let backup = backup_log_path(dir, id);
    match std::fs::remove_file(&backup) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    match std::fs::rename(&current, &backup) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn load_history(dir: &Path, id: &ServiceId, capacity: usize) -> VecDeque<ServiceLog> {
    let mut loaded = VecDeque::new();
    for path in [backup_log_path(dir, id), log_path(dir, id)] {
        for log in read_tail(&path, id, capacity) {
            if loaded.len() >= capacity {
                loaded.pop_front();
            }
            loaded.push_back(log);
        }
    }
    loaded
}

fn read_tail(path: &Path, id: &ServiceId, max_lines: usize) -> Vec<ServiceLog> {
    let Ok(metadata) = std::fs::metadata(path) else {
        return Vec::new();
    };
    let len = metadata.len();
    if len == 0 {
        return Vec::new();
    }

    let requested = (max_lines as u64)
        .saturating_mul(TAIL_BYTES_PER_LINE)
        .min(MAX_TAIL_BYTES);
    let start = len.saturating_sub(requested);
    let mut begins_mid_line = false;
    if start > 0 {
        let Ok(mut file) = File::open(path) else {
            return Vec::new();
        };
        let mut previous = [0_u8; 1];
        if file.seek(SeekFrom::Start(start - 1)).is_err() || file.read_exact(&mut previous).is_err()
        {
            return Vec::new();
        }
        begins_mid_line = previous[0] != b'\n';
    }

    let Ok(mut file) = File::open(path) else {
        return Vec::new();
    };
    if file.seek(SeekFrom::Start(start)).is_err() {
        return Vec::new();
    }
    let mut buffer = Vec::with_capacity(requested as usize);
    if file.read_to_end(&mut buffer).is_err() {
        return Vec::new();
    }

    let text = String::from_utf8_lossy(&buffer);
    let mut lines: Vec<&str> = text.lines().collect();
    if begins_mid_line && !lines.is_empty() {
        lines.remove(0);
    }

    let mut parsed: Vec<ServiceLog> = lines
        .into_iter()
        .filter_map(|line| serde_json::from_str::<ServiceLog>(line).ok())
        .filter(|log| log.id == *id)
        .collect();
    if parsed.len() > max_lines {
        parsed.drain(0..parsed.len() - max_lines);
    }
    parsed
}

fn log_path(dir: &Path, id: &ServiceId) -> PathBuf {
    dir.join(format!("{}.log", log_file_stem(id.as_str())))
}

fn backup_log_path(dir: &Path, id: &ServiceId) -> PathBuf {
    dir.join(format!("{}.1.log", log_file_stem(id.as_str())))
}

fn log_file_stem(id: &str) -> String {
    let sanitized: String = id
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect();
    let mut name = if sanitized.is_empty() {
        "service".to_owned()
    } else {
        sanitized
    };
    // Two distinct ids can sanitize to the same name (`a/b` and `a_b`). Keep
    // the legacy name for safe ids and add a stable suffix only when the id
    // had to be rewritten.
    if name != id {
        use std::fmt::Write as _;
        let _ = write!(&mut name, "-{:016x}", stable_hash(id.as_bytes()));
    }
    name
}

/// Stable FNV-1a hash used to disambiguate rewritten log file names.
fn stable_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    fn temp_dir() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "tauri-plugin-background-writer-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn unsafe_ids_get_stable_distinct_file_stems() {
        assert_eq!(log_file_stem("svc"), "svc");
        assert_eq!(log_file_stem("svc-evil_1"), "svc-evil_1");

        let unsafe_stem = log_file_stem("svc/evil");
        assert!(unsafe_stem.starts_with("svc_evil-"), "{unsafe_stem}");
        assert_eq!(unsafe_stem, log_file_stem("svc/evil"));
        assert_ne!(unsafe_stem, log_file_stem("svc_evil"));
        assert_ne!(log_file_stem("a/b"), log_file_stem("a_b"));
        assert_ne!(log_file_stem("a/b"), log_file_stem("a?b"));
    }

    #[test]
    fn file_writer_batches_flushes_instead_of_flushing_every_line() {
        let dir = temp_dir();
        let buffer = LogBuffer::with_file_options(1_000, &dir, 0).unwrap();
        for index in 0..100_u64 {
            buffer.record(ServiceLog {
                id: ServiceId::new("svc"),
                stream: LogStream::Stdout,
                line: format!("line-{index}"),
                timestamp: index + 1,
            });
        }

        let path = dir.join("svc.log");
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let lines = std::fs::read_to_string(&path)
                .map(|content| content.lines().count())
                .unwrap_or(0);
            if lines >= 100 {
                break;
            }
            assert!(Instant::now() < deadline, "log file was not flushed");
            std::thread::sleep(Duration::from_millis(10));
        }

        let flushes = buffer.flush_count.load(Ordering::SeqCst);
        assert!(
            flushes < 100,
            "expected batched flushes, got {flushes} for 100 lines"
        );

        drop(buffer);
        let _ = std::fs::remove_dir_all(dir);
    }
}
