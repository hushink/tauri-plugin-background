use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::core::service::ServiceId;
use crate::core::state::{HealthStatus, ServicePhase, ServiceSnapshot};

/// Environment variable injected into managed child processes when a shared
/// registry is active. Clients can use it to locate the registry file.
pub const SHARED_REGISTRY_ENV: &str = "BACKGROUND_SERVICE_REGISTRY";
pub const SHARED_REGISTRY_VERSION: u32 = 1;

/// Declarative sharing contract attached to a service.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareConfig {
    /// Alias used in the registry. Defaults to the service id.
    #[serde(default)]
    pub name: Option<String>,
    /// Protocol hint, e.g. `http`, `grpc`, `tcp`, `unix`.
    pub protocol: String,
    /// Stable endpoint other processes connect to.
    pub endpoint: String,
    #[serde(default)]
    #[cfg_attr(test, ts(type = "unknown"))]
    pub metadata: Option<serde_json::Value>,
}

impl ShareConfig {
    pub fn alias(&self, default_id: &ServiceId) -> String {
        self.name.clone().unwrap_or_else(|| default_id.to_string())
    }
}

/// One discoverable service entry.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedServiceEndpoint {
    pub service_id: ServiceId,
    /// Registry key/alias.
    pub name: String,
    pub protocol: String,
    pub endpoint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "unknown"))]
    pub metadata: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(test, ts(type = "number | null"))]
    pub pid: Option<u32>,
    pub phase: ServicePhase,
    pub health: HealthStatus,
    /// Unix timestamp in milliseconds.
    #[cfg_attr(test, ts(type = "number"))]
    pub updated_at: u64,
}

/// JSON document written by the owning supervisor.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedRegistrySnapshot {
    pub version: u32,
    pub owner_pid: u32,
    /// Heartbeat timestamp in milliseconds.
    #[cfg_attr(test, ts(type = "number"))]
    pub updated_at: u64,
    pub services: BTreeMap<String, SharedServiceEndpoint>,
}

impl SharedRegistrySnapshot {
    pub fn empty() -> Self {
        Self {
            version: SHARED_REGISTRY_VERSION,
            owner_pid: std::process::id(),
            updated_at: now_ms(),
            services: BTreeMap::new(),
        }
    }

    /// True when the owner heartbeat is older than `max_age_ms`.
    pub fn is_stale(&self, now_ms: u64, max_age_ms: u64) -> bool {
        now_ms.saturating_sub(self.updated_at) > max_age_ms
    }
}

/// Cross-process registry writer. Entries are written atomically; a heartbeat
/// refreshes `updatedAt` so clients can detect a dead owner.
///
/// The in-memory snapshot is the source of truth. Commands only wake the
/// writer; even if the wake-up channel is full, the next heartbeat persists the
/// latest snapshot.
pub struct SharedRegistry {
    path: PathBuf,
    snapshot: Arc<Mutex<SharedRegistrySnapshot>>,
    tx: SyncSender<()>,
}

impl SharedRegistry {
    pub fn new(path: impl Into<PathBuf>, heartbeat: Duration) -> io::Result<Self> {
        let path = path.into();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }

        let heartbeat = heartbeat.max(Duration::from_millis(10));
        let lock = OwnerLock::acquire(&owner_lock_path(&path), heartbeat)?;
        let snapshot = Arc::new(Mutex::new(SharedRegistrySnapshot::empty()));
        write_snapshot_file(&path, &snapshot.lock().unwrap())?;

        let (tx, rx) = sync_channel::<()>(256);
        let thread_snapshot = snapshot.clone();
        let thread_path = path.clone();
        std::thread::Builder::new()
            .name("background-shared-registry".into())
            .spawn(move || {
                registry_loop(rx, thread_path, thread_snapshot, heartbeat, Some(lock))
            })?;

        Ok(Self { path, snapshot, tx })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn snapshot(&self) -> SharedRegistrySnapshot {
        self.lock().clone()
    }

    pub fn resolve(&self, name: &str) -> Option<SharedServiceEndpoint> {
        self.lock().services.get(name).cloned()
    }

    pub fn publish(&self, share: &ShareConfig, snapshot: &ServiceSnapshot) {
        let name = share.alias(&snapshot.meta.id);
        let endpoint = SharedServiceEndpoint {
            service_id: snapshot.meta.id.clone(),
            name: name.clone(),
            protocol: share.protocol.clone(),
            endpoint: share.endpoint.clone(),
            metadata: share.metadata.clone(),
            pid: snapshot.pid,
            phase: snapshot.phase,
            health: snapshot.health,
            updated_at: now_ms(),
        };
        self.upsert(endpoint);
    }

    pub fn upsert(&self, endpoint: SharedServiceEndpoint) {
        {
            let mut guard = self.lock();
            apply_upsert(&mut guard.services, endpoint);
            guard.updated_at = now_ms();
        }
        let _ = self.tx.try_send(());
    }

    pub fn remove(&self, name: &str) {
        {
            let mut guard = self.lock();
            guard.services.remove(name);
            guard.updated_at = now_ms();
        }
        let _ = self.tx.try_send(());
    }

    /// Removes every alias published by one service (reload/remove cleanup).
    pub fn remove_service(&self, id: &ServiceId) {
        {
            let mut guard = self.lock();
            guard
                .services
                .retain(|_, existing| existing.service_id != *id);
            guard.updated_at = now_ms();
        }
        let _ = self.tx.try_send(());
    }

    /// Clears all entries, used during graceful shutdown.
    pub fn clear(&self) {
        {
            let mut guard = self.lock();
            guard.services.clear();
            guard.updated_at = now_ms();
        }
        let _ = self.tx.try_send(());
    }

    fn lock(&self) -> MutexGuard<'_, SharedRegistrySnapshot> {
        self.snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Reads the registry produced by a supervisor process.
pub fn read_shared_registry(path: impl AsRef<Path>) -> io::Result<SharedRegistrySnapshot> {
    let content = std::fs::read_to_string(path)?;
    let snapshot: SharedRegistrySnapshot =
        serde_json::from_str(&content).map_err(io::Error::other)?;
    if snapshot.version != SHARED_REGISTRY_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported shared registry version {} (expected {})",
                snapshot.version, SHARED_REGISTRY_VERSION
            ),
        ));
    }
    Ok(snapshot)
}

/// Resolves one alias from the registry file.
pub fn resolve_shared_service(
    path: impl AsRef<Path>,
    name: &str,
) -> io::Result<Option<SharedServiceEndpoint>> {
    Ok(read_shared_registry(path)?.services.remove(name))
}

fn registry_loop(
    rx: std::sync::mpsc::Receiver<()>,
    path: PathBuf,
    snapshot: Arc<Mutex<SharedRegistrySnapshot>>,
    heartbeat: Duration,
    lock: Option<OwnerLock>,
) {
    loop {
        match rx.recv_timeout(heartbeat) {
            Ok(()) | Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                let snapshot = {
                    let mut guard = snapshot
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    guard.services.clear();
                    guard.updated_at = now_ms();
                    guard.clone()
                };
                let _ = write_snapshot_file(&path, &snapshot);
                drop(lock);
                break;
            }
        }

        if let Some(lock) = &lock {
            lock.refresh();
        }
        let snapshot = {
            let mut guard = snapshot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.updated_at = now_ms();
            guard.clone()
        };
        let _ = write_snapshot_file(&path, &snapshot);
    }
}

fn owner_lock_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "background-services.json".into());
    path.with_file_name(format!("{file_name}.lock"))
}

/// Exclusive owner lease for one registry file.
///
/// The lock is a sibling file created with `create_new`; its mtime is refreshed
/// by the writer thread. A crashed owner leaves the file behind, and the next
/// process removes it once it has been stale for `max(3 * heartbeat, 1s)`.
struct OwnerLock {
    path: PathBuf,
    file: Option<std::fs::File>,
    token: String,
}

impl OwnerLock {
    fn acquire(path: &Path, heartbeat: Duration) -> io::Result<Self> {
        let stale_after = heartbeat.saturating_mul(3).max(Duration::from_secs(1));
        let token = format!("{}:{}", std::process::id(), fastrand::u64(..));

        for _ in 0..2 {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }

            match options.open(path) {
                Ok(mut file) => {
                    writeln!(file, "{token}")?;
                    file.sync_all()?;
                    return Ok(Self {
                        path: path.to_path_buf(),
                        file: Some(file),
                        token,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    let stale = std::fs::metadata(path)
                        .and_then(|metadata| metadata.modified())
                        .map(|modified| {
                            SystemTime::now()
                                .duration_since(modified)
                                .unwrap_or_default()
                                > stale_after
                        })
                        .unwrap_or(false);
                    if stale {
                        match std::fs::remove_file(path) {
                            Ok(()) => continue,
                            Err(remove_error) if remove_error.kind() == io::ErrorKind::NotFound => {
                                continue;
                            }
                            Err(remove_error) => return Err(remove_error),
                        }
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!(
                            "shared registry '{}' is owned by another live process",
                            path.display()
                        ),
                    ));
                }
                Err(error) => return Err(error),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "shared registry '{}' is owned by another live process",
                path.display()
            ),
        ))
    }

    fn refresh(&self) {
        if let Some(file) = &self.file {
            let _ = file.set_modified(SystemTime::now());
        }
    }
}

impl Drop for OwnerLock {
    fn drop(&mut self) {
        let owned = std::fs::read_to_string(&self.path)
            .map(|content| content.trim() == self.token)
            .unwrap_or(false);
        drop(self.file.take());
        if owned {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn apply_upsert(
    services: &mut BTreeMap<String, SharedServiceEndpoint>,
    endpoint: SharedServiceEndpoint,
) {
    services.retain(|_, existing| existing.service_id != endpoint.service_id);
    services.insert(endpoint.name.clone(), endpoint);
}

fn write_snapshot_file(path: &Path, snapshot: &SharedRegistrySnapshot) -> io::Result<()> {
    let data = serde_json::to_vec_pretty(snapshot).map_err(io::Error::other)?;
    write_atomic(path, &data)
}

fn write_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("background-services.json");
    let temporary = path.with_file_name(format!("{file_name}.{}.tmp", std::process::id()));

    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temporary)?;
    file.write_all(data)?;
    file.sync_all()?;

    if std::fs::rename(&temporary, path).is_err() {
        let _ = std::fs::remove_file(path);
        if let Err(error) = std::fs::rename(&temporary, path) {
            let _ = std::fs::remove_file(&temporary);
            return Err(error);
        }
    }
    Ok(())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn temp_path(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "tauri-plugin-background-registry-unit-{}-{name}-{nonce}.json",
            std::process::id()
        ))
    }

    fn endpoint(name: &str) -> SharedServiceEndpoint {
        SharedServiceEndpoint {
            service_id: ServiceId::new("svc"),
            name: name.into(),
            protocol: "http".into(),
            endpoint: "http://127.0.0.1:1".into(),
            metadata: None,
            pid: Some(1),
            phase: ServicePhase::Running,
            health: HealthStatus::Healthy,
            updated_at: 1,
        }
    }

    #[test]
    fn heartbeat_persists_the_latest_snapshot_without_a_command() {
        let path = temp_path("heartbeat");
        let snapshot = Arc::new(Mutex::new(SharedRegistrySnapshot::empty()));
        snapshot
            .lock()
            .unwrap()
            .services
            .insert("model".into(), endpoint("model"));

        let (tx, rx) = sync_channel::<()>(4);
        let thread_snapshot = snapshot.clone();
        let thread_path = path.clone();
        let thread = std::thread::spawn(move || {
            registry_loop(
                rx,
                thread_path,
                thread_snapshot,
                Duration::from_millis(20),
                None,
            )
        });

        // The writer must converge on the shared snapshot even when no command
        // reaches its queue.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(written) = read_shared_registry(&path)
                && written.services.contains_key("model")
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "heartbeat did not persist the latest snapshot"
            );
            std::thread::sleep(Duration::from_millis(10));
        }

        drop(tx);
        thread.join().unwrap();
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn read_rejects_unknown_registry_versions() {
        let path = temp_path("version");
        let mut value = serde_json::to_value(SharedRegistrySnapshot::empty()).unwrap();
        value["version"] = serde_json::json!(999);
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();

        let error = read_shared_registry(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);

        let _ = std::fs::remove_file(path);
    }

    fn owner_lock_path_for_test(path: &Path) -> PathBuf {
        let file_name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "background-services.json".into());
        path.with_file_name(format!("{file_name}.lock"))
    }

    #[test]
    fn a_second_live_registry_is_rejected() {
        let path = temp_path("owner");
        let first = SharedRegistry::new(&path, Duration::from_millis(20)).unwrap();

        let error = SharedRegistry::new(&path, Duration::from_millis(20))
            .err()
            .expect("a second live registry must be rejected");
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);

        drop(first);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            match SharedRegistry::new(&path, Duration::from_millis(20)) {
                Ok(registry) => {
                    drop(registry);
                    break;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the owner lock was not released"
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(owner_lock_path_for_test(&path));
    }

    #[test]
    fn a_stale_owner_lock_is_recovered() {
        let path = temp_path("stale-owner");
        let lock_path = owner_lock_path_for_test(&path);
        let lock = std::fs::File::create(&lock_path).unwrap();
        lock.set_modified(SystemTime::now() - Duration::from_secs(10))
            .unwrap();
        drop(lock);

        let registry = SharedRegistry::new(&path, Duration::from_millis(20)).unwrap();
        let modified = std::fs::metadata(&lock_path).unwrap().modified().unwrap();
        assert!(
            modified.elapsed().unwrap_or_default() < Duration::from_secs(5),
            "the stale owner lock should be replaced by a fresh one"
        );

        drop(registry);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(lock_path);
    }
}
