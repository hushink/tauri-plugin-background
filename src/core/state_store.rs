use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::service::ServiceId;

/// Requested lifecycle state persisted across application restarts.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum DesiredState {
    Running,
    Stopped,
}

/// Persistence for disabled ids and desired lifecycle states.
pub trait StatePersistence: Send + Sync + 'static {
    fn load(&self) -> Result<HashSet<ServiceId>, BackgroundError>;
    fn save(&self, disabled: &HashSet<ServiceId>) -> Result<(), BackgroundError>;

    /// Loads persisted desired states. Implementations that only support
    /// disabled ids can keep the default empty result.
    fn load_desired(&self) -> Result<HashMap<ServiceId, DesiredState>, BackgroundError> {
        Ok(HashMap::new())
    }

    /// Saves desired states. Implementations that only support disabled ids
    /// can keep the default no-op.
    fn save_desired(
        &self,
        desired: &HashMap<ServiceId, DesiredState>,
    ) -> Result<(), BackgroundError> {
        let _ = desired;
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PersistedState {
    disabled: Vec<ServiceId>,
    desired: Vec<DesiredRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DesiredRecord {
    id: ServiceId,
    state: DesiredState,
}

/// JSON file store using write-to-temp + rename.
#[derive(Debug, Clone)]
pub struct FileStateStore {
    path: PathBuf,
}

impl FileStateStore {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl FileStateStore {
    fn read_state(&self) -> Result<PersistedState, BackgroundError> {
        let content = match std::fs::read_to_string(&self.path) {
            Ok(content) => content,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(PersistedState::default());
            }
            Err(error) => {
                return Err(state_error(format!(
                    "failed to read state file '{}': {error}",
                    self.path.display()
                )));
            }
        };

        if content.trim().is_empty() {
            return Ok(PersistedState::default());
        }

        serde_json::from_str(&content).map_err(|error| {
            state_error(format!(
                "failed to parse state file '{}': {error}",
                self.path.display()
            ))
        })
    }

    fn write_state(&self, state: &PersistedState) -> Result<(), BackgroundError> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                state_error(format!(
                    "failed to create state directory '{}': {error}",
                    parent.display()
                ))
            })?;
        }

        let data = serde_json::to_vec_pretty(state)
            .map_err(|error| state_error(format!("failed to serialize state: {error}")))?;

        let temporary = self.path.with_extension("tmp");
        std::fs::write(&temporary, data).map_err(|error| {
            state_error(format!(
                "failed to write state file '{}': {error}",
                temporary.display()
            ))
        })?;

        if std::fs::rename(&temporary, &self.path).is_err() {
            let _ = std::fs::remove_file(&self.path);
            std::fs::rename(&temporary, &self.path).map_err(|error| {
                let _ = std::fs::remove_file(&temporary);
                state_error(format!(
                    "failed to replace state file '{}': {error}",
                    self.path.display()
                ))
            })?;
        }
        Ok(())
    }
}

impl StatePersistence for FileStateStore {
    fn load(&self) -> Result<HashSet<ServiceId>, BackgroundError> {
        Ok(self.read_state()?.disabled.into_iter().collect())
    }

    fn save(&self, disabled: &HashSet<ServiceId>) -> Result<(), BackgroundError> {
        let mut state = self.read_state()?;
        state.disabled = disabled.iter().cloned().collect();
        state.disabled.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        self.write_state(&state)
    }

    fn load_desired(&self) -> Result<HashMap<ServiceId, DesiredState>, BackgroundError> {
        Ok(self
            .read_state()?
            .desired
            .into_iter()
            .map(|record| (record.id, record.state))
            .collect())
    }

    fn save_desired(
        &self,
        desired: &HashMap<ServiceId, DesiredState>,
    ) -> Result<(), BackgroundError> {
        let mut state = self.read_state()?;
        state.desired = desired
            .iter()
            .map(|(id, state)| DesiredRecord {
                id: id.clone(),
                state: *state,
            })
            .collect();
        state
            .desired
            .sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        self.write_state(&state)
    }
}

fn state_error(message: String) -> BackgroundError {
    BackgroundError::new(ErrorCode::Internal, message)
}
