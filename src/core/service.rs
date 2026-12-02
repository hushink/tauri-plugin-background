use std::fmt;
use std::ops::Deref;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::events::EventSink;
use crate::core::running::RunningService;
use crate::core::typed::{ServiceKey, TypedServiceRegistry};

/// Stable identifier for one managed service instance.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ServiceId(String);

impl Serialize for ServiceId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ServiceId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self)
    }
}

impl ServiceId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_inner(self) -> String {
        self.0
    }
}

impl From<&str> for ServiceId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for ServiceId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl Deref for ServiceId {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.as_str()
    }
}

impl AsRef<str> for ServiceId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for ServiceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Human-facing metadata for one managed service.
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "guest-js/src/bindings/"))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceMeta {
    pub id: ServiceId,
    pub name: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub tags: Vec<String>,
}

impl ServiceMeta {
    pub fn new(id: impl Into<ServiceId>, name: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            kind: kind.into(),
            description: None,
            tags: Vec::new(),
        }
    }
}

/// Per-service context passed to backend operations and checks.
#[derive(Clone)]
pub struct ServiceContext {
    pub id: ServiceId,
    pub meta: ServiceMeta,
    pub events: Arc<dyn EventSink>,
    /// Shared registry path exposed to adapters (for child process env vars).
    pub shared_registry_path: Option<PathBuf>,
    /// In-process typed value registry owned by the manager.
    pub typed_registry: Option<Arc<TypedServiceRegistry>>,
    /// Generation used to reject values published by a cancelled/superseded
    /// start attempt.
    pub typed_generation: u64,
}

impl ServiceContext {
    pub fn new(meta: ServiceMeta, events: Arc<dyn EventSink>) -> Self {
        let id = meta.id.clone();
        Self {
            id,
            meta,
            events,
            shared_registry_path: None,
            typed_registry: None,
            typed_generation: 0,
        }
    }

    pub fn with_shared_registry_path(mut self, path: Option<PathBuf>) -> Self {
        self.shared_registry_path = path;
        self
    }

    pub fn with_typed_registry(
        mut self,
        registry: Arc<TypedServiceRegistry>,
        generation: u64,
    ) -> Self {
        self.typed_registry = Some(registry);
        self.typed_generation = generation;
        self
    }

    /// Publishes a typed client/handle for this service. The value becomes
    /// retrievable through the same [`ServiceKey`] and is automatically removed
    /// when the service stops, fails, restarts, or is removed.
    pub fn provide<T>(&self, key: &ServiceKey<T>, value: Arc<T>) -> Result<(), BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        if key.id_str() != self.id.as_str() {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                format!(
                    "typed service key '{}' does not match service '{}'",
                    key.id_str(),
                    self.id
                ),
            )
            .with_service_id(self.id.clone()));
        }
        self.provide_service(value)
    }

    /// Publishes a typed value for this service without a compile-time key.
    /// Useful for adapters configured at runtime; retrieve it with a matching
    /// [`ServiceKey`] or `TypedServiceRegistry::get_ready_by_id`.
    pub fn provide_service<T>(&self, value: Arc<T>) -> Result<(), BackgroundError>
    where
        T: Send + Sync + 'static,
    {
        let Some(registry) = &self.typed_registry else {
            return Err(BackgroundError::new(
                ErrorCode::Internal,
                "typed service registry is not attached to this service context",
            )
            .with_service_id(self.id.clone()));
        };
        if registry.provide_for_id(&self.id, self.typed_generation, value) {
            Ok(())
        } else {
            Err(BackgroundError::new(
                ErrorCode::NotReady,
                "service start attempt is no longer active",
            )
            .with_service_id(self.id.clone()))
        }
    }
}

/// A reusable service definition. `start` must be cancellation-safe.
#[async_trait]
pub trait Service: Send + Sync + 'static {
    fn meta(&self) -> &ServiceMeta;

    async fn start(&self, ctx: &ServiceContext)
    -> Result<Box<dyn RunningService>, BackgroundError>;
}
