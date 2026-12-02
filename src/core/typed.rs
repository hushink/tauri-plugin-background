use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::core::service::ServiceId;

/// Compile-time key binding one service id to one value type.
///
/// ```ignore
/// static YOLO: ServiceKey<YoloClient> = ServiceKey::new("yolo-service");
/// ```
#[derive(Clone, Copy)]
pub struct ServiceKey<T> {
    id: &'static str,
    _marker: PhantomData<fn() -> T>,
}

impl<T> ServiceKey<T> {
    pub const fn new(id: &'static str) -> Self {
        Self {
            id,
            _marker: PhantomData,
        }
    }

    pub fn id_str(&self) -> &'static str {
        self.id
    }

    pub fn id(&self) -> ServiceId {
        ServiceId::new(self.id)
    }
}

impl<T> fmt::Debug for ServiceKey<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServiceKey")
            .field("id", &self.id)
            .finish()
    }
}

#[derive(Default)]
struct Inner {
    values: HashMap<(ServiceId, TypeId), Arc<dyn Any + Send + Sync>>,
    generations: HashMap<ServiceId, u64>,
    ready: HashSet<ServiceId>,
}

/// Result of a type-only command lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TypedServiceLookupError {
    NotFound,
    Ambiguous(usize),
}

impl fmt::Display for TypedServiceLookupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => {
                formatter.write_str("no running service published a value of the requested type")
            }
            Self::Ambiguous(count) => write!(
                formatter,
                "{count} running services published values of the requested type; use a ServiceKey"
            ),
        }
    }
}

impl std::error::Error for TypedServiceLookupError {}

/// In-process, typestate-safe registry for values published by running
/// services. Entries are scoped to a start generation and removed when the
/// service leaves the running state.
#[derive(Default)]
pub struct TypedServiceRegistry {
    inner: RwLock<Inner>,
}

impl TypedServiceRegistry {
    pub fn begin_generation(&self, id: &ServiceId) -> u64 {
        let mut inner = self.write();
        inner.values.retain(|(service_id, _), _| service_id != id);
        inner.ready.remove(id);
        let next = inner
            .generations
            .get(id)
            .copied()
            .unwrap_or_default()
            .saturating_add(1);
        inner.generations.insert(id.clone(), next);
        next
    }

    /// Publishes a value for the current generation. Returns `false` when the
    /// generation is stale (for example a cancelled start completing late).
    pub fn provide<T>(&self, key: &ServiceKey<T>, generation: u64, value: Arc<T>) -> bool
    where
        T: Send + Sync + 'static,
    {
        self.provide_for_id(&key.id(), generation, value)
    }

    /// Publishes a value for a service without a compile-time key. Adapters
    /// that are configured at runtime use this; lookups can still use a
    /// matching [`ServiceKey`] or [`Self::get_ready_by_id`].
    pub fn provide_for_id<T>(&self, id: &ServiceId, generation: u64, value: Arc<T>) -> bool
    where
        T: Send + Sync + 'static,
    {
        let mut inner = self.write();
        if inner.generations.get(id).copied() != Some(generation) {
            return false;
        }
        inner.values.insert(
            (id.clone(), TypeId::of::<T>()),
            value as Arc<dyn Any + Send + Sync>,
        );
        true
    }

    /// Marks whether values for a service are ready to be consumed. The
    /// supervisor sets this when the service reaches `running`.
    pub fn mark_ready(&self, id: &ServiceId, ready: bool) {
        let mut inner = self.write();
        if ready {
            inner.ready.insert(id.clone());
        } else {
            inner.ready.remove(id);
        }
    }

    pub fn get<T>(&self, key: &ServiceKey<T>) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.get_by_id(&key.id())
    }

    /// Looks up a value published by a service id, without a compile-time key.
    pub fn get_by_id<T>(&self, id: &ServiceId) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        let any = self
            .read()
            .values
            .get(&(id.clone(), TypeId::of::<T>()))?
            .clone();
        any.downcast::<T>().ok()
    }

    /// Returns a value only after the publishing service reached `running`.
    pub fn get_ready<T>(&self, key: &ServiceKey<T>) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.get_ready_by_id(&key.id())
    }

    /// Ready-scoped lookup by service id for runtime-configured adapters.
    pub fn get_ready_by_id<T>(&self, id: &ServiceId) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        let inner = self.read();
        if !inner.ready.contains(id) {
            return None;
        }
        inner
            .values
            .get(&(id.clone(), TypeId::of::<T>()))?
            .clone()
            .downcast::<T>()
            .ok()
    }

    /// Type-only lookup used by command extractors. Fails if zero or multiple
    /// ready services published the same type.
    pub fn unique_ready<T>(&self) -> Result<Arc<T>, TypedServiceLookupError>
    where
        T: Send + Sync + 'static,
    {
        let inner = self.read();
        let type_id = TypeId::of::<T>();
        let mut value = None;
        let mut count = 0;
        for ((id, entry_type), any) in &inner.values {
            if *entry_type == type_id && inner.ready.contains(id) {
                count += 1;
                if let Ok(typed) = any.clone().downcast::<T>() {
                    value = Some(typed);
                }
            }
        }
        match count {
            0 => Err(TypedServiceLookupError::NotFound),
            1 => value.ok_or(TypedServiceLookupError::NotFound),
            count => Err(TypedServiceLookupError::Ambiguous(count)),
        }
    }

    /// Removes all values for a service and advances its generation so late
    /// providers cannot repopulate stale entries.
    pub fn remove_service(&self, id: &ServiceId) {
        let mut inner = self.write();
        inner.values.retain(|(service_id, _), _| service_id != id);
        inner.ready.remove(id);
        let next = inner
            .generations
            .get(id)
            .copied()
            .unwrap_or_default()
            .saturating_add(1);
        inner.generations.insert(id.clone(), next);
    }

    pub fn clear(&self) {
        let mut inner = self.write();
        inner.values.clear();
        inner.generations.clear();
        inner.ready.clear();
    }

    pub fn len(&self) -> usize {
        self.read().values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
