use std::marker::PhantomData;

use serde::de::DeserializeOwned;

use crate::core::error::{BackgroundError, ErrorCode};
use crate::core::service::ServiceId;
use crate::core::spec::ServiceSpec;

/// Creates a [`ServiceSpec`] from a registered kind plus JSON config.
pub trait ServiceFactory: Send + Sync + 'static {
    fn kind(&self) -> &'static str;

    /// Dynamic `create` is denied unless a factory explicitly opts in.
    fn allows_dynamic_create(&self) -> bool {
        false
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError>;
}

/// Typed wrapper around a factory closure.
pub struct TypedFactory<C, F> {
    kind: &'static str,
    dynamic: bool,
    create: F,
    _marker: PhantomData<fn() -> C>,
}

impl<C, F> TypedFactory<C, F>
where
    C: DeserializeOwned + 'static,
    F: Fn(ServiceId, C) -> Result<ServiceSpec, BackgroundError> + Send + Sync + 'static,
{
    pub fn new(kind: &'static str, create: F) -> Self {
        Self {
            kind,
            dynamic: false,
            create,
            _marker: PhantomData,
        }
    }

    pub fn dynamic(mut self) -> Self {
        self.dynamic = true;
        self
    }
}

impl<C, F> ServiceFactory for TypedFactory<C, F>
where
    C: DeserializeOwned + 'static,
    F: Fn(ServiceId, C) -> Result<ServiceSpec, BackgroundError> + Send + Sync + 'static,
{
    fn kind(&self) -> &'static str {
        self.kind
    }

    fn allows_dynamic_create(&self) -> bool {
        self.dynamic
    }

    fn create(
        &self,
        id: ServiceId,
        config: serde_json::Value,
    ) -> Result<ServiceSpec, BackgroundError> {
        let config: C = serde_json::from_value(config).map_err(|error| {
            BackgroundError::new(ErrorCode::InvalidConfig, error.to_string())
                .with_service_id(id.clone())
        })?;

        let spec = (self.create)(id.clone(), config)?;
        if spec.service.meta().id != id {
            return Err(BackgroundError::new(
                ErrorCode::InvalidConfig,
                "factory returned a service with a mismatched id",
            )
            .with_service_id(id));
        }

        Ok(spec)
    }
}
