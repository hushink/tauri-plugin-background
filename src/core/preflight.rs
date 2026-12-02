use std::future::Future;

use crate::core::error::BackgroundError;
use crate::core::future::BoxFuture;
use crate::core::service::ServiceContext;

/// A composable check executed before every start attempt.
pub trait PreflightCheck: Send + Sync + 'static {
    fn name(&self) -> &str;

    fn check<'a>(&'a self, ctx: &'a ServiceContext) -> BoxFuture<'a, Result<(), BackgroundError>>;
}

/// Closure-backed preflight check.
pub struct FnPreflightCheck<F> {
    name: String,
    check: F,
}

impl<F> FnPreflightCheck<F> {
    pub fn new(name: impl Into<String>, check: F) -> Self {
        Self {
            name: name.into(),
            check,
        }
    }
}

impl<F, Fut> PreflightCheck for FnPreflightCheck<F>
where
    F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BackgroundError>> + Send + 'static,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn check<'a>(&'a self, ctx: &'a ServiceContext) -> BoxFuture<'a, Result<(), BackgroundError>> {
        let ctx = ctx.clone();
        Box::pin((self.check)(ctx))
    }
}

pub fn preflight_fn<F, Fut>(name: impl Into<String>, check: F) -> FnPreflightCheck<F>
where
    F: Fn(ServiceContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BackgroundError>> + Send + 'static,
{
    FnPreflightCheck::new(name, check)
}
