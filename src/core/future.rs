use std::future::Future;
use std::pin::Pin;

/// Boxed, sendable future used by object-safe async traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
