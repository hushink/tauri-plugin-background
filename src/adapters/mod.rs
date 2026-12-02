//! Optional concrete service adapters.

#[cfg(feature = "task")]
pub mod task;

#[cfg(feature = "process")]
pub mod process;

#[cfg(feature = "http")]
pub mod http;

#[cfg(feature = "observe")]
pub mod observe;

#[cfg(feature = "grpc-client")]
pub mod grpc_client;

#[cfg(feature = "websocket-client")]
pub mod websocket_client;

#[cfg(feature = "task")]
pub use task::*;

#[cfg(feature = "process")]
pub use process::*;

#[cfg(feature = "http")]
pub use http::*;

#[cfg(feature = "observe")]
pub use observe::*;

#[cfg(feature = "grpc-client")]
pub use grpc_client::*;

#[cfg(feature = "websocket-client")]
pub use websocket_client::*;
