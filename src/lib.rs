//! Background service supervisor plugin for Tauri 2.

pub mod adapters;
pub mod core;

#[cfg(feature = "control")]
pub mod control_plane;

#[cfg(any(
    feature = "task",
    feature = "process",
    feature = "http",
    feature = "observe",
    feature = "grpc-client",
    feature = "websocket-client"
))]
pub use self::adapters::*;
pub use self::core::*;

mod plugin;
pub use plugin::*;
