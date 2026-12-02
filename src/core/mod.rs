//! Tauri-independent core for the background service supervisor.
//!
//! This module must not depend on `tauri`.

pub mod config;
pub mod control;
pub mod discovery;
pub mod error;
pub mod events;
pub mod factory;
pub mod future;
pub mod health;
pub mod history;
pub mod lifecycle;
pub mod logs;
pub mod manager;
pub mod metrics;
pub mod policy;
pub mod preflight;
pub mod redact;
pub mod running;
pub mod service;
pub mod spec;
pub mod state;
pub mod state_store;
pub(crate) mod supervisor;
pub mod typed;

pub use config::*;
pub use control::*;
pub use discovery::*;
pub use error::*;
pub use events::*;
pub use factory::*;
pub use future::*;
pub use health::*;
pub use history::*;
pub use lifecycle::*;
pub use logs::*;
pub use manager::*;
pub use metrics::*;
pub use policy::*;
pub use preflight::*;
pub use redact::*;
pub use running::*;
pub use service::*;
pub use spec::*;
pub use state::*;
pub use state_store::*;
pub use typed::*;
