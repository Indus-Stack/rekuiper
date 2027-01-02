//! # rekuiper-core
//!
//! Core stream processing runtime primitives, data models, persistent KV
//! stores, reliability queues, and lifecycle managers for
//! [rekuiper](https://rekuiper.indramqtt.com).
//!
//! ## Architecture
//!
//! - [`runtime`]: High-throughput [`StreamBus`], predicate pushdown
//!   ([`BusPredicate`]), backpressure admission, and rule metrics counters.
//! - [`model`]: [`StreamRecord`], copy-on-write [`SharedMap`], rule/stream/table
//!   definitions, and declarative manifests.
//! - [`manager`]: Cancellation-safe lifecycle managers ([`RuleManager`],
//!   [`StreamManager`], [`TableManager`], [`SchemaManager`], [`PluginManager`]).
//! - [`kv`]: [`KvStore`] abstraction with [`MemKvStore`] and WAL-backed
//!   [`SqliteKvStore`].
//! - [`reliability`]: Durable at-least-once outbox queues, deduplication
//!   ledgers, and retry scheduling.
//! - [`contracts`]: Delivery guarantee contracts and connector qualification levels.
//! - [`catalog`]: Built-in connector and function catalog descriptors.
//! - [`wasm`]: Sandboxed WebAssembly UDF runtime ([`WasmPluginRegistry`], [`WasmModule`]).
//! - [`resources`]: Bounded/lossy queue primitives and [`BufferFullPolicy`].
//!
//! ## Example
//!
//! ```rust
//! use rekuiper_core::{StreamBus, StreamRecord};
//! use serde_json::json;
//! use std::collections::HashMap;
//!
//! # #[tokio::main]
//! # async fn main() {
//! let bus = StreamBus::new();
//! let mut rx = bus.subscribe("sensors");
//!
//! let mut fields = HashMap::new();
//! fields.insert("device".to_string(), json!("pump-01"));
//! fields.insert("temp".to_string(), json!(72.5));
//!
//! let delivered = bus.publish("sensors", StreamRecord::new(fields)).unwrap();
//! assert_eq!(delivered, 1);
//!
//! let record = rx.recv().await.expect("record delivered");
//! assert_eq!(record.data.get("temp"), Some(&json!(72.5)));
//! # }
//! ```

pub mod catalog;
pub mod contracts;
pub mod kv;
pub mod manager;
pub mod model;
pub mod plugin;
pub mod reliability;
pub mod resources;
pub mod runtime;
pub mod testing;
pub mod wasm;

pub use contracts::*;
pub use kv::*;
pub use manager::*;
pub use model::*;
pub use plugin::*;
pub use runtime::*;
pub use wasm::*;
