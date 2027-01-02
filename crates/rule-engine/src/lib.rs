//! # rule-engine
//!
//! Umbrella library and daemon binary for [rekuiper](https://rekuiper.indramqtt.com),
//! a high-performance edge stream processing engine and streaming SQL rule
//! engine written in Rust.
//!
//! ## Re-exported Modules
//!
//! - [`core`] (`rekuiper_core`): [`core::StreamBus`], [`core::StreamRecord`],
//!   KV storage, reliability queues, and rule/stream managers.
//! - [`sql`] (`rekuiper_sql`): [`sql::Parser`], [`sql::Evaluator`], static
//!   validator, and typed query planner.
//! - Daemon primitives re-exported at the crate root from `kuiperd`
//!   ([`run_daemon`], [`scaffold_config`], [`Args`], [`Commands`]).
//!
//! ## Installation
//!
//! ```toml
//! [dependencies]
//! rule-engine = "2027.1.1"
//! ```
//!
//! ## Embedding the Streaming SQL Parser
//!
//! ```rust
//! use rule_engine::sql::Parser;
//!
//! # fn main() -> anyhow::Result<()> {
//! let sql = "SELECT temperature * 1.8 + 32 AS temp_f FROM sensor WHERE temperature > 20";
//! let mut parser = Parser::new(sql);
//! let stmt = parser.parse_select()?;
//! assert_eq!(stmt.from, "sensor");
//! # Ok(())
//! # }
//! ```

pub use kuiperd::*;
pub use rekuiper_core as core;
pub use rekuiper_sql as sql;
