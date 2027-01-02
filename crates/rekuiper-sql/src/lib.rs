//! # rekuiper-sql
//!
//! Streaming SQL parser, static validator, typed query planner, and expression
//! evaluator for [rekuiper](https://rekuiper.indramqtt.com).
//!
//! `rekuiper-sql` can be embedded directly in Rust applications to parse,
//! validate, plan, and evaluate LF Edge eKuiper-compatible streaming SQL
//! queries without running the network daemon.
//!
//! ## Modules
//!
//! - [`ast`]: Abstract syntax tree nodes for `SELECT`, expressions, joins, windows, and DDL.
//! - [`parser`]: Streaming SQL and DDL parser ([`Parser`]).
//! - [`eval`]: Expression evaluator ([`Evaluator`]), zero-copy [`RowLookup`], stateful [`RuleState`], and incremental window accumulators.
//! - [`functions`]: Built-in function catalog (math, string, JSON, datetime, analytic, aggregate).
//! - [`planning`]: Typed query planner and delivery guarantee analyzer ([`planning::build_typed_plan_report`]).
//! - [`validator`]: Offline SQL and declarative manifest validator ([`validator::validate_manifest`]).
//!
//! ## Example
//!
//! ```rust
//! use rekuiper_sql::{Evaluator, Parser};
//! use serde_json::json;
//! use std::collections::HashMap;
//!
//! # fn main() -> anyhow::Result<()> {
//! let sql = "SELECT device, temperature * 1.8 + 32 AS temp_f FROM sensor WHERE temperature > 20";
//! let stmt = Parser::new(sql).parse_select()?;
//!
//! let mut row = HashMap::new();
//! row.insert("device".to_string(), json!("boiler-1"));
//! row.insert("temperature".to_string(), json!(25.0));
//!
//! let projected = Evaluator::eval_select(&stmt, &row).expect("row matched WHERE clause");
//! assert_eq!(projected.get("device"), Some(&json!("boiler-1")));
//! assert_eq!(projected.get("temp_f"), Some(&json!(77.0)));
//! # Ok(())
//! # }
//! ```

pub mod ast;
pub mod eval;
pub mod functions;
pub mod parser;
pub mod planning;
pub mod validator;

pub use ast::*;
pub use eval::*;
pub use functions::*;
pub use parser::*;
pub use planning::*;
pub use validator::*;
