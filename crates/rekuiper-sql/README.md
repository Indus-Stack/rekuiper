# rekuiper-sql

[![Crates.io](https://img.shields.io/crates/v/rekuiper-sql.svg)](https://crates.io/crates/rekuiper-sql)
[![Docs.rs](https://docs.rs/rekuiper-sql/badge.svg)](https://docs.rs/rekuiper-sql)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Streaming SQL parser, static validator, typed query planner, and high-speed expression evaluator for **[rekuiper](https://rekuiper.indramqtt.com)**.

Use `rekuiper-sql` as a standalone embedded Rust library to parse, plan, and evaluate eKuiper-compatible streaming SQL queries with zero network overhead.

## Capabilities

- **Streaming SQL Dialect**: `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `UNION` / `UNION ALL`, `JOIN` (stream-to-stream and stream-to-table lookups), and `CREATE STREAM` / `CREATE TABLE` DDL.
- **Windowing**: Tumbling, hopping, sliding, session, count, and state windows with incremental aggregation.
- **160+ Built-in Functions**: Math, string, JSON path, array, datetime/timezone, hashing, compression, analytic (`lag`, `changed_col`, `had_changed`, `acc_*`), and aggregate functions.
- **Static Analysis & Planning**: Offline manifest validation (`validator`) and typed execution plans (`planning::build_typed_plan_report`) that verify column types and delivery guarantees before deployment.

## Installation

Add `rekuiper-sql` to your `Cargo.toml`:

```toml
[dependencies]
rekuiper-sql = "2027.1.1"
serde_json = "1"
```

## Quickstart

### Parse and Evaluate a Streaming Query

```rust
use rekuiper_sql::{Evaluator, Parser};
use serde_json::json;
use std::collections::HashMap;

fn main() -> anyhow::Result<()> {
    let sql = "SELECT device, temperature * 1.8 + 32 AS temp_f FROM sensor WHERE temperature > 20";
    let stmt = Parser::new(sql).parse_select()?;

    let mut row = HashMap::new();
    row.insert("device".to_string(), json!("boiler-1"));
    row.insert("temperature".to_string(), json!(25.0));

    let projected = Evaluator::eval_select(&stmt, &row).expect("row matched WHERE predicate");
    assert_eq!(projected.get("device"), Some(&json!("boiler-1")));
    assert_eq!(projected.get("temp_f"), Some(&json!(77.0)));
    Ok(())
}
```

### Parse Stream DDL

```rust
use rekuiper_sql::Parser;

fn main() -> anyhow::Result<()> {
    let ddl = "CREATE STREAM sensor (device string, temperature float) WITH (DATASOURCE=\"sensors/#\", TYPE=\"mqtt\", FORMAT=\"json\")";
    let stream = Parser::new(ddl).parse_create_stream()?;
    assert_eq!(stream.name, "sensor");
    assert_eq!(stream.fields.len(), 2);
    Ok(())
}
```

## Modules

| Module | Description |
| :--- | :--- |
| `ast` | Abstract syntax tree definitions for `SELECT`, expressions, joins, windows, and DDL statements. |
| `parser` | Recursive-descent streaming SQL and DDL parser (`Parser`). |
| `eval` | Zero-allocation row lookup (`RowLookup`), expression evaluator (`Evaluator`), stateful `RuleState`, and incremental window accumulators. |
| `functions` | Built-in function registry and metadata catalog. |
| `planning` | Typed query planner and delivery guarantee analyzer (`build_typed_plan_report`). |
| `validator` | Offline SQL and declarative manifest validator (`validate_manifest`). |

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-sql](https://docs.rs/rekuiper-sql)
- **SQL Reference**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
