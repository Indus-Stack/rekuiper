# rule-engine

[![Crates.io](https://img.shields.io/crates/v/rule-engine.svg)](https://crates.io/crates/rule-engine)
[![Docs.rs](https://docs.rs/rule-engine/badge.svg)](https://docs.rs/rule-engine)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

**rule-engine** (`rekuiper`) is a lightweight, high-performance edge stream processing engine and MQTT rule engine written in Rust. It is a drop-in replacement for LF Edge eKuiper (`kuiperd`), delivering sub-millisecond SQL evaluation with low memory overhead on Linux, macOS, Windows, and edge IoT devices.

---

## Quickstart

### 1. Install via Cargo

```bash
cargo install rule-engine
```

*Or install pre-compiled binaries:*

```bash
cargo binstall rule-engine
```

### 2. Scaffold Default Configuration

Create default configuration files (`etc/kuiper.yaml`, `etc/mqtt_source.yaml`, `etc/client.yaml`):

```bash
rule-engine init
```

### 3. Start the Daemon

```bash
rule-engine
```

The daemon starts:
- **REST API**: `http://127.0.0.1:9081`
- **Embedded Web Console**: `http://127.0.0.1:9081/ui` (when enabled with `--ui`)
- **CLI RPC Port**: `20498`

---

## Use as an Embedded Library in Rust

Embed the streaming SQL processor and runtime primitives directly in your Rust application:

```toml
[dependencies]
rule-engine = "2027.1.1"
serde_json = "1"
```

```rust
use rule_engine::sql::{Evaluator, Parser};
use serde_json::json;
use std::collections::HashMap;

fn main() -> anyhow::Result<()> {
    let mut parser = Parser::new("SELECT temperature * 1.8 + 32 AS temp_f FROM sensor WHERE temperature > 20");
    let stmt = parser.parse_select()?;

    let mut row = HashMap::new();
    row.insert("temperature".to_string(), json!(25.0));

    let out = Evaluator::eval_select(&stmt, &row).expect("row matched filter");
    assert_eq!(out.get("temp_f"), Some(&json!(77.0)));
    Ok(())
}
```

If you only need the streaming SQL parser and evaluator without the daemon dependencies, depend on [`rekuiper-sql`](https://crates.io/crates/rekuiper-sql) directly:

```toml
[dependencies]
rekuiper-sql = "2027.1.1"
```

---

## Related Binaries & Crates

| Crate | Binaries | Role |
| :--- | :--- | :--- |
| [`rule-engine`](https://crates.io/crates/rule-engine) | `rule-engine` | Umbrella library (`core`, `sql`, `kuiperd`) + daemon binary. |
| [`kuiperd`](https://crates.io/crates/kuiperd) | `kuiperd`, `rekuiperd` | LF Edge eKuiper drop-in daemon binaries. |
| [`rekuiper-cli`](https://crates.io/crates/rekuiper-cli) | `kuiper`, `rekuiper` | Command-line client and offline manifest validator. |
| [`rekuiper-sql`](https://crates.io/crates/rekuiper-sql) | — | Standalone streaming SQL parser, planner, and evaluator. |
| [`rekuiper-core`](https://crates.io/crates/rekuiper-core) | — | `StreamBus`, record models, KV storage, reliability, and Wasm UDFs. |
| [`rekuiper-connectors`](https://crates.io/crates/rekuiper-connectors) | — | MQTT, Kafka, RabbitMQ, SQL, Redis, HTTP, File, Modbus, OPC UA, and OTLP connectors. |
| [`rekuiper-server`](https://crates.io/crates/rekuiper-server) | — | Embeddable Axum REST control plane, declarative reconciler, and rule engine. |
| [`rekuiper-conf`](https://crates.io/crates/rekuiper-conf) | — | YAML configuration loader and environment override engine. |

---

## Documentation & Community

- **API Reference**: [https://docs.rs/rule-engine](https://docs.rs/rule-engine)
- **Official User Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)
- **Docker Images**: `indusstack/rekuiper:2027.1.1`

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
