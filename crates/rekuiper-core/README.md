# rekuiper-core

[![Crates.io](https://img.shields.io/crates/v/rekuiper-core.svg)](https://crates.io/crates/rekuiper-core)
[![Docs.rs](https://docs.rs/rekuiper-core/badge.svg)](https://docs.rs/rekuiper-core)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Core runtime primitives, data models, persistent KV stores, reliability queues, and lifecycle managers for the **[rekuiper](https://rekuiper.indramqtt.com)** edge stream processing engine.

`rekuiper-core` provides the zero-copy in-memory event bus (`StreamBus`), copy-on-write records (`StreamRecord` / `SharedMap`), embedded SQLite and in-memory KV persistence, durable outbox reliability primitives, WebAssembly (Wasm) UDF execution, and thread-safe rule/stream/table/schema managers.

## Installation

Add `rekuiper-core` to your `Cargo.toml`:

```toml
[dependencies]
rekuiper-core = "2027.1.1"
```

## Quickstart

### Publish and Subscribe on `StreamBus`

```rust
use rekuiper_core::{StreamBus, StreamRecord};
use serde_json::json;
use std::collections::HashMap;

#[tokio::main]
async fn main() {
    let bus = StreamBus::new();
    let mut rx = bus.subscribe("sensors");

    let mut fields = HashMap::new();
    fields.insert("device".to_string(), json!("pump-01"));
    fields.insert("temp".to_string(), json!(72.5));

    let delivered = bus.publish("sensors", StreamRecord::new(fields)).unwrap();
    assert_eq!(delivered, 1);

    let record = rx.recv().await.expect("record received");
    assert_eq!(record.data.get("temp"), Some(&json!(72.5)));
}
```

### Manage Rules and Streams with Persistent or In-Memory Storage

```rust
use rekuiper_core::{MemKvStore, RuleManager, StreamBus, StreamManager};
use std::sync::Arc;

let kv = Arc::new(MemKvStore::new());
let bus = StreamBus::new();
let streams = StreamManager::new_with_kv(kv.clone());
let rules = RuleManager::new_with_kv(bus, kv);

assert!(streams.list_streams().is_empty());
assert!(rules.list_rules().is_empty());
```

## Architecture & Modules

| Module | Purpose |
| :--- | :--- |
| `runtime` | High-throughput `StreamBus`, predicate pushdown (`BusPredicate`), backpressure admission, and per-rule counters. |
| `model` | `StreamRecord`, `SharedMap` (copy-on-write `Arc<IndexMap>`), rule/stream/table definitions, and declarative manifests. |
| `manager` | Cancellation-safe lifecycle managers (`RuleManager`, `StreamManager`, `TableManager`, `SchemaManager`, `PluginManager`). |
| `kv` | `KvStore` trait with `MemKvStore` and WAL-backed `SqliteKvStore` implementations. |
| `reliability` | Durable at-least-once outbox queues, deduplication ledgers, checkpointing, and retry policies. |
| `contracts` | Delivery guarantee contracts, connector qualification levels, and typed metadata descriptors. |
| `catalog` | Built-in connector and function catalog descriptors. |
| `wasm` | Sandboxed WebAssembly function execution powered by `wasmi`. |
| `resources` | Bounded and lossy queue channels and backpressure policies (`BufferFullPolicy`). |

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-core](https://docs.rs/rekuiper-core)
- **User Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
