# rekuiper-server

[![Crates.io](https://img.shields.io/crates/v/rekuiper-server.svg)](https://crates.io/crates/rekuiper-server)
[![Docs.rs](https://docs.rs/rekuiper-server/badge.svg)](https://docs.rs/rekuiper-server)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Embedded HTTP/REST control plane, streaming execution engine, declarative GitOps reconciler, fleet agent, and Prometheus metrics server for **[rekuiper](https://rekuiper.indramqtt.com)**.

`rekuiper-server` combines `rekuiper-conf`, `rekuiper-core`, `rekuiper-sql`, and `rekuiper-connectors` behind an Axum HTTP API that is wire-compatible with LF Edge eKuiper.

## Capabilities

- **eKuiper-Compatible REST API**: Manage streams, tables, rules, schemas, scripts, plugins, connections, and configuration maps on port `9081` (plus optional EdgeX dual-port `59720`).
- **Declarative GitOps Mode**: Reconcile YAML, TOML, or JSON manifests from a file or `pipelines.d/` directory with hot-reload and automatic watchdog rollback.
- **Resilient Sink Delivery**: Per-action batching, linger flushes, persistent disk-backed retry caches (`sink_cache`), and cancellation-safe rule lifecycles.
- **Observability & Operations**: Native Prometheus `/metrics` endpoint, live rule-test Server-Sent Events (SSE), trace inspection, dead-letter queues, and optional password-protected Web Console (`/ui`).
- **Edge Fleet Management**: Outbound WebSocket/yamux edge agent (`agent`) and control-plane fleet registry (`fleet`).
- **JavaScript UDF Runtime**: Embedded `boa_engine` script UDF execution alongside built-in SQL and Wasm functions.

## Installation

Add `rekuiper-server` to your `Cargo.toml`:

```toml
[dependencies]
rekuiper-server = "2027.1.1"
rekuiper-conf = "2027.1.1"
tokio = { version = "1", features = ["full"] }
```

## Quickstart

### Start an Embedded Server

```rust,no_run
use rekuiper_conf::KuiperConfig;
use rekuiper_server::{start_server_with_options, ServerOptions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = KuiperConfig::default();
    let options = ServerOptions {
        declarative_path: Some("pipelines.yaml".into()),
        declarative_watch: true,
        ..Default::default()
    };

    start_server_with_options(config, "2027.1.1".to_string(), options).await
}
```

## Security Defaults

- The REST and SSE listeners bind to `127.0.0.1` by default.
- Binding to a non-loopback address requires either JWT authentication (`basic.authentication = true` with `jwtIssuer` and `jwtAudience`) or a management password of at least 16 characters (`basic.uiPassword` / `REKUIPER_UI_PASSWORD`).
- The embedded Web Console (`/ui`) is disabled by default until explicitly enabled.

## Modules

| Module | Description |
| :--- | :--- |
| `routes` | Axum router assembly (`create_router`), `AppState`, SSE test router, and Prometheus handler. |
| `handlers` | HTTP endpoint handlers for streams, tables, rules, schemas, scripts, imports/exports, and diagnostics. |
| `engine` | Rule worker orchestration, SQL evaluation loops, window execution, lookup caches, and sink dispatchers. |
| `declarative` | Declarative manifest reconciliation, file watcher, and healthy-snapshot rollback. |
| `sink_cache` | Fingerprinted in-memory and disk-backed retry caches for sink actions. |
| `agent` & `fleet` | Edge agent tunnel client and multi-device fleet management control plane. |
| `secrets` | Secret resolution and credential redaction helpers. |

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-server](https://docs.rs/rekuiper-server)
- **REST API & Operations Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
