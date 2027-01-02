# kuiperd

[![Crates.io](https://img.shields.io/crates/v/kuiperd.svg)](https://crates.io/crates/kuiperd)
[![Docs.rs](https://docs.rs/kuiperd/badge.svg)](https://docs.rs/kuiperd)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Single-binary edge stream processing daemon for **[rekuiper](https://rekuiper.indramqtt.com)** — a 100% drop-in Rust replacement for LF Edge eKuiper (`kuiperd`).

Installing `kuiperd` provides both the `kuiperd` and `rekuiperd` executables, backed by `jemalloc` on Unix targets for high multi-core throughput and predictable low memory usage.

## Installation

### Install via Cargo

```bash
cargo install kuiperd
```

### Use as a Library

```toml
[dependencies]
kuiperd = "2027.1.1"
```

## Quickstart

### 1. Scaffold Default Configuration

Create `etc/kuiper.yaml`, `etc/mqtt_source.yaml`, `etc/client.yaml`, `data/`, and `log/`:

```bash
kuiperd init
```

### 2. Run the Daemon

```bash
# Default mode (REST API on http://127.0.0.1:9081)
kuiperd

# Declarative GitOps mode with hot-reload
kuiperd --declarative ./pipelines.yaml --watch

# Enable the embedded Web Console at http://127.0.0.1:9081/ui
kuiperd --ui --ui-password "change-this-to-16-plus-chars"
```

## Common CLI Flags

| Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--etc <DIR>` | — | `etc` | Configuration directory containing `kuiper.yaml` or `rekuiper.yaml`. |
| `--data <DIR>` | — | `data` | Persistent data directory (embedded SQLite KV store and sink caches). |
| `--log <DIR>` | — | `log` | Log output directory. |
| `--declarative <PATH>` | `REKUIPER_DECLARATIVE_PATH` | — | YAML/TOML/JSON manifest file or `pipelines.d/` directory. |
| `--watch` | `REKUIPER_DECLARATIVE_WATCH` | `false` | Watch declarative manifests and hot-reload on change. |
| `--ui` / `--enable-ui` | `REKUIPER_ENABLE_UI` | `false` | Enable the embedded web console at `/ui`. |
| `--ui-password <SECRET>` | `REKUIPER_UI_PASSWORD` | — | Management password (minimum 16 characters). |
| `--control-plane-url <URL>` | `REKUIPER_CONTROL_PLANE_URL` | — | Connect this edge node to a rekuiper fleet control plane. |
| `--sqlite-version` | — | — | Print the bundled SQLite version and exit. |

## Library Usage

```rust,no_run
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    kuiperd::run_daemon().await
}
```

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/kuiperd](https://docs.rs/kuiperd)
- **User Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Companion CLI**: [`rekuiper-cli`](https://crates.io/crates/rekuiper-cli) (`kuiper` / `rekuiper`)
- **Docker Image**: `indusstack/rekuiper:2027.1.1`
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
