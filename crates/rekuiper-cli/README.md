# rekuiper-cli

[![Crates.io](https://img.shields.io/crates/v/rekuiper-cli.svg)](https://crates.io/crates/rekuiper-cli)
[![Docs.rs](https://docs.rs/rekuiper-cli/badge.svg)](https://docs.rs/rekuiper-cli)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Command-line client (`kuiper` and `rekuiper`) for managing **[rekuiper](https://rekuiper.indramqtt.com)** and LF Edge eKuiper servers, validating declarative manifests offline, and inspecting live rule telemetry.

## Installation

### Install via Cargo

```bash
cargo install rekuiper-cli
```

Installing `rekuiper-cli` provides two identical binaries:
- `kuiper` (LF Edge eKuiper CLI drop-in)
- `rekuiper`

### Use as a Library

```toml
[dependencies]
rekuiper-cli = "2027.1.1"
```

## Quickstart

```bash
# Check server health
rekuiper ping

# Create a stream and rule from files or inline SQL
rekuiper create stream sensor '(device string, temperature float) WITH (DATASOURCE="sensors/#", TYPE="mqtt", FORMAT="json")'
rekuiper create rule high_temp -f rule.json

# Inspect execution plans, status, topology, and live metrics
rekuiper show streams
rekuiper show rules
rekuiper explain rule high_temp
rekuiper getstatus rule high_temp
rekuiper gettopo rule high_temp
rekuiper top --once

# Validate a declarative manifest offline in CI (no running server required)
rekuiper validate ./pipelines.yaml

# Inspect or clear dead-letter queue (DLQ) errors
rekuiper errors high_temp
rekuiper errors high_temp --clear
```

## Global Flags

| Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `-u, --url <URL>` | — | `http://127.0.0.1:9081` | Target rekuiper REST API base URL. |
| `-t, --token <TOKEN>` | `REKUIPER_TOKEN` | — | Bearer token for authenticated servers. |
| `-o, --output <FORMAT>` | — | `text` | Output format (`text` or `json`). |
| `--json` | — | `false` | Shorthand for JSON output. |

## Offline Manifest Validation in Rust

The `rekuiper_cli` library crate also exposes `validate_manifest_with_plans` for CI tooling and custom wrappers:

```rust,no_run
use rekuiper_cli::validate_manifest_with_plans;
use rekuiper_core::model::DeclarativeManifest;

fn check(manifest: &DeclarativeManifest) -> Result<(), Vec<serde_json::Value>> {
    let (summary, plans) = validate_manifest_with_plans(manifest)?;
    println!(
        "Validated {} streams and {} rule plans",
        summary.streams_count,
        plans.len()
    );
    Ok(())
}
```

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-cli](https://docs.rs/rekuiper-cli)
- **CLI Reference**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Daemon Crate**: [`kuiperd`](https://crates.io/crates/kuiperd) / [`rule-engine`](https://crates.io/crates/rule-engine)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
