# rekuiper-conf

[![Crates.io](https://img.shields.io/crates/v/rekuiper-conf.svg)](https://crates.io/crates/rekuiper-conf)
[![Docs.rs](https://docs.rs/rekuiper-conf/badge.svg)](https://docs.rs/rekuiper-conf)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Configuration loader, schema types, and environment override engine for the **[rekuiper](https://rekuiper.indramqtt.com)** edge stream processing engine.

`rekuiper-conf` reads `rekuiper.yaml` or `kuiper.yaml` files with full LF Edge eKuiper compatibility, validates top-level YAML placement, and applies structured `REKUIPER__*` and `KUIPER__*` environment variable overrides for container and Kubernetes deployments.

## Installation

Add `rekuiper-conf` to your `Cargo.toml`:

```toml
[dependencies]
rekuiper-conf = "2027.1.1"
```

## Quickstart

### Load Configuration from Disk

```rust
use rekuiper_conf::PathConfig;

fn main() -> anyhow::Result<()> {
    let paths = PathConfig::new(Some("etc"), Some("data"), Some("log"));
    let config = paths.load_config()?;

    println!(
        "REST API: {}:{} | Store: {}",
        config.basic.rest_ip, config.basic.rest_port, config.store.r#type
    );
    Ok(())
}
```

### Apply Environment Variable Overrides in Memory

```rust
use rekuiper_conf::{apply_env_overrides_from_iter, KuiperConfig};

let mut config = KuiperConfig::default();
apply_env_overrides_from_iter(
    &mut config,
    [
        ("REKUIPER__BASIC__REST_PORT".to_string(), "9090".to_string()),
        ("REKUIPER__BASIC__PROMETHEUS".to_string(), "true".to_string()),
        ("REKUIPER__STORE__TYPE".to_string(), "memory".to_string()),
    ],
);

assert_eq!(config.basic.rest_port, 9090);
assert!(config.basic.prometheus);
assert_eq!(config.store.r#type, "memory");
```

## Key Types

| Item | Description |
| :--- | :--- |
| `KuiperConfig` / `RekuiperConfig` | Root configuration struct (`basic` + `store` sections). |
| `BasicConfig` | Network listeners, JWT authentication, CORS, Prometheus, SSE test port, fleet agent tags, and Web UI security settings. |
| `StoreConfig` | Embedded metadata store backend (`sqlite` by default, or `memory`). |
| `PathConfig` | Resolves `etc`, `data`, and `log` directories and loads `rekuiper.yaml` (falling back to `kuiper.yaml` or defaults). |
| `apply_env_overrides` | Applies `REKUIPER__<SECTION>__<KEY>` and `KUIPER__<SECTION>__<KEY>` variables from the process environment. |

## Environment Variable Conventions

Both `REKUIPER__` and `KUIPER__` prefixes are supported, with or without underscores inside the key name:

| Environment Variable | YAML Path | Default |
| :--- | :--- | :--- |
| `REKUIPER__BASIC__REST_IP` | `basic.restIp` | `127.0.0.1` |
| `REKUIPER__BASIC__REST_PORT` | `basic.restPort` | `9081` |
| `REKUIPER__BASIC__LOG_LEVEL` | `basic.logLevel` | `info` |
| `REKUIPER__BASIC__AUTHENTICATION` | `basic.authentication` | `false` |
| `REKUIPER__BASIC__PROMETHEUS` | `basic.prometheus` | `false` |
| `REKUIPER__BASIC__PROMETHEUS_PORT` | `basic.prometheusPort` | `20499` |
| `REKUIPER__BASIC__ENABLE_PRIVATE_NET` | `basic.enablePrivateNet` | `false` |
| `REKUIPER__STORE__TYPE` | `store.type` | `sqlite` |

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-conf](https://docs.rs/rekuiper-conf)
- **User Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
