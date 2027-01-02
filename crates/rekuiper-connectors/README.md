# rekuiper-connectors

[![Crates.io](https://img.shields.io/crates/v/rekuiper-connectors.svg)](https://crates.io/crates/rekuiper-connectors)
[![Docs.rs](https://docs.rs/rekuiper-connectors/badge.svg)](https://docs.rs/rekuiper-connectors)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

Native async sources, sinks, lookup connectors, codecs, and data templates for the **[rekuiper](https://rekuiper.indramqtt.com)** edge stream processing engine.

All connectors run on Tokio with pure-Rust TLS (`rustls` + `ring`) and zero OpenSSL system dependencies.

## Supported Connectors

| Category | Connectors |
| :--- | :--- |
| **Messaging & Brokers** | MQTT 3.1.1 / 5.0 (`mqtt`), Apache Kafka (`kafka`), RabbitMQ / AMQP (`rabbitmq`), ZeroMQ (`zmq`), WebSocket (`websocket`), Memory Bus (`memory`) |
| **Databases & Time-Series** | SQLite & PostgreSQL (`sql`), Redis (`redis`), InfluxDB v1/v2 (`influx`), TDengine (`tdengine`), Apache IoTDB (`iotdb`) |
| **Files, HTTP & Media** | HTTP Pull & REST Sink (`http`), File Source/Sink with JSON/CSV/Parquet (`file`, `parquet_io`), Image Sink (`image_sink`), Video Stream (`video`), Simulator (`simulator`) |
| **Industrial & Observability (Feature-Gated, On by Default)** | Modbus TCP (`modbus`), OPC UA (`opcua`), OpenTelemetry OTLP (`otlp`) |

## Installation

Add `rekuiper-connectors` to your `Cargo.toml`:

```toml
[dependencies]
rekuiper-connectors = "2027.1.1"
```

### Feature Flags

All optional protocol modules are enabled by default. Disable defaults to build a minimal connector subset:

```toml
[dependencies]
rekuiper-connectors = { version = "2027.1.1", default-features = false, features = ["modbus"] }
```

| Feature | Default | Description |
| :--- | :---: | :--- |
| `modbus` | Yes | Enables Modbus TCP industrial source connector. |
| `opcua` | Yes | Enables OPC UA industrial source connector. |
| `otlp` | Yes | Enables OpenTelemetry OTLP sink/source connector. |

## Quickstart

### Render an eKuiper-Compatible Data Template

```rust
use rekuiper_connectors::apply_data_template;
use serde_json::json;

let mut data = serde_json::Map::new();
data.insert("device".to_string(), json!("valve-04"));
data.insert("pressure".to_string(), json!(41.2));

let body = apply_data_template("device={{.device}} pressure={{.pressure}}", &data);
assert_eq!(body, "device=valve-04 pressure=41.2");
```

### Check Compiled Feature Support

```rust
use rekuiper_connectors::is_connector_compiled;

assert!(is_connector_compiled("mqtt"));
assert!(is_connector_compiled("kafka"));
```

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rekuiper-connectors](https://docs.rs/rekuiper-connectors)
- **Connector Guides**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
