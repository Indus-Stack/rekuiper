# ruleengine

[![Crates.io](https://img.shields.io/crates/v/ruleengine.svg)](https://crates.io/crates/ruleengine)
[![Docs.rs](https://img.shields.io/badge/docs.rs-rule--engine-blue)](https://docs.rs/rule-engine)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/Indus-Stack/rekuiper)
[![Guide](https://img.shields.io/badge/guide-rekuiper.indramqtt.com-blue)](https://rekuiper.indramqtt.com)

`ruleengine` is a convenience binary package alias for **[rule-engine](https://crates.io/crates/rule-engine)** (**[rekuiper](https://rekuiper.indramqtt.com)**), a lightweight Rust MQTT rule engine and streaming SQL processor compatible with LF Edge eKuiper.

## Installation

Install the `ruleengine` binary directly:

```bash
cargo install ruleengine
```

Or install the primary package, which also provides the Rust library API:

```bash
cargo install rule-engine
```

## Quickstart

```bash
# Scaffold default configuration files in ./etc
ruleengine init

# Start the rule engine daemon (REST API on http://127.0.0.1:9081)
ruleengine

# Run in declarative GitOps mode with hot-reload
ruleengine --declarative ./pipelines.yaml --watch
```

## Documentation & Ecosystem

- **API Reference**: [https://docs.rs/rule-engine](https://docs.rs/rule-engine)
- **User Guide**: [https://rekuiper.indramqtt.com](https://rekuiper.indramqtt.com)
- **Source Repository**: [https://github.com/Indus-Stack/rekuiper](https://github.com/Indus-Stack/rekuiper)
- **Docker Images**: `indusstack/rekuiper:2027.1.1`

## License

Licensed under either of:
- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-APACHE))
- MIT license ([LICENSE-MIT](https://github.com/Indus-Stack/rekuiper/blob/main/LICENSE-MIT))
