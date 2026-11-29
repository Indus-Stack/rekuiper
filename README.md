# rekuiper — Rust MQTT Rule Engine & Streaming SQL Processor

**Process device data where it is produced.**

rekuiper is a single-binary **MQTT rule engine** and **streaming SQL processor** written in **Rust**. It sits between your devices and your cloud—filtering, aggregating, and routing live telemetry over MQTT, Kafka, HTTP, Modbus, and OPC-UA on the gateway itself, so you send upstream only what matters.

[![Release](https://img.shields.io/badge/release-v2026.12.1-blue.svg)](https://github.com/Indus-Stack/rekuiper/releases)
[![Rust CI](https://github.com/Indus-Stack/rekuiper/actions/workflows/ci.yml/badge.svg)](https://github.com/Indus-Stack/rekuiper/actions/workflows/ci.yml)
[![License: MIT or Apache-2.0](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-yellow.svg)](LICENSE)
[![Docker Pulls](https://img.shields.io/docker/pulls/indusstack/rekuiper?color=blue&logo=docker)](https://hub.docker.com/r/indusstack/rekuiper)

[Documentation](https://rekuiper.indramqtt.com) · [Run the demo](#try-it-in-60-seconds) · [Benchmarks](#measured-on-one-cpu-core) · [Is it a fit?](#is-it-a-fit) · [Coming from eKuiper?](#coming-from-ekuiper)

---

## Where the rule engine fits

![Where rekuiper fits: devices and feeds on the left, rekuiper on the gateway in the middle, destinations on the right](docs/en_US/public/diagrams/where-it-fits.svg)

You write a rule in SQL. The Rust rule engine runs it on every MQTT message or sensor reading as it arrives. You add, change, and remove rules through a REST API or declarative GitOps files while the engine runs.

What changes when you put it in the path:

- **You send less data.** One summary row per minute replaces sixty raw readings.
- **You decide locally.** An alert fires on the gateway in milliseconds, without a cloud round trip.
- **You lose nothing when the link drops.** Results wait in memory and on disk, then go out in order when the link returns.

---

## Try it in 60 seconds

This demo needs only Docker. A built-in simulator makes the data.

**1. Start the engine.**

```bash
export REKUIPER_UI_PASSWORD='replace-with-a-unique-16-character-password'
docker run -d --name rekuiper -p 127.0.0.1:9081:9081 \
  -e REKUIPER_UI_PASSWORD="$REKUIPER_UI_PASSWORD" indusstack/rekuiper:2026.12.1
```

**2. Register simulated sensor readings, ten per second.**

```bash
curl -X PUT http://localhost:9081/metadata/sources/simulator/confKeys/demo \
  -H "Authorization: Bearer $REKUIPER_UI_PASSWORD" \
  -H "Content-Type: application/json" \
  -d '{
    "data": [
      {"deviceId": "pump-1", "temperature": 21.5},
      {"deviceId": "pump-1", "temperature": 23.0},
      {"deviceId": "pump-1", "temperature": 24.5}
    ],
    "interval": 100,
    "loop": true
  }'
```

**3. Create a stream that reads them.**

```bash
curl -X POST http://localhost:9081/streams \
  -H "Authorization: Bearer $REKUIPER_UI_PASSWORD" \
  -H "Content-Type: application/json" \
  -d '{"sql": "CREATE STREAM demo () WITH (TYPE=\"simulator\", CONF_KEY=\"demo\")"}'
```

**4. Add a SQL rule that turns every five seconds of readings into one row.**

```bash
curl -X POST http://localhost:9081/rules \
  -H "Authorization: Bearer $REKUIPER_UI_PASSWORD" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "five_second_summary",
    "sql": "SELECT count(*) AS readings, avg(temperature) AS avg_temp FROM demo GROUP BY TUMBLINGWINDOW(ss, 5)",
    "actions": [{ "log": {} }]
  }'
```

**5. Watch the result.**

```bash
docker logs -f rekuiper
```

```text
[RULE five_second_summary] Matched record: {"readings": Number(49), "avg_temp": Number(23.03)}
```

About fifty readings go in. One row comes out. To route that row to an MQTT broker, Kafka topic, or time-series database, replace `log` with another sink action.

Next: [Getting Started Guide](docs/en_US/getting_started/getting_started.md)

---

## Common MQTT & edge rule patterns

Each pattern is one or two SQL rules.

| Pattern | The situation | What the rule does |
| :--- | :--- | :--- |
| **Cut the cloud bill** | Devices publish every second. The cloud needs one row per minute. | Aggregates over a [time window](docs/en_US/concepts/streaming/windowing.md) and sends the summary. |
| **Alert locally** | A reading crosses a limit and someone must know now. | Filters with `WHERE` and calls a webhook or publishes an MQTT command. |
| **Survive a bad link** | The uplink drops for minutes or hours. | The [sink cache](docs/en_US/guide/sinks/overview.md) stores results and resends them in order. |
| **One feed, many destinations** | The same data must go to storage, to a dashboard, and to an alert topic. | Several rules read one stream. Each rule has its own destinations. |
| **Enrich before sending** | Messages carry a device ID. The cloud needs the site and the asset name. | Joins the stream with a [lookup table](docs/en_US/guide/tables/lookup.md) in Redis or SQL. |

Example for the first pattern:

```sql
SELECT deviceId, avg(temperature) AS avg_temp, max(temperature) AS max_temp
FROM sensors
GROUP BY deviceId, TUMBLINGWINDOW(ss, 60)
```

---

## Is it a fit?

| Use rekuiper when | Look elsewhere when |
| :--- | :--- |
| Your data arrives via MQTT, HTTP, WebSocket, Kafka, AMQP, OTLP, Modbus TCP/RTU, or OPC-UA. | You need legacy proprietary fieldbus drivers (such as BACnet or Profibus). Put a protocol gateway in front and publish to MQTT. |
| You want the rule logic in SQL, and you want to change it at runtime. | You need a visual flow builder for people who do not write SQL. |
| The machine has one or two CPU cores and limited memory. | You need a distributed cluster that scales across many nodes. rekuiper runs on one node. |
| You need time windows, stream joins, and rules that keep state in a native Rust binary. | You only need to collect metrics and forward them without processing. |

---

## Measured on one CPU core

All tests run in a container limited to one CPU core and 1 GiB of RAM.

| Measure | Result | Tested on |
| :--- | :--- | :--- |
| End-to-end streaming SQL throughput | 1,141,417 events per second (438 ms for 500k records) | 1.0.0-rc5 |
| Zero-parse in-process SQL pipeline | 2,464,711 events per second (203 ms for 500k records) | 1.0.0-rc5 |
| Parallel rules on one stream | 1,000 rules, 500,000 evaluations per second | 0.505 |
| MQTT rule throughput, single rule | 150,000 to 200,000 messages per second | 0.500 |
| Heap memory under load | 4.4 to 10.2 MiB | 0.500 |
| Footprint | One static Rust binary, about 30 MB | 1.0.0-rc5 |

Full method, hardware limits, and comparisons with eKuiper, Telegraf, and Redpanda Connect: [Benchmark Overview](docs/en_US/benchmarks/overview.md).

---

## Connectors

| | Sources (data in) | Sinks (data out) |
| :--- | :--- | :--- |
| **Messaging** | MQTT, Kafka, RabbitMQ, Redis, ZeroMQ, WebSocket | MQTT, Kafka, RabbitMQ, Redis, ZeroMQ, WebSocket |
| **HTTP** | HTTP pull, HTTP push | REST |
| **Databases** | PostgreSQL, SQLite | PostgreSQL, SQLite, InfluxDB v1 and v2, TDengine, IoTDB |
| **Files and media** | CSV, JSON Lines, Parquet, video (FFmpeg) | CSV, JSON Lines, Parquet, image |
| **Industrial** | Modbus TCP/RTU, OPC-UA (`opc.tcp`), EdgeX Foundry, Neuron | Modbus TCP/RTU, OPC-UA (`opc.tcp`), EdgeX Foundry, Neuron |
| **Observability** | OpenTelemetry (OTLP/HTTP metrics, logs, traces) | OpenTelemetry (OTLP/HTTP export) |
| **Test** | Simulator, Memory | Log, Memory, Nop |

Details: [Sources](docs/en_US/guide/sources/overview.md) · [Sinks](docs/en_US/guide/sinks/overview.md)

---

## Architecture & Engine Capabilities

- **Stream SQL.** Tumbling, hopping, sliding, count, and session windows. Stream-to-stream, stream-to-table, and temporal `ASOF JOIN` / `LEFT ASOF JOIN`. A library of **221 built-in functions** (including DFA CEP `sequence_match`/`sequence_count`, CompactDdSketch percentiles, Welford variance, and vector math). See the [SQL Reference](docs/en_US/sqls/overview.md).
- **High-Throughput Zero-Clone Engine.** Zero-clone borrowed WHERE comparisons, register-level arithmetic evaluation (`try_eval_numeric_fast`), and reference-counted `SharedMap` copy-on-write across rules.
- **Rete-Lite StreamBus Routing.** Single-subscriber lock-free channel fast-paths and multi-rule indexable predicate routing.
- **Parquet Columnar Buffering.** Automatic batch buffering with Arrow RecordBatch output and internal metadata isolation.
- **Bounded memory.** Queues between sources, rules, and sinks have fixed sizes. A slow destination slows the source; it does not fill the memory.
- **Declarative GitOps & Dead-Letter Queues (DLQ).** Run in read-only GitOps mode (`--declarative`) with automatic file watching, and isolate poison-pill records across 5 pipeline stages (`GET/DELETE /rules/:id/errors`).
- **Extensions.** Write custom SQL functions as sandboxed WebAssembly modules.
- **Secrets.** Read credentials from HashiCorp Vault or environment variables.
- **Operations & Fleet Management.** Prometheus metrics, a self-contained Web UI (`GET /ui`), an interactive terminal dashboard (`rekuiper top`), a Helm chart, a `rekuiper` / `kuiper` CLI, a centralized Fleet Control Plane with staged canary rollouts, and the Visual Stream DAG Studio with real-time wire-tap telemetry.
- **AI tooling.** A Model Context Protocol (MCP) server (`rekuiper-mcp`) exposing **57 tools** (including `explain_pipeline_profile`, fleet rollouts, and visual DAG inspection), 25 live resources, and 12 prompt workflows. See [MCP](docs/en_US/mcp/overview.md).

---

## Coming from eKuiper?

rekuiper implements the eKuiper REST API, SQL dialect, rule format, and `kuiper` CLI. Your streams, rules, and integration pipelines work without changes.

- [Compatibility notes](docs/en_US/concepts/ekuiper_compatibility.md)
- [Migration guide](docs/en_US/operation/migration.md)
- [How releases are qualified against eKuiper](docs/en_US/reliability/qualification_and_scope.md)

---

## Install

| Method | Command or link |
| :--- | :--- |
| Docker | [Authenticated Docker quick start](docs/en_US/installation.md#2-run-with-docker) |
| Docker Compose | [Compose installation with a management password](docs/en_US/installation.md#3-production-deployment-with-docker-compose) |
| Kubernetes | [Chart installation with a management Secret](deploy/chart/rekuiper/README.md#install-the-chart) |
| Binaries | [Releases](https://github.com/Indus-Stack/rekuiper/releases) |
| Source | `cargo build --release -p kuiperd` |

The Docker image listens inside the container on all interfaces and requires a management password when exposed. Compose publishes management ports to host loopback. A binary that you run directly listens on `127.0.0.1` by default. Terminate HTTPS at a trusted reverse proxy; native REST TLS is not implemented. Ports and authentication: [Installation and Deployment](docs/en_US/installation.md).

---

[![Docker Pulls Tracker](docs/docker-pulls.svg)](https://hub.docker.com/r/indusstack/rekuiper)

---

## Project

- [Changelog](CHANGELOG.md)
- [Contributing](docs/en_US/CONTRIBUTING.md)
- License: MIT or Apache-2.0, at your option. See [LICENSE](LICENSE).
