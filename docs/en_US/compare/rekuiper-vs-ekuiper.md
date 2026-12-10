# reKuiper vs. eKuiper

With the same SQL rules, reKuiper reached higher rates across the six cases. The largest difference was in per-device windowing.

## Single-broker results

Highest passing input rate in each 30-second step, in messages/s (k = 1,000). Both engines used two vCPUs. The separate two-minute hold ran at 90% of the highest passing rate. Ranges span measured runs.

| Workload | reKuiper 2026.12.1 | eKuiper 2.4.5 |
| --- | --- | --- |
| Pass-through · 200 B | 104k to 120k | 40k to 48k |
| Pass-through · 1 KB | 96k | 30k |
| Filter · 10% forwarded | 224k | 64k to 88k |
| Transform · temperature conversion | 112k to 120k | 36k to 44k |
| Window · per-device count and sum | ≥ 256k | 1k |
| Filter · QoS 1 input and output | 96k to 112k | 26k to 28k |

## Rule count

At 10,000 input messages/s, reKuiper passed with 2,000 rules and exceeded the latency threshold at 2,500. eKuiper failed at 125 rules. The run did not establish its highest passing count.

## Recovery

Share of input messages lost during the single-broker recovery tests at half of each engine’s own top pass-through rate.

| Engine | 10 s broker outage | Engine restart |
| --- | --- | --- |
| reKuiper | 9.1 to 10.6 % | 0.23 to 0.25 % |
| eKuiper | 25.0 % | 1.10 % |

[Benchmark overview and pass criteria](../benchmarks/overview.md) · [Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)

## Architecture: Tokio Actors vs. Goroutines

### Legacy eKuiper (Go)
* Relies on standard Go goroutines and channels.
* Channels allocate heap envelopes for message wrappers.
* External C-shared plugins (`.so`) require matching Go compiler versions and specific `glibc` shared libraries. An error in a `.so` plugin crashes the entire process.

### `rekuiper` (Rust)
* Uses **Tokio asynchronous runtime** with bounded MPMC and broadcast actor channels.
* **WebAssembly (Wasm) Extensions:** Dynamic user functions run in isolated linear memory sandboxes via `wasmi`. A panic in a Wasm UDF cannot crash the engine.
* **Dead-Letter Queues (DLQ):** Poison-pill payloads route to isolated error topics without stopping rules or blocking downstream sinks.
* **Disk-Backed Sink Cache:** Unsent outputs buffer automatically to local disk storage during network disconnects.

---

## 100% Wire Parity: Zero-SQL-Change Migration

`rekuiper` is a drop-in replacement for upstream eKuiper. You do not need to rewrite your SQL rules or update your client applications.

### Compatibility Checklist

- [x] **REST API:** Identical endpoints for `/streams`, `/rules`, `/tables`, `/metadata`, and `/plugins`.
- [x] **SQL Dialect:** Full support for tumbling, hopping, sliding, and session windows, joins, and JSON expressions.
- [x] **Built-in Connectors:** Direct replacement for MQTT, HTTP, Kafka, Modbus, OPC-UA, and EdgeX Foundry.
- [x] **Command Line Tool:** Uses matching CLI command structures and parameters.

### Migrate in Two Steps

**1. Export rules from your existing eKuiper instance:**

```shell
curl -s http://old-gateway:9081/ruleset/export > ruleset.json
```

**2. Import the ruleset directly into `rekuiper`:**

```shell
curl -X POST http://new-gateway:9081/ruleset/import \
  -H "Content-Type: application/json" \
  -d @ruleset.json
```

Read the step-by-step [2-Minute Migration Guide](../operation/migration.md).

---

## Next Steps

* [Single-Rule MQTT Throughput Benchmark](../benchmarks/throughput.md)
* [Concurrent Parallel Rules Benchmark](../benchmarks/parallel_rules.md)
* [Run the 60-Second Quickstart](../getting_started/quick_start_docker.md)
