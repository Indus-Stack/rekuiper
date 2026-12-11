# December 2026 MQTT rule engine benchmarks

Across three runs with one Mosquitto broker, reKuiper 2026.12.1 sustained **93,600–108,000 input messages/s for 120 seconds** with zero observed loss. Each run forwarded 200-byte MQTT messages on a two-vCPU engine.

Nine engines ran on identical AWS m7i.large instances on 8 December. The load generator and broker ran on separate c7i.large hosts. Each tool received the same workload and pass criteria.

## Single-broker workloads

Highest passing **30-second input rate** in thousands of messages/s (k). Ranges span runs. The separate 120-second hold used 90% of each top rate. A failed hold means the tool passed the shorter step but could not maintain the hold. Window rates count input messages. The ≥ sign marks the highest tested rate when the limit was still unknown.

| Engine | 200 B | 1 KB | Filter | Transform | Window | QoS 1 |
| --- | --- | --- | --- | --- | --- | --- |
| reKuiper 2026.12.1 | 104k to 120k | 96k | 224k | 112k to 120k | ≥ 256k | 96k to 112k |
| Arroyo 0.16.0 | 120k | 80k | 192k | 104k | 240k | 96k |
| Vector 0.63.0 | 88k (hold fails) | 64k | 120k | 96k | 144k (hold fails) | 112k |
| Telegraf 1.40.4 | 52k | 40k | 88k | 48k | 112k (hold fails) | 22k |
| eKuiper 2.4.5 | 40k to 48k | 30k | 64k to 88k | 36k to 44k | 1k | 26k to 28k |
| Redpanda Connect 4.121.0 | 36k | 28k | 56k | 32k | 48k (hold fails) | 36k |
| Node-RED 5.0.10 | 32k | 22k | 44k | 30k | 80k (hold fails) | 32k |
| RisingWave 3.1.2 | No passing rate | No passing rate | No passing rate | No passing rate | No passing rate | No passing rate |
| Apache NiFi 2.13.0 | No passing rate | No passing rate | No passing rate | No passing rate | N/A | No passing rate |

A passing step required at least 97% of the offered rate, correct content, at most 0.01% loss at QoS 0 and zero loss at QoS 1. End-to-end p99 latency had to stay within 100 ms, except for the window workload, which checked aggregate correctness. A single broker limited several of the fastest results. Only Arroyo and reKuiper repeated selected workloads with separate input and output brokers.

## Compare engines

- [reKuiper vs. Arroyo](../compare/rekuiper-vs-arroyo.md)
- [reKuiper vs. Vector](../compare/rekuiper-vs-vector.md)
- [reKuiper vs. Telegraf](../compare/rekuiper-vs-telegraf.md)
- [reKuiper vs. eKuiper](../compare/rekuiper-vs-ekuiper.md)
- [reKuiper vs. Redpanda Connect](../compare/rekuiper-vs-redpanda-connect.md)
- [reKuiper vs. Node-RED](../compare/rekuiper-vs-node-red.md)
- [reKuiper vs. RisingWave](../compare/rekuiper-vs-risingwave.md)
- [reKuiper vs. Apache NiFi](../compare/rekuiper-vs-apache-nifi.md)

## Measurements and method

[Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)

## Earlier benchmarks

[Earlier benchmarks and release history](./earlier.md) documents the single-core tests, their methods and their results.
