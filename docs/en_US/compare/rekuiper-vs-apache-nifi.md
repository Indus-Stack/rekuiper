# reKuiper vs. Apache NiFi

Apache NiFi’s roughly one-second p99 latency exceeded the 100 ms pass threshold. The report lists window aggregation as unavailable.

## Single-broker results

Highest passing input rate in each 30-second step, in messages/s (k = 1,000). Both engines used two vCPUs. The separate two-minute hold ran at 90% of the highest passing rate. Ranges span measured runs.

| Workload | reKuiper 2026.12.1 | Apache NiFi 2.13.0 |
| --- | --- | --- |
| Pass-through · 200 B | 104k to 120k | No passing rate |
| Pass-through · 1 KB | 96k | No passing rate |
| Filter · 10% forwarded | 224k | No passing rate |
| Transform · temperature conversion | 112k to 120k | No passing rate |
| Window · per-device count and sum | ≥ 256k | N/A |
| Filter · QoS 1 input and output | 96k to 112k | No passing rate |

[Benchmark overview and pass criteria](../benchmarks/overview.md) · [Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)
