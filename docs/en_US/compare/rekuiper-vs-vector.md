# reKuiper vs. Vector

reKuiper reached higher single-broker rates in five cases. Vector matched reKuiper’s best QoS 1 step and lost fewer messages during the broker outage.

## Single-broker results

Highest passing input rate in each 30-second step, in messages/s (k = 1,000). Both engines used two vCPUs. The separate two-minute hold ran at 90% of the highest passing rate. Ranges span measured runs.

| Workload | reKuiper 2026.12.1 | Vector 0.63.0 |
| --- | --- | --- |
| Pass-through · 200 B | 104k to 120k | 88k (hold fails) |
| Pass-through · 1 KB | 96k | 64k |
| Filter · 10% forwarded | 224k | 120k |
| Transform · temperature conversion | 112k to 120k | 96k |
| Window · per-device count and sum | ≥ 256k | 144k (hold fails) |
| Filter · QoS 1 input and output | 96k to 112k | 112k |

## Rule count

At 10,000 input messages/s, reKuiper passed with 2,000 rules and exceeded the latency threshold at 2,500. Vector passed with 218 rules and failed at 250.

## Recovery

Share of input messages lost during the single-broker recovery tests at half of each engine’s own top pass-through rate.

| Engine | 10 s broker outage | Engine restart |
| --- | --- | --- |
| reKuiper | 9.1 to 10.6 % | 0.23 to 0.25 % |
| Vector | 0.007 % | 0.42 % |

[Benchmark overview and pass criteria](../benchmarks/overview.md) · [Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)
