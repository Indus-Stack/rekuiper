# reKuiper vs. Node-RED

Node-RED reached 32k messages/s on 200-byte pass-through. Its single JavaScript thread limited the rate, while the broker limited reKuiper in the main run.

## Single-broker results

Highest passing input rate in each 30-second step, in messages/s (k = 1,000). Both engines used two vCPUs. The separate two-minute hold ran at 90% of the highest passing rate. Ranges span measured runs.

| Workload | reKuiper 2026.12.1 | Node-RED 5.0.10 |
| --- | --- | --- |
| Pass-through · 200 B | 104k to 120k | 32k |
| Pass-through · 1 KB | 96k | 22k |
| Filter · 10% forwarded | 224k | 44k |
| Transform · temperature conversion | 112k to 120k | 30k |
| Window · per-device count and sum | ≥ 256k | 80k (hold fails) |
| Filter · QoS 1 input and output | 96k to 112k | 32k |

## Recovery

Share of input messages lost during the single-broker recovery tests at half of each engine’s own top pass-through rate.

| Engine | 10 s broker outage | Engine restart |
| --- | --- | --- |
| reKuiper | 9.1 to 10.6 % | 0.23 to 0.25 % |
| Node-RED | 25.0 % | 1.48 % |

[Benchmark overview and pass criteria](../benchmarks/overview.md) · [Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)
