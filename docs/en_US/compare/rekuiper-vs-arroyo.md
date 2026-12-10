# reKuiper vs. Arroyo

Arroyo reached the higher split-broker rate for pass-through and transformation. reKuiper recorded lower p99 latency at each engine’s own hold rate.

## Single-broker results

Highest passing input rate in each 30-second step, in messages/s (k = 1,000). Both engines used two vCPUs. The separate two-minute hold ran at 90% of the highest passing rate. Ranges span measured runs.

| Workload | reKuiper 2026.12.1 | Arroyo 0.16.0 |
| --- | --- | --- |
| Pass-through · 200 B | 104k to 120k | 120k |
| Pass-through · 1 KB | 96k | 80k |
| Filter · 10% forwarded | 224k | 192k |
| Transform · temperature conversion | 112k to 120k | 104k |
| Window · per-device count and sum | ≥ 256k | 240k |
| Filter · QoS 1 input and output | 96k to 112k | 96k |

## Separate input and output brokers

Highest passing 30-second input rates. Both engines passed all four two-minute holds at 90% of these rates.

| Workload | reKuiper | Arroyo |
| --- | --- | --- |
| W1 200 B | 166,250 | 222,656 |
| W1 1 KB | 135,000 | 156,250 |
| W3 transform | 199,218 | 215,820 |
| W5 QoS 1 | 112,000 | 114,000 |

For 200-byte pass-through, reKuiper held 149,625 messages/s at 19.3 ms p99. Arroyo held 200,390 messages/s at 66.9 ms p99.

## Recovery

Share of input messages lost during the single-broker recovery tests at half of each engine’s own top pass-through rate.

| Engine | 10 s broker outage | Engine restart |
| --- | --- | --- |
| reKuiper | 9.1 to 10.6 % | 0.23 to 0.25 % |
| Arroyo | 66.9 % | 33.8 % |

[Benchmark overview and pass criteria](../benchmarks/overview.md) · [Final report](../public/benchmarks/2026-12/REPORT-FINAL.txt) · [Per-run measurements](../public/benchmarks/2026-12/final_tables.txt)
