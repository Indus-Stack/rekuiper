# Local delivery qualification

Run on Linux or WSL with Docker, Python 3, paho-mqtt 2.x and the two local
images `eclipse-mosquitto:2.0.22` and `emqx/emqx:5.8.8`. The runner never pulls
images. It binds published ports to loopback and removes its containers on exit.
Use the checked-in test certificates only for this fixture.

```sh
cargo build --locked -p kuiperd
mkdir -p "$HOME/.cache/rekuiper-qualification"
out="$HOME/.cache/rekuiper-qualification"
run_profile() {
    python3 -B test/qualification/mqtt_delivery.py --binary target/debug/rekuiperd "$@"
}
run_profile --seconds 4 > "$out/sessions.jsonl"
run_profile --session persistent --cold --mtls --seconds 3 > "$out/mtls.jsonl"
run_profile --session persistent --pressure > "$out/pressure.jsonl"
```

Each run verifies the payload and sequence through a declarative SQL rule.
Clean sessions exercise QoS 1 and persistent sessions use QoS 2 on the sink.
The normal restart stages send after readiness returns. Only the pressure stage
keeps input live during output loss. Its test rule admits ten records and rejects
the next twenty, then checks every replay and the empty queue. Use the default
batch count for that stage. The mTLS profile tests native root discovery through
`SSL_CERT_FILE` and requires client authentication on the output listener.
The producer and observer use the separate plain listener.

For a longer run select one broker and session and set `--seconds 86400`.
The duration applies per profile after restart checks. Keep the JSONL and
error stream private. The runner samples resident memory and destination
counters once per minute during this stage. It stops on the first failure.

## Interpreting delivery

- A normal MQTT send completes on local client admission. Set `confirmTimeoutMs`
  with numeric QoS 1 or 2 to wait for PUBACK or PUBCOMP. The timeout includes
  initial connection and queueing. Each confirmed sink serializes sends and
  admits one waiting request. A lost session or timeout can leave the outcome
  unknown. Retrying may duplicate a delivery. Use stable, distinct client IDs
  for persistent sessions. A running source resumes a known subscription only
  when the broker reports the previous session. A fresh source subscribes again.
  A refused filter or a lower QoS grant fails the subscription. Check broker
  permissions and the configured QoS before restarting the rule.
  Reconnect attempts share one FIFO gate per process with 8 ms between
  admissions. Initial connections bypass this gate. An unconfirmed sink
  allows a single 50 ms recovery wait after a connected session drops.
- `branchQueueSize` opts SQL fan-out into independent bounded queues. A full
  branch drops its newest input. The rule counts admission to all branches.
  Per-action counters show the later outcomes. Queued work is volatile and
  may be lost on cancellation or process exit. Durable rules reject this mode.
- The failure cache applies `maxCacheBytes` to serialized JSONL bytes across RAM
  and disk. A partially consumed page counts until the final record is released.
  `maxCacheAgeMs` measures time since admission. Use `cacheFullPolicy` with
  `dropOldest` or `dropNewest`. The cache cannot guarantee durability of
  in-memory records across a crash. The byte limit excludes allocator overhead.
- `retryPolicy` requires `maxAttempts` including the first attempt, `deadlineMs`
  and `attemptTimeoutMs`. Optional `initialBackoffMs`, `maxBackoffMs` and
  `jitterRatio` control pacing. Use idempotent destinations for retries.
  HTTP 408, 429 and server errors may retry within the remaining deadline.
  Disk replay reserves an attempt by atomically replacing the remaining page
  before sending. A process crash can consume a slot before the request leaves.
  Failed writes defer replay. Volatile entries retain the existing RAM limits.

## Suggested alerts

Inspect `/rules/{id}/status` for subscription and output readiness and use
`/metrics` for these starting points. Tune thresholds to each deployment.

| PromQL condition | Hold time | Interpretation |
| --- | --- | --- |
| `rekuiper_delivery_oldest_age_ms > 30000` | 1m | Cached work has stalled |
| `increase(rekuiper_delivery_overflow[5m]) > 0` | 0m | Cache capacity has caused loss |
| `increase(rekuiper_delivery_branch_dropped[5m]) > 0` | 0m | A fan-out branch rejected work |
| `increase(rekuiper_delivery_ambiguous[5m]) > 0` | 0m | Check for duplicate or missing sends |
| `rekuiper_delivery_mqtt_ready == 0` | 1m | Check the broker for an expected running rule |

`lag_records` combines failure-cache and isolated-branch queue depths in
records, excluding in-flight work. `confirm_us` is the last confirmation time.
Rule and action index identify destinations. No topic, payload, client ID or
error text is used as a metric label.
