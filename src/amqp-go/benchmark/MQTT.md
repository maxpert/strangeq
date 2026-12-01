# MQTT 5 benchmark suite

`mqtt_bench.py` runs [EMQX eMQTT-Bench 0.6.4](https://github.com/emqx/emqtt-bench/releases/tag/0.6.4) and collects its Prometheus counters and latency histogram. It follows the workload comparisons in [EMQ Open MQTT Benchmark Suite](https://github.com/emqx/mqttbs) and supports MQTT over TCP and WebSockets. The runner requires Python 3.8 or later and a running broker. It does not install tools, start brokers, or write benchmark traffic without being invoked.

## Run a comparison

Enable MQTT and the WebSocket listener in the broker config. On StrangeQ, provision a test user with publish and subscribe permissions for `strangeq-bench/#` through the management API. Use a dedicated test broker and credentials, especially for saturation or persistent-session profiles. The external generator accepts the password as a process argument, so use a test-only password.

Run these from the Go module directory with the publisher and subscriber generators on the same machine. Both tools in a comparison must use the same settings, including TLS, cluster placement, durability, topic ACLs, and the bridge setting. Record the build identifier, machine and network configuration with the JSON results. Keep generator CPU and network headroom when measuring broker capacity.

```sh
# Delivery check with a finite count and sequence checking on each subscriber.
MQTT_BENCH_PASSWORD=example python3 benchmark/mqtt_bench.py \
  --tool /path/to/emqtt_bench --username bench --transport tcp ws \
  --qos 0 1 2 --messages 1000 --interval-ms 2

# Paced comparison and an unrestricted run with 4 publishers, 1 subscriber.
MQTT_BENCH_PASSWORD=example python3 benchmark/mqtt_bench.py \
  --tool /path/to/emqtt_bench --username bench --transport tcp ws \
  --qos 0 1 2 --size 128 1024 --publishers 4 --subscribers 1 \
  --inflight 16 --interval-ms 4 2 1 0 --warmup 10 --duration 30 > mqtt-live.jsonl

# Cross-node MQTT QoS 1 and durable shared QoS 2 on a provisioned cluster.
MQTT_BENCH_PASSWORD=example python3 benchmark/mqtt_bench.py \
  --tool /path/to/emqtt_bench --username bench --host broker-a --sub-host broker-b \
  --qos 1 --interval-ms 2 --publishers 4
MQTT_BENCH_PASSWORD=example python3 benchmark/mqtt_bench.py \
  --tool /path/to/emqtt_bench --username bench --host broker-a --sub-host broker-b \
  --qos 2 --interval-ms 2 --publishers 4 --subscribers 4 --shared --session-expiry 60
```

Each profile has a fresh topic and starts after its subscribers connect. `--size` includes timestamp and optional sequence headers. Use `--tcp-sub-port` or `--ws-sub-port` for different ports on the receiving node. For local fanout increase `--subscribers` without `--shared`. With `--shared`, subscribers use one shared group and the expected steady aggregate is one receipt per successful publication.

For the session-scaling comparison, repeat the same run with different numbers of unrelated sessions preloaded on the same broker. To isolate transport overhead keep the MQTT placement and options identical. HTTP publishing and SSE use separate endpoints and counters and are outside the MQTT transport suite.

The broker also has a focused Go benchmark for offline matching with 100 and 10,000 subscribed sessions. It uses a local state machine and excludes network and Raft time.

```sh
go test ./mqtt -run '^$' -bench '^BenchmarkMatchOfflineWithUnrelatedSessions$' -benchmem
```

## Read the results

- `subscriber_receipts_s` is the aggregate client receive rate inside the steady window. In regular fanout use `subscribers × publisher rate` as the expected aggregate. A gap can reflect loss or messages still queued at the window boundary. The unrestricted QoS 0 case can drop messages when a subscriber is slower than the publisher.
- `publisher_completions_s` counts successful MQTT responses at QoS 1 (`PUBACK`) and 2 (`PUBCOMP`). QoS 0 only reports writes. `target_publish_s` is the scheduled rate for a nonzero interval, and overruns show where the generator fell behind. eMQTT-Bench 0.6.4 uses synchronous publishes in its standard workload, so scale publisher clients to increase concurrency. Its configured in-flight cap is still reported with each run.
- The latency percentiles are **upper bounds of the eMQTT-Bench histogram buckets** in milliseconds. Use sustained delivery rate and latency across repeated profiles to judge capacity. A five-second loopback run is a smoke comparison.
- `--messages` checks a finite delivery count and uses the generator’s per-subscriber sequence checker. Use one publisher and regular subscriptions in this mode. It is a functional check, and no steady-state rates are reported for it. Steady profiles count receipts and do not deduplicate by message ID.

The [AMQP perf harness](README.md) remains the reference for AMQP-specific workloads.

## Pipelined persistent QoS 1

`mqtt-window-bench` sends a fixed window of MQTT 5 QoS 1 messages per publisher
over TCP. It uses one persistent subscriber and `-size` byte payloads (1 KiB by
default; `-size 65536` for 64 KiB). Use the same publisher count, window, size
and offered rate on both brokers.

```sh
MQTT_BENCH_USERNAME=bench MQTT_BENCH_PASSWORD=example \
  go run ./cmd/mqtt-window-bench -endpoint 127.0.0.1:1883 \
  -publishers 4 -window 32 -rate 18000 -warmup 2s -duration 30s
```

The JSON result reports successful PUBACKs and unique deliveries separately.
It checks each publisher's sequence through the drain deadline, records
missing, duplicate, and out-of-order deliveries, and exits with an error if
delivery verification fails. Use `-random-body` for a reproducible
pseudorandom body that the subscriber verifies byte for byte. Use the same
body option on both brokers. Use the steady-window delivery rate for
sustainable throughput and the work-plus-drain rate for runs that build a
backlog. `p50_ms` and `p99_ms` are nearest-rank publish-to-delivery
latencies of the steady-window deliveries. Use `-rate 0` to explore saturation. Sample broker RSS separately at the
same cadence for each broker.

## RabbitMQ head-to-head

See the [recorded comparison](../../../docs/BENCHMARKS.md#mqtt-5-head-to-head)
for delivery rates, RSS, and crash results.

Enable `rabbitmq_mqtt` and `rabbitmq_web_mqtt` on a dedicated RabbitMQ node. Use `web_mqtt.ws_path = /mqtt` to match the path used by eMQTT-Bench. Compare QoS 0 and 1 with ordinary subscriptions, the same session expiry, the same publisher and subscriber counts, and identical broker CPU and memory allocations. For RabbitMQ in a memory-limited container, set an absolute memory alarm below the container limit and record it with the run.

The comparison used `--size 1024 --transport tcp ws --qos 0 1 --publishers 32 --interval-ms 1 --session-expiry 0 --warmup 2 --duration 8` for live traffic. For a persistent subscriber, use `--qos 1 --publishers 4 --session-expiry 60` with the other options held constant. The two profiles offer 32,000 and 4,000 publishes per second, respectively. To find sustainable capacity, increase the offered rate and check that receiver throughput keeps up without queues or tail latency continuing to grow.

Collect the broker process's RSS during the measurement interval. On Linux, read `VmRSS` from `/proc/<broker-pid>/status`. Sample both brokers at the same cadence. Report subscriber receipts separately from publisher completions and treat a growing gap or rising latency as overload.

For a restart check, use a persistent QoS 1 subscriber and fixed message IDs. Collect successful publisher acknowledgments, stop the broker process without a graceful shutdown, then reconnect with the same client ID and clean start disabled. Check session presence, missing IDs, and duplicate IDs. Run once with the subscriber disconnected at publish time and once with it connected and withholding subscriber acknowledgments.
