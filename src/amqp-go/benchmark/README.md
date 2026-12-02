# perftest

For MQTT 5 throughput over TCP and WebSockets, see the [MQTT benchmark suite](MQTT.md).

## Go benchmarks for broker hot paths

Run these from `src/amqp-go` with other broker load stopped. Use the same Go
version and filesystem for both revisions. Capture several runs and use
`benchstat` to compare throughput, time, and allocations.

```bash
go test ./mqtt -run '^$' \
  -bench '^Benchmark(PublishEncode1KiB|PublishRead1KiB|TopicMatch|WSFrameRoundTrip)$' \
  -benchtime=200ms -benchmem -count=5
```

The MQTT benchmarks cover 1 KiB QoS 1 PUBLISH encode and read, subscription
matching, and WebSocket framing. These cases keep the journal and network outside
the timed section.

```bash
go test ./server -run '^$' \
  -bench '^Benchmark(AMQPDeliveryAck1KiB|AMQPPublisherConfirmFold|ProcessCompleteMessage)$' \
  -benchtime=200ms -benchmem -count=5
```

The AMQP benchmarks measure small-message delivery encoding and delivery-tag
settlement, publisher-confirm bookkeeping, and the handler for a complete
publish. The confirm benchmark isolates the per-channel acknowledgment state.

```bash
go test ./server -run '^$' -bench '^BenchmarkClusterQueueBatchLifecycle$' \
  -benchtime=120x -benchmem -count=5
```

The shared queue benchmark publishes, claims, and acknowledges 1 KiB messages
in batches of 1, 4, and 16. The memory case runs the real queue state machine
directly. The barrier case runs the same broker API against one local Raft
shard and its journal. The assignment-barrier case uses the same durability
and reads deliveries that publish and settlement assigned in their own Raft
writes. Each iteration completes a batch. Use `msg/s` and
`syncs/msg` to compare batch sizes, and `sync-ns/msg` to measure time inside
the journal's physical sync calls. The benchmark excludes network transport.

```bash
go test ./server -run '^$' -bench '^BenchmarkClusterQueueBatchLifecycle$/^barrier$/^4msg$' \
  -benchtime=500x -cpuprofile=/tmp/strangeq-queue.cpu \
  -trace=/tmp/strangeq-queue.trace -o /tmp/strangeq-server.test
go tool pprof -top /tmp/strangeq-server.test /tmp/strangeq-queue.cpu
go tool trace -pprof=syscall /tmp/strangeq-queue.trace > /tmp/strangeq-queue.syscall
go tool pprof -top /tmp/strangeq-queue.syscall
```

## AMQP load generator

`cmd/perftest` is a load generator for any AMQP 0.9.1 broker. It uses
[amqp091-go](https://github.com/rabbitmq/amqp091-go). Producers and consumers run on
separate connections, and consumers use manual acks with a QoS prefetch unless you pass
`-autoack`. It's the client behind the published
[StrangeQ vs RabbitMQ numbers](../../../docs/BENCHMARKS.md), which also lists the exact
flags for each workload.

## Quick start

From `src/amqp-go`, start a broker:

```bash
go run ./cmd/amqp-server
```

In a second terminal, also from `src/amqp-go`:

```bash
# 1 producer / 1 consumer, 1 KiB, 20 seconds
go run ./cmd/perftest -url amqp://guest:guest@localhost:5672/ \
  -durable -confirm -producers 1 -consumers 1 -size 1024 -duration 20s

# 10 producers / 10 consumers over 10 queues, random bodies
go run ./cmd/perftest -url amqp://guest:guest@localhost:5672/ \
  -durable -confirm -body random -producers 10 -consumers 10 -queues 10 -duration 20s
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `-url` | `amqp://guest:guest@localhost:5672/` | AMQP connection URI |
| `-producers` | 1 | Producer goroutines |
| `-consumers` | 1 | Consumer goroutines |
| `-duration` | 30s | Publish window |
| `-drain-timeout` | 30s | How long to drain the backlog after the publish window before counting the rest as lost |
| `-size` | 1024 | Message body size in bytes. The body starts with its publish time in Unix nanoseconds, so sizes below 8 are sent as 8 bytes |
| `-body` | `default` | `default` (zero-filled) or `random` (unique high-entropy body per message) |
| `-durable` | true | Durable queues and persistent messages. `-durable=false` declares non-durable, non-exclusive queues, which RabbitMQ 4.3+ and StrangeQ refuse unless `deprecated_features.permit.transient_nonexcl_queues` is set |
| `-persistent` | follows `-durable` | Persistent messages, set on its own. `-durable -persistent=false` sends transient messages to a durable queue |
| `-confirm` | false | Publisher confirms. The run fails if any publish is never confirmed |
| `-confirm-grace` | 15s | How long to wait for outstanding confirms after the run |
| `-outstanding` | 1000 | Max unconfirmed publishes per producer (0 = unbounded) |
| `-prefetch` | 100 | Consumer QoS prefetch count |
| `-autoack` | false | Consume with auto-ack |
| `-multiack` | 1 | Ack with `multiple=true` every N deliveries (N <= prefetch) |
| `-rate` | 0 | Per-producer publish rate in msgs/s (0 = unlimited) |
| `-prefill` | 0 | Consume-only run: publish exactly N confirmed messages first, then consume them with no producers |
| `-queue` | `perf-test` | Queue name |
| `-queues` | 1 | Number of queues (`<queue>-1` to `<queue>-N`). Producers and consumers are spread round-robin |
| `-exchange` | (empty) | Exchange name (empty = default exchange) |
| `-fanout` | false | Bind all queues to one fanout exchange (`-exchange`, default `<queue>-fanout`) and publish to it |
| `-dlx` | false | Dead-lettering run: each source queue dead-letters to `<queue>-dlq-i`, source consumers reject without requeue, DLQ consumers ack, and the run reconciles confirmed messages against DLQ deliveries. Needs `-durable` and `-confirm` |
| `-dlq-consumers` | 0 | DLQ consumers with `-dlx` (0 = same as `-consumers`) |
| `-queue-type` | (empty) | `x-queue-type` on every queue (`classic`, `quorum` or `stream`). With `-dlx`, `quorum` also sets `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish`. A stream needs `-durable`, manual acks and `-prefetch` > 0, takes no `-dlx`, and every consumer reads its whole stream, so `-consumers` must be a multiple of `-queues` |
| `-stream-offset` | (empty) | `x-stream-offset` for stream consumers: `first`, `last`, `next`, an absolute offset, or an interval such as `1h` (empty sends none, which RabbitMQ reads as `next`). `-prefill` on a stream needs `first` |
| `-rss-pid` | 0 | Broker process id whose RSS is sampled every second; the summary adds `Broker RSS : peak … last …`, and a failed sample fails the run |
| `-role` | `all` | `all`, `producer` or `consumer`, so the two sides can run as separate processes on the same queues |

## Output

The command prints per-second rates followed by a summary.

```
[Ns]  sent: N/s  recv: N/s  lat p50=… p95=… p99=…
=== SUMMARY (Ns) ===
Published : N total  |  N avg/s
Consumed  : N in window  |  N avg/s
Delivered : N total  (after drain)
Lost      : N (N.NN%)
Confirmed : N total  |  N avg/s  (unconfirmed: N, nacked: N)
Consumer latency  p50=…  p75=…  p95=…  p99=…  p99.9=…  max=…
Confirm latency   p50=…  p75=…  p95=…  p99=…  p99.9=…  max=…
```

Consumer latency is publish to consume, from the nanosecond publish time the
producer writes into the first 8 bytes of every body, as RabbitMQ PerfTest does;
the AMQP `timestamp` property only carries whole seconds. It works against any
broker. With `-role` split across hosts it also includes their clock offset.

`Consumed` is the receive rate inside the publish window. `Delivered` counts every
delivery, including the drain after the window. `Lost` is published minus delivered at
the drain deadline. A backlog still queued at that deadline shows up as lost, so give
saturating runs a long `-drain-timeout` (the published numbers use 180 s). Any loss
fails the run with exit code 1. `Published
avg/s` can include messages the broker buffered rather than delivered, so read the
per-second `recv` series for steady throughput. With `-dlx` the summary adds rejected,
DLQ and reconcile lines.

A clean run doesn't prove restart or failover safety. It shows the broker confirmed and
delivered everything in that run.

## Against RabbitMQ

Use a separate port so StrangeQ can stay on 5672. With Docker:

```bash
docker run -d --rm --name rabbitmq-bench -p 127.0.0.1:5673:5672 rabbitmq:4.4.0
go run ./cmd/perftest -url amqp://guest:guest@localhost:5673/ \
  -durable -confirm -producers 10 -consumers 10 -duration 20s
docker stop rabbitmq-bench
```

On macOS with Homebrew RabbitMQ, `scripts/local_rabbitmq.sh` starts a 1-node or 3-node
RabbitMQ without touching its services. See [Benchmarks](../../../docs/BENCHMARKS.md#run-it-yourself).

perftest declares its queues, and with `-fanout` the fanout exchange and bindings. For
any other nonempty `-exchange`, declare the exchange and bind each queue to it with the
queue name as routing key first. Use fresh queues for each run, since a leftover backlog
skews the numbers.

The [cluster comparison runner](CLUSTER_COMPARISON.md) is a separate harness that drives
RabbitMQ's Java PerfTest against both brokers.

## Benchmark matrix

`benchmark/matrix.py` runs StrangeQ and RabbitMQ 4.4 head to head with the same Go
clients (`cmd/perftest`, `cmd/mqtt-window-bench`) on the host. It needs Docker
(linux/arm64), Go and `htpasswd`. It builds the broker and the clients from this tree.

```sh
python3 benchmark/matrix.py list                      # the cells
python3 benchmark/matrix.py run --out /path/results   # 6 runs per cell
python3 benchmark/matrix.py run --out /path/smoke --runs 1 --duration 5 \
  --mqtt-duration 4 --prefill-scale 0.05 --cells 'single-amqp-1p1c-1k$|single-mqtt-1pub-1k$'
python3 benchmark/matrix.py summarize --out /path/results
```

Every run starts fresh containers from `rabbitmq:4.4.0` (StrangeQ runs its static
binary as the entrypoint) on fresh named volumes, with `--cpuset-cpus 0-3 --memory 2g`,
and removes them afterwards. Single node compares StrangeQ `storage.durability: process`
with RabbitMQ classic queues. The cluster compares three StrangeQ `barrier` voters with a
three-node RabbitMQ cluster and quorum queues. The three containers of a cluster share
one network namespace, so peers talk over loopback, and each node gets its own cpuset
(`--cluster-cpusets`, default 0-3, 4-7 and 8-11). Passes alternate which broker goes
first. A run that loses, duplicates, reorders, leaves unconfirmed messages or exits
non-zero is recorded as failed, excluded from the statistics, and fails its cell.

Output: `results.jsonl` (one row per run, with load and disk free at both ends),
`raw/` (client output), `meta.json` (git SHA, image digest, binary hashes, configs)
and `summary.md` (median, range and CV per broker, SQ/RMQ ratio, WIN above 1.05,
LOSS below 0.95, and whether the run ranges overlap). RSS is the peak VmRSS of the
broker process on both sides (`amqp-server`, `beam.smp`), summed over the cluster nodes.
Latency is scored only on rate-capped cells. The unit tests run with
`python3 -B -m unittest discover -s benchmark -p test_matrix.py`.
