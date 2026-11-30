# perftest

For MQTT 5 throughput over TCP and WebSockets, see the [MQTT benchmark suite](MQTT.md).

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
| `-size` | 1024 | Message body size in bytes |
| `-body` | `default` | `default` (zero-filled) or `random` (unique high-entropy body per message) |
| `-durable` | false | Durable queues and persistent messages |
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
| `-queue-type` | (empty) | `x-queue-type` on every queue (`classic` or `quorum`). With `-dlx`, `quorum` or empty also sets `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish` |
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
Consumer latency  p50=…  p75=…  p95=…  p99=…  p99.9=…
Confirm latency   p50=…  p75=…  p95=…  p99=…  p99.9=…
```

`Consumed` is the receive rate inside the publish window. `Delivered` counts every
delivery, including the drain after the window. `Lost` is published minus delivered at
the drain deadline. A backlog still queued at that deadline shows up as lost, so give
saturating runs a long `-drain-timeout` (the published numbers use 180 s). `Published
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
