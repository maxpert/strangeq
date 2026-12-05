# StrangeQ

A message broker for AMQP 0-9-1 and MQTT, written in Go, built to replace RabbitMQ without changing your clients.

[![Build Status](https://github.com/maxpert/strangeq/actions/workflows/build.yml/badge.svg)](https://github.com/maxpert/strangeq/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

StrangeQ is a single binary that serves AMQP 0-9-1 and MQTT 3.1.1 and 5.0, with HTTP publish and Server-Sent Events alongside. Existing RabbitMQ client libraries connect to it unchanged. The same binary runs as one node or as a replicated cluster, and a running single node can be promoted to a cluster without dropping connections. Its goal is RabbitMQ's behaviour at higher throughput and a fraction of the memory.

## Why StrangeQ

- **Lower latency at the highest rate RabbitMQ sustains.** Held at RabbitMQ 4.4's own maximum rate for each workload, StrangeQ's median publisher confirm arrives sooner in all five AMQP workloads measured: 108 times sooner for 1 KiB messages on one node, 14 times sooner for 1 KiB messages on a 3-node cluster, and 1.25 to 3.77 times sooner for 64 KiB AMQP messages on a cluster. RabbitMQ is at its limit at that rate, so part of its latency is queueing. The [results](#results-against-rabbitmq-44) explain this and show the two p99s where StrangeQ is level or behind.
- **Throughput.** 1.26x to 3.06x RabbitMQ's message rate at maximum load in the five AMQP workloads measured: 265,604 persistent, confirmed 1 KiB messages per second on one node, and 91,202 per second on a replicated 3-node cluster.
- **Memory.** StrangeQ stays at roughly 120 to 520 MiB per node in every workload measured. At maximum rate that is 1.5x to 4.2x less than RabbitMQ per node, and 14x less in the 3-node 1 KiB workload, where RabbitMQ's queue was growing.
- **One engine, one binary.** Single node and cluster share the same code and data format. Going from one node to three needs a config change and `SIGHUP`, not a migration.
- **Drop-in clients.** Standard AMQP 0-9-1 and MQTT 3.1.1 and 5.0 client libraries work without changes, and the management API and definitions format follow RabbitMQ's. See the [known differences](#status-and-compatibility) and the [MQTT support matrix](docs/MQTT.md#support-matrix).
- **MQTT, HTTP and AMQP in one broker.** No plugin to enable and no second service to run.

## Results against RabbitMQ 4.4

Both brokers ran on the same Mac, with their data on the same RAM disk, driven by RabbitMQ's own load generators with the same flags (PerfTest for AMQP, omq for MQTT 3.1.1). Each comparison pairs brokers by what a confirm waits for:

- **Single node:** StrangeQ with `storage.durability: process` against RabbitMQ classic queues. `process` is opt-in and single-node only: a confirm survives a broker crash but not an OS crash. Neither broker syncs to disk before the confirm.
- **3-node:** StrangeQ with the default `barrier` durability against RabbitMQ quorum queues. With `barrier`, a confirm means a majority of nodes have synced the message to disk, as with a quorum queue.

**Latency.** For AMQP, the time from publish to the publisher confirm. For MQTT, the time from publish to PUBACK. RabbitMQ ran first, uncapped, and StrangeQ was then held at the highest rate RabbitMQ sustained on that workload. RabbitMQ is at its limit at that rate and StrangeQ is not: in the 1 KiB rows about 800 of the client's 1,000 allowed unconfirmed publishes were outstanding on RabbitMQ, so most of its latency there is time queued in the client's confirm window. In the MQTT row both brokers were capped at 1,000 msg/s. Milliseconds, lower is better.

| Workload | Rate (msg/s) | RabbitMQ p50 / p99 | StrangeQ p50 / p99 | RabbitMQ ÷ StrangeQ, p50 / p99 |
|---|---:|---:|---:|---:|
| Single node, AMQP, 1 KiB | 85,512 | 9.000 / 12.340 | **0.083 / 0.290** | 108 / 42.6 |
| Single node, AMQP, 64 KiB | 24,711 | 0.270 / 1.492 | **0.107** / 1.497 | 2.52 / 0.997 |
| 3-node, AMQP, 1 KiB | 47,464 | 16.415 / 32.813 | **1.169 / 1.846** | 14.0 / 17.8 |
| 3-node, AMQP, 64 KiB, 1 producer / 1 consumer | 10,731 | 2.070 / 6.131 | **1.650 / 3.370** | 1.25 / 1.82 |
| 3-node, AMQP, 64 KiB, 4 producers / 4 consumers | 14,314 | 12.182 / 36.400 | **3.234 / 6.994** | 3.77 / 5.20 |
| 3-node, MQTT 3.1.1 QoS 1, 64 KiB | 1,000 | 0.427 / **0.673** | **0.404** / 0.742 | 1.06 / 0.91 |

StrangeQ's median is lower in every row. Its p99 is lower in four of the five AMQP rows. In the single-node 64 KiB row the p99s are level (1.497 against 1.492 ms, within 0.5%), and in the MQTT row StrangeQ's PUBACK p99 is 10% behind RabbitMQ's (0.742 against 0.673 ms). In the 3-node 1 KiB row RabbitMQ confirmed 46,568 to 48,360 msg/s but delivered only 28,664 to 30,778, so its queue grew by about a million messages a minute. StrangeQ was held at RabbitMQ's confirm rate and delivered all of it.

**Throughput and memory.** Throughput is messages delivered per second with each broker uncapped. Memory is peak resident memory per node; a range covers RabbitMQ's two runs and the nodes of a cluster.

| Workload | StrangeQ msg/s | RabbitMQ msg/s | Throughput | StrangeQ peak RSS (MiB) | RabbitMQ peak RSS (MiB) | Memory |
|---|---:|---:|---:|---:|---:|---:|
| Single node, AMQP, 1 KiB | 265,604 | 84,236-86,788 | 3.06x | 151 | 224-225 | 1.5x lower |
| Single node, AMQP, 64 KiB | 33,059 | 23,754-25,667 | 1.29x | 381 | 1,598-1,621 | 4.2x lower |
| 3-node, AMQP, 1 KiB | 91,202 | 28,664-30,778 delivered, 46,568-48,360 confirmed | 1.89x | 163-174 | 2,376-3,431 | 14x lower |
| 3-node, AMQP, 64 KiB, 1 producer / 1 consumer | 17,269 | 10,716-10,747 | 1.61x | 361-393 | 885-961 | 2.3x lower |
| 3-node, AMQP, 64 KiB, 4 producers / 4 consumers | 18,183 | 14,209-14,419 | 1.26x | 424-514 | 1,116-1,243 | 2.2x lower |

Each ratio compares StrangeQ's result with RabbitMQ's better one: its higher rate, and its lowest node's memory against StrangeQ's highest. In the 3-node 1 KiB row the throughput ratio is against the rate RabbitMQ confirmed; against the rate it delivered it is 2.96x. RabbitMQ's memory in that row includes its growing backlog. The MQTT throughput comparison, where RabbitMQ's runs stopped early, is in the [benchmark details](docs/BENCHMARKS.md#rabbitmq-44-head-to-head-december-2026).

All of this ran on one machine over loopback and on a RAM disk, with the 3-node clusters as three processes on it. It has not yet been confirmed on separate server hosts or SSDs. [docs/BENCHMARKS.md](docs/BENCHMARKS.md#rabbitmq-44-head-to-head-december-2026) has the full method, every setting, and the commands to rerun it.

## Features

**Protocols**

- AMQP 0-9-1 with direct, fanout, topic and headers exchanges, exchange-to-exchange bindings and alternate exchanges.
- Publisher confirms, `mandatory` returns, acks, nacks and rejects, `basic.qos` prefetch, transactions, and consumer cancel notifications.
- Message TTL, queue expiry, length limits with `drop-head`, `reject-publish` and `reject-publish-dlx` overflow, and [dead-letter exchanges](docs/DEAD_LETTERING.md) with `x-death` headers, at-least-once or at-most-once.
- MQTT 3.1.1 and 5.0 over TCP, TLS and WebSockets: QoS 0, 1 and 2, shared subscriptions, retained messages, Last Will, and session takeover. See the [MQTT support matrix](docs/MQTT.md#support-matrix).
- HTTP publish and Server-Sent Events subscriptions, and optional bridging between AMQP and MQTT topics.

**Durability**

- `process`: a confirm survives a broker process crash. No disk sync before the confirm. Single-node only.
- `barrier` (default): a confirm survives a process crash and an OS crash.
- `flush`: as `barrier`, and on macOS it uses `F_FULLFSYNC` so a confirm also survives power loss. On Linux it is the same as `barrier`.

**Clustering**

- Raft replication with up to three voting replicas per shard. A shard keeps committing while one replica is down.
- Clients connect to any node.
- Rolling upgrades, with drain, remove and leader-balance operations.

**Management and observability**

- A management API and web UI on port 15672, off by default.
- Prometheus metrics and a `/health` readiness probe on port 9419, off by default.
- Memory and disk alarms that raise `connection.blocked`.

**RabbitMQ compatibility**

- A subset of the RabbitMQ 4.4 management HTTP API, including definitions import and export (with a dry-run mode).
- Users carry RabbitMQ-style `password_hash` and `hashing_algorithm`, and `POST /api/auth/hash_password` produces the default salted SHA-256 form.
- Configure, write and read permissions per user.
- Users, permissions and MQTT topic ACLs can be provisioned at runtime over the HTTP API. Changes are replicated to every cluster node and enforced on MQTT publish and subscribe.
- Tested with pika, amqplib and amqp091-go. An opt-in [interop suite](src/amqp-go/docs/rabbitmq-tests.md) runs the same checks against a real RabbitMQ.

## Quick start

Download an archive for your OS and architecture from the [releases page](https://github.com/maxpert/strangeq/releases) (see the [quick start](QUICKSTART.md#pre-built-binary)), or build from source. Release archives from v0.16.0 on include the Raft journal, clustering and MQTT. To build, you need the Go version declared in [go.mod](src/amqp-go/go.mod).

```sh
git clone https://github.com/maxpert/strangeq.git
cd strangeq/src/amqp-go
go build -o amqp-server ./cmd/amqp-server
```

### Single node

```sh
./amqp-server
```

The broker listens on `127.0.0.1:5672` and stores data in `./data/cluster`. Authentication is off by default and everything binds to loopback. Point any AMQP 0-9-1 client at `amqp://127.0.0.1:5672/`. See the [client examples](CLIENT_EXAMPLES.md) for Python, Node.js and Go, and [authentication](docs/AUTHORIZATION.md) and [TLS](docs/TLS.md) before exposing it.

### Three-node cluster

Create a shared peer token, then write one config per node.

```sh
umask 077
openssl rand -base64 32 | tr -- '+/' '-_' | tr -d '=\n' > peer.token
```

`node-1.yaml` (use `node_id` 2 and 3, ports 5673 and 5674, peer ports 7662 and 7663, and their own `path` for the others):

```yaml
network:
  address: "127.0.0.1:5672"
storage:
  path: "./node-1-data"
cluster:
  id: "example"
  node_id: 1
  peer_address: "127.0.0.1:7661"
  seeds: ["1@127.0.0.1:7661", "2@127.0.0.1:7662", "3@127.0.0.1:7663"]
  token_file: "./peer.token"
  allow_loopback_plaintext: true
```

```sh
for i in 1 2 3; do ./amqp-server --config node-$i.yaml --initialize-cluster; done
for i in 1 2 3; do ./amqp-server --config node-$i.yaml & done
```

`allow_loopback_plaintext` is for local tests only. Across hosts, configure peer TLS. To start from one node and add peers later, or to run the ready-made three-node demo, see the [clustering guide](docs/CLUSTERING.md) and [`examples/cluster-demo`](src/amqp-go/examples/cluster-demo/README.md).

## How clustering works

StrangeQ uses one storage engine for every deployment: a segmented, Raft-replicated journal. A node started without `cluster.id` is a single-node cluster, so there is no separate standalone code path.

- **Shards.** Queues are spread over a fixed number of shards (32 by default, 1 to 1024, fixed for the life of the cluster). Each shard is its own Raft group, built on etcd's Raft library, with up to three voting replicas. A node routes each queue operation to the shard that owns the queue.
- **Shared journal.** Each node keeps one journal that all of its shard groups write to, capped by `cluster.journal_quota_bytes` (8 GiB by default). Space is reclaimed as messages are acknowledged.
- **Confirms.** With `barrier` durability a publisher confirm means the message reached a majority of the shard's replicas, each of which has synced it to disk. A publish is stored at most once per queue while its channel stays open, across leader changes and lost replies. After a leader failure the broker asks the shard which messages it stored, confirms those and resends the rest.
- **Process and barrier.** `process` skips the disk sync and is available only to a single node that has never had peers. Turning on peers moves the node to full durability for good.
- **Failure and recovery.** If a shard's leader fails, a new one is elected and confirms and deliveries pause until it is. If a broker fails, clients reconnect to another node. Unacknowledged deliveries are redelivered, so consumers should be idempotent. Consumers with auto-ack are at-most-once.
- **Membership.** Peers authenticate with a shared token, and traffic between hosts requires TLS. New nodes join as learners, catch up, then vote. Retired node IDs are permanently tombstoned.

The [clustering guide](docs/CLUSTERING.md) covers setup, quorum and readiness, and the full configuration reference.

## Configuration and documentation

`./amqp-server --generate-config config.yaml` writes a file with every default, and `./amqp-server --config config.yaml` starts with it. Files layer over defaults, `AMQP_*` environment variables override files, and flags override both. `./amqp-server -h` lists the flags, and the commented [sample config](src/amqp-go/config.sample.yaml) explains each setting.

- [Quick start](QUICKSTART.md)
- [Clustering and the Raft journal](docs/CLUSTERING.md)
- [Management API and web UI](docs/MANAGEMENT.md)
- [Metrics and health](docs/METRICS.md)
- [Authentication and authorization](docs/AUTHORIZATION.md)
- [TLS](docs/TLS.md)
- [MQTT](docs/MQTT.md)
- [Dead-letter exchanges](docs/DEAD_LETTERING.md)
- [Benchmarks](docs/BENCHMARKS.md)
- [Changelog](CHANGELOG.md) and [security policy](SECURITY.md)

## Status and compatibility

StrangeQ is under active development. Known differences from RabbitMQ:

- Only the default virtual host `/` is accepted.
- `x-max-priority`, `x-priority`, `x-single-active-consumer` and `x-queue-mode` are accepted and ignored. `x-queue-type: stream` is refused. There are no policies, streams, federation or shovel.
- Prefetch by size is not supported, and a consumer holds at most 2000 unacknowledged deliveries.
- A publish routed to several queues commits per queue, so a failure can leave a partial fanout. A confirm-mode publisher receives `basic.nack`, as with RabbitMQ.
- Queues are placed on a fixed set of Raft shards (32 by default) chosen when the cluster is created, rather than one Raft group per quorum queue as in RabbitMQ. The shard count cannot be changed later.
- At-least-once dead letters with no route keep their journal space, and can fill the quota if nothing is bound to the dead-letter exchange.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report bugs through [GitHub Issues](https://github.com/maxpert/strangeq/issues) and vulnerabilities through the [security policy](SECURITY.md).

## License

[MIT](LICENSE).
