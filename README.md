# StrangeQ

StrangeQ is an AMQP 0.9.1 message broker written in Go, built as a drop-in
replacement for RabbitMQ. It's one binary. RabbitMQ client libraries connect to it
unchanged. Run it as a single node, or as a Raft cluster where each queue has up to
three replicas. With three, a queue keeps working when one node goes down.

[![Build Status](https://github.com/maxpert/strangeq/actions/workflows/build.yml/badge.svg)](https://github.com/maxpert/strangeq/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Why StrangeQ

It moves more messages than RabbitMQ 4.4 on the same hardware, with less memory, at the
same durability. Same laptop (Apple M4 Max, 16 cores, macOS 27.2.1), same Go client, same
settings, one broker at a time. Single node is StrangeQ `process` durability vs RabbitMQ
classic queues: neither syncs to disk before confirming. The 3-node cluster is StrangeQ
`barrier` durability vs RabbitMQ quorum queues: both sync on a majority before
confirming. Publisher confirms and manual acks everywhere, unique random bodies.

| Workload | StrangeQ msgs/s | RabbitMQ msgs/s | Ratio | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|---:|
| Single node, 1 KiB, 1 producer / 1 consumer | 124-127k | 94k | 1.32-1.35x | 72 / 257 |
| Single node, 64 KiB, 10 producers / 10 consumers, 10 queues | 27.9k | 24.9k | 1.12x | ~850 / 1,497 |
| Single node, 1 KiB, 16 producers / 16 consumers, 16 queues | 221.6k | 105.5k | 2.10x | 399 / 486 |
| 3-node cluster, 1 KiB, 1 producer / 1 consumer | 60.6k | 42.3k | 1.43x | ~320 / 10,109 |
| 3-node cluster, 64 KiB, 10 producers / 10 consumers, 10 queues | 8.28k | 4.0k | 2.07x | 1,567 / 3,839 |
| 3-node cluster, 64 KiB dead-lettering, 10 producers / 10 consumers (confirms/s) | 7.2-7.5k | 6.23k | 1.16-1.20x | 2,564-2,652 / 4,167 |

Throughput is the delivered rate. Cluster RSS is the sum of the three nodes, and `~`
marks an approximate reading. Every run ended with 0 lost and 0 unconfirmed messages.
The dead-lettering run also checked that every confirmed message reached a dead-letter
queue exactly once.

These are laptop runs, one to six runs per StrangeQ number and one per RabbitMQ number.
The 3-node clusters ran as three processes on one machine, so there's no network
between hosts in these numbers. [Benchmarks](docs/BENCHMARKS.md) has every workload,
the versions, run counts, the method, and the commands to rerun them yourself.

## Quick start

Download a [release binary](https://github.com/maxpert/strangeq/releases), check its
`.sha256` file, extract it, and run:

```sh
./amqp-server
```

The broker listens on `127.0.0.1:5672`, stores data in `./data`, and has authentication
off. Point any AMQP 0.9.1 client at it. The [client examples](CLIENT_EXAMPLES.md) cover
Python, Node.js and Go. Before you let remote clients in, set up
[authentication](docs/AUTHORIZATION.md) and [TLS](docs/TLS.md).

The v0.15.0 release predates the Raft journal and clustering. To try them, build from
source:

```sh
git clone https://github.com/maxpert/strangeq.git
cd strangeq/src/amqp-go
go build -o amqp-server ./cmd/amqp-server
```

Then start a single Raft node with this `local.yaml` and a fresh data directory:

```yaml
storage:
  path: "./raft-data"
cluster:
  local: true
```

```sh
./amqp-server --config local.yaml
```

You can add peers to that node later. [Quick start](QUICKSTART.md) has more, and
[Clustering](docs/CLUSTERING.md) walks through a 3-node setup.

## Two storage engines

**Standalone** is what a plain `amqp-server` start uses. It has the widest AMQP feature
set.

**Raft journal** turns on with `cluster.local: true` (one node) or a cluster config. It's
the engine that clusters and the one the benchmarks measure. It supports fewer AMQP
features today (see [Limitations](#limitations)).

The two use different data formats. Standalone data isn't imported into the Raft
journal.

## Features

### AMQP 0.9.1

- Direct, fanout, topic and headers exchanges. Exchange-to-exchange bindings
  (standalone).
- Durable and non-durable queues. Exclusive, auto-delete and server-named queues
  (exclusive and auto-delete are standalone only).
- Publisher confirms, `mandatory` returns, consumer acks, nacks and rejects with
  requeue, `basic.get`, `basic.recover`, `basic.qos` prefetch, consumer cancel
  notifications, heartbeats.
- Transactions: `tx.select`, `tx.commit`, `tx.rollback` (standalone).
- Message TTL (`x-message-ttl`, per-message `expiration`) and queue expiry
  (`x-expires`) (standalone).
- Queue length limits: `x-max-length`, `x-max-length-bytes`, with `x-overflow`
  `drop-head` or `reject-publish` (standalone).
- [Dead-letter exchanges](docs/DEAD_LETTERING.md) with `x-death` headers, at-most-once
  or at-least-once. Standalone dead-letters on reject, TTL expiry and length limits.
  The Raft journal dead-letters rejections, at-least-once.
- Memory and disk alarms with `connection.blocked`. Off by default on standalone, on by
  default on the Raft journal, which also alarms when its journal nears its quota.

### Storage and durability

`storage.durability` picks what a publisher confirm survives:

- `barrier` (default): process crash and OS crash. Uses `F_BARRIERFSYNC` on macOS and
  `fdatasync` on Linux.
- `flush`: power loss too, with `F_FULLFSYNC` on macOS. Same as `barrier` on Linux.
- `process`: process crash while the OS stays up. No disk sync before the confirm.
  Single Raft node only.
- `none`: standalone only (the Raft journal treats it as `barrier`). No sync, so a
  process crash can lose confirmed messages.

On the Raft journal each node keeps at most `cluster.journal_quota_bytes` of journal
(8 GiB by default) and reclaims space as messages are acked.

### Clustering

- Raft (etcd's library) with queues spread over a fixed set of shards (32 by default).
  Each shard has up to 3 voting replicas.
- Clients connect to any node. The node routes each queue operation to its shard.
- Publisher confirms mean the message is on a majority of replicas. A leader change
  doesn't duplicate a published message while its channel stays open.
- Start with one node and add peers later with a config change and SIGHUP, or start
  with up to three seed nodes.
- Peers authenticate with a shared token. Traffic between hosts requires TLS.

See [Clustering](docs/CLUSTERING.md).

### Security

- SASL PLAIN and ANONYMOUS. Users live in a JSON file with bcrypt hashes, reloaded on
  SIGHUP.
- RabbitMQ-style configure, write and read permissions per user.
- TLS 1.2+ for clients, with optional mutual TLS.
- Host and user allow and block lists, and a limit on failed logins (5 per minute per
  address by default).
- Everything listens on loopback by default.

See [Authorization](docs/AUTHORIZATION.md), [TLS](docs/TLS.md) and the
[security policy](SECURITY.md).

### Operations

- [Management API and web UI](docs/MANAGEMENT.md): a subset of the RabbitMQ 4.4
  management API on port 15672, off by default. On a cluster it shows nodes and Raft
  groups.
- [Prometheus metrics and a `/health` readiness probe](docs/METRICS.md) on port 9419,
  off by default. pprof is opt-in.
- [systemd unit and config](deployment/systemd/README.md), and a
  [Prometheus and Grafana setup](scripts/README.md) for local monitoring.

## Configuration

`./amqp-server --generate-config config.yaml` writes a config file with every default.
Start with `./amqp-server --config config.yaml`. Files layer over the defaults, `AMQP_*`
environment variables override files, and flags override both. Run `./amqp-server -h`
for the flags. The commented [sample config](src/amqp-go/config.sample.yaml) explains
the settings and their defaults, with commented-out cluster examples. The full list of
cluster keys is in [Clustering](docs/CLUSTERING.md#configuration-reference).

## RabbitMQ compatibility

StrangeQ speaks AMQP 0.9.1 with RabbitMQ's extensions: publisher confirms, `basic.nack`,
consumer cancel notifications, `connection.blocked` and exchange-to-exchange bindings.
The examples and tests use pika, amqplib and amqp091-go. An opt-in
[interop suite](src/amqp-go/docs/rabbitmq-tests.md) runs the same checks against a real
RabbitMQ.

Known differences:

- Virtual hosts aren't isolated. Permissions take a vhost name, but every vhost shares
  one set of queues and exchanges. The Raft journal accepts only `/`.
- `x-max-priority`, `x-priority`, `x-single-active-consumer`, `x-queue-mode` and
  `x-queue-type` are accepted and ignored.
- Alternate exchanges aren't routed. Prefetch by size isn't supported, and global
  prefetch applies per consumer.
- No policies, streams, federation or shovel.
- On the Raft journal, a cancelled consumer's unacked messages go back to the queue
  right away instead of at channel close. More in
  [Behavior and limits](docs/CLUSTERING.md#behavior-and-limits).

## Limitations

The Raft journal refuses some features the standalone engine has: transactions,
exclusive and auto-delete queues, exclusive consumers, TTL and queue expiry, length
limits, at-most-once dead-lettering, auto-delete and alternate exchanges, and
exchange-to-exchange bindings. Using one returns an error instead of being silently
ignored.

Also on the Raft journal:

- At-least-once dead letters with no route wait on the source and keep their journal
  space. With nothing bound to the dead-letter exchange they can fill the quota. A
  dead-letter source can't also set a length limit.
- A publish to several queues commits per queue, so a failure can leave a partial
  fanout.
- The shard count is fixed for the life of a cluster. Nodes can't be removed or
  replaced yet.
- Upgrades stop and restart the whole cluster. There's no rolling upgrade and no
  downgrade: once a cluster runs this release, older builds refuse its data.
- Several `cluster.experimental_*` options exist. They're off by default and change the
  on-disk format. See [Experimental options](docs/CLUSTERING.md#experimental-options).

Clustered and `cluster.local` brokers export 27 `amqp_cluster_*` Prometheus metrics
covering the Raft node journal, shard leadership, entry cache, and queue-machine
deliveries (see [METRICS.md](docs/METRICS.md#cluster--raft-journal-amqp_cluster_)).

The published numbers come from one laptop. They haven't been confirmed on separate
server hosts yet.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report bugs through
[GitHub Issues](https://github.com/maxpert/strangeq/issues) and vulnerabilities through
the [security policy](SECURITY.md). Release notes are in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE).
