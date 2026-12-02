# StrangeQ

StrangeQ is an AMQP 0.9.1 message broker written in Go, with an opt-in
embedded MQTT 3.1.1 and 5.0 broker. Standard RabbitMQ client libraries can connect
to it. Run one binary as a single node or as a Raft cluster with up to three
replicas per queue. A queue with three replicas can keep committing when one
node goes down. See [RabbitMQ compatibility](#rabbitmq-compatibility) for
supported extensions and known differences.

[![Build Status](https://github.com/maxpert/strangeq/actions/workflows/build.yml/badge.svg)](https://github.com/maxpert/strangeq/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Why StrangeQ

In these earlier AMQP runs, StrangeQ delivered more messages at lower peak RSS
in the reported profiles. The runs used an Apple M4 Max laptop, the same Go
client, publisher confirms, manual acknowledgments and unique random bodies.
The single-node comparison used StrangeQ `process` durability and RabbitMQ 4.4
Classic. The three-node comparison used StrangeQ `barrier` durability and
RabbitMQ quorum queues, which both sync on a majority before confirming.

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

In a separate Linux ARM64 barrier run at 18,000 offered AMQP messages/s,
three StrangeQ voters delivered 17,993 msg/s at 173–216 MiB peak RSS. RabbitMQ
quorum delivered 16,909 msg/s at 1,079 MiB. Both drained about 540,000 confirmed
messages. In the latest single-voter barrier follow-up, StrangeQ delivered
25,351–29,841 msg/s at 73–75 MiB peak RSS and RabbitMQ Classic delivered
48,610 msg/s at 258 MiB. Both confirmed and drained every message.
[Linux ARM64 results](docs/BENCHMARKS.md#amqp-barrier-follow-up-on-linux-arm64) ·
[Single-voter follow-up](docs/BENCHMARKS.md#local-append-overlap-and-publish-admission).

### MQTT performance

In a separate single-node MQTT 5 comparison, StrangeQ delivered about 32,000
live QoS 1 messages/s over both TCP and WebSockets, versus 14,330 and 13,436
respectively for RabbitMQ 4.4.0. Both brokers delivered close to the 32,000
msg/s offered rate at QoS 0. In the persistent QoS 1 follow-up with four
publishers, StrangeQ with barrier durability delivered 3,055 msg/s over TCP
and 2,790 over WebSocket, using 48–50 MiB peak RSS. RabbitMQ classic reached
about 4,000 msg/s at 202 MiB. Single-member quorum queues reached 3,288–3,392
msg/s at 216–217 MiB. After a process kill, StrangeQ replayed all eight
unacknowledged online deliveries with their original packet IDs and `DUP=1`.
[MQTT results and methodology](docs/BENCHMARKS.md#mqtt-5-head-to-head).

With four pipelined publishers offering 28,000 msg/s over TCP and one
persistent subscriber, the MessagePack build with barrier durability delivered
28,004 msg/s at 45 MiB peak RSS. RabbitMQ Classic delivered 25,041 msg/s at
289 MiB. In the latest one-publisher follow-up, StrangeQ reached 19,375
end-to-end msg/s at 38 MiB and RabbitMQ Classic reached 22,168 msg/s at
289 MiB. Both profiles drained with zero missing, duplicate or reordered
messages. [Persistent MQTT results](docs/BENCHMARKS.md#messagepack-queue-records).

## Quick start

Build from source to use the unified Raft journal, clustering, dynamic auth,
and MQTT. The v0.15.0 release predates those features.

```sh
git clone https://github.com/maxpert/strangeq.git
cd strangeq/src/amqp-go
go build -o amqp-server ./cmd/amqp-server
./amqp-server
```

The broker listens on `127.0.0.1:5672` and stores data in `./data/cluster`.
Authentication is off by default. The [client examples](CLIENT_EXAMPLES.md)
cover Python, Node.js and Go. See [authentication](docs/AUTHORIZATION.md) and
[TLS](docs/TLS.md) for remote clients.

A single node starts out of the box with no cluster config and can be promoted to a
multi-node cluster later via live peer activation (`SIGHUP`) with zero AMQP downtime.
[Quick start](QUICKSTART.md) has more, and [Clustering](docs/CLUSTERING.md) walks
through a 3-node setup.

## Unified Raft journal engine

StrangeQ runs **one** unified storage engine — the segmented Raft journal — for both
single-node and multi-node deployments. The legacy standalone WAL engine has been
retired.

- Starting `./amqp-server` with `cluster.id` unset opens a single-node local Raft
  instance (32 shards, 8 GiB journal quota, `storage.durability: barrier` by default).
- You can add peers to a running single node later with a config change and `SIGHUP`,
  without restarting or dropping AMQP connections.
- Legacy WAL data directories (`wal/`, `metadata/`, `segments/`) are rejected at
  startup; use a fresh `storage.path`.

## Features

### AMQP 0.9.1

All AMQP 0.9.1 features run on the unified Raft engine in both single-node and
clustered deployments:

- Direct, fanout, topic and headers exchanges, exchange-to-exchange (E2E) bindings,
  auto-delete exchanges, and `alternate-exchange` routing.
- Durable and exclusive queues, auto-delete and server-named queues, and exclusive
  consumers. As in RabbitMQ 4.3+, a queue that is neither durable nor exclusive needs
  `deprecated_features.permit.transient_nonexcl_queues: true`.
- Publisher confirms, `mandatory` returns, consumer acks, nacks and rejects with
  requeue, `basic.get`, `basic.recover`, `basic.qos` prefetch, consumer cancel
  notifications, heartbeats.
- Transactions: `tx.select`, `tx.commit`, `tx.rollback` with bounded staging.
- Message TTL (`x-message-ttl`, per-message `expiration`) and queue expiry
  (`x-expires`).
- Queue length limits: `x-max-length`, `x-max-length-bytes`, with `x-overflow`
  `drop-head`, `reject-publish`, or `reject-publish-dlx`.
- [Dead-letter exchanges](docs/DEAD_LETTERING.md) with `x-death` headers, both
  `at-least-once` and `at-most-once`, on rejection, TTL expiry, and length limits.
- Memory and disk alarms with `connection.blocked`, plus an always-on alarm when the
  journal nears its quota.

### Embedded MQTT 3.1.1 & 5.0

See the [MQTT support matrix](docs/MQTT.md#support-matrix) for protocol and
deployment details.

- Zero-dependency MQTT TCP/TLS listener configured under `mqtt:` (`mqtt.enabled`,
  `mqtt.address` default `127.0.0.1:1883`, `mqtt.max_packet_size`, `mqtt.tls_enabled`,
  `mqtt.tls_cert_file`, `mqtt.tls_key_file`; off by default).
- QoS 0, 1, and 2, per-node O(depth) topic trie with `$share/` shared subscriptions,
  retained message store, Last Will and Testament (LWT), and ClientID session
  takeover.
- Clustered MQTT sessions, retained messages, and offline QoS 1/2 delivery use
  the MQTT Raft group and durable queue shards. Clients can resume a session on
  another broker. Regular live subscriptions receive publications across peers.
- Separated MQTT data-plane listener (`mqtt.ws_enabled`, `mqtt.ws_address` default
  `127.0.0.1:8083`, zero admin routes): RFC 6455 MQTT over WebSockets (`GET /mqtt`,
  `GET /ws`), HTTP publish (`POST /publish`), retained messages (`GET /retained`,
  `DELETE /retained/{topic}`), and Server-Sent Events (`GET /subscribe?filter=...`),
  all enforced by Raft authentication and topic ACLs.
- Admin-side MQTT endpoints on the Management listener (`15672`):
  `/api/strangeq/mqtt/{publish,retained,clients,subscribe}`.
- Opt-in AMQP ↔ MQTT bridging via the `mqtt.ingress` and `mqtt.egress` AMQP
  topic exchanges. See [MQTT bridging](QUICKSTART.md#amqpmqtt-bridge).
- Live per-publish and per-delivery Topic ACL enforcement backed by the Raft auth
  group (`+`/`#` wildcards, `${username}`/`${clientid}` templates, ordered
  `allow`/`deny` rules).

### Storage and durability

`storage.durability` picks what a publisher confirm survives:

- `barrier` (default): process crash and OS crash. Uses `F_BARRIERFSYNC` on macOS and
  `fdatasync` on Linux.
- `flush`: power loss too, with `F_FULLFSYNC` on macOS. Same as `barrier` on Linux.
- `process`: process crash while the OS stays up. No disk sync before the confirm.
  Single-node local mode only; turning on peers switches the node to full durability
  permanently.

Each node keeps at most `cluster.journal_quota_bytes` of journal (8 GiB by default)
and reclaims space as messages are acked.

### Clustering and rolling upgrades

- Raft (etcd's library) with queues spread over a fixed set of shards (32 by default).
  Each shard has up to 3 voting replicas.
- Clients connect to any node. The node routes each queue operation to its shard.
- Publisher confirms mean the message is on a majority of replicas. A leader change
  doesn't duplicate a published message while its channel stays open.
- Start with one node and add peers later with a config change and `SIGHUP` with zero
  AMQP downtime, or start with up to three seed nodes.
- Peers authenticate with a shared token. Traffic between hosts requires TLS.
- Rolling upgrades and cluster administration: configurable peer protocol
  coexistence, peer-fanned live cluster observation (`GET /api/strangeq/cluster`), and
  catalog-persisted `drain_for_upgrade`, `undrain`, `remove_node`, and
  `balance_leaders` operations with permanent retirement tombstones and
  quorum/observation preflight checks (`POST /api/strangeq/cluster/plans`,
  `POST /api/strangeq/cluster/operations`).

See [Clustering](docs/CLUSTERING.md).

### Security and dynamic auth

- SASL PLAIN and ANONYMOUS. TLS 1.2+ for clients, with optional mutual TLS.
- RabbitMQ-style configure, write and read permissions per user.
- The sibling `auth` Raft group imports an existing `auth.json` when empty and
  replicates credentials,
  permissions, MQTT topic ACLs, and API keys across the cluster:
  - RabbitMQ-compatible endpoints: `PUT`/`DELETE /api/users/*`, `/api/permissions/*`,
    `/api/topic-permissions/*`, and `POST /api/auth/hash_password`.
  - StrangeQ unified IoT provisioning API: atomic user + inline MQTT topic ACLs
    (`PUT /api/strangeq/auth/users/{name}`), `/api/strangeq/auth/users/{name}/acls`,
    up to 1,000-op `/api/strangeq/auth/batch`, and `/api/strangeq/auth/apikeys` with
    `Authorization: Bearer` auth and live MQTT client / management session revocation.
- Host and user allow and block lists, and a limit on failed logins (5 per minute per
  address by default).
- Everything listens on loopback by default.

See [Authorization](docs/AUTHORIZATION.md), [TLS](docs/TLS.md) and the
[security policy](SECURITY.md).

### Operations

- [Management API and web UI](docs/MANAGEMENT.md): a subset of the RabbitMQ 4.4
  management API (including `/api/bindings*` parity) on port 15672, off by default.
  Includes rolling-upgrade controls, live cluster topology, and 14 `amqp_cluster_*`
  Metrics Vitals tiles.
- [Prometheus metrics and a `/health` readiness probe](docs/METRICS.md) on port 9419,
  off by default, exporting 27 `amqp_cluster_*` metrics. pprof is opt-in.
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

- Only the default virtual host `/` is accepted.
- `x-max-priority`, `x-priority`, `x-single-active-consumer` and `x-queue-mode`
  are accepted and ignored where the queue type accepts them. `x-queue-type` decides which arguments a queue
  accepts and compares on redeclare, as in RabbitMQ, but every type is stored
  the same way. `x-queue-type: stream` is refused (406) until streams exist.
- Prefetch by size isn't supported.
- A consumer holds at most 2000 unacked deliveries: prefetch 0 means 2000, not
  unlimited, and a larger prefetch is capped at 2000.
- No policies, streams, federation or shovel.

## Limitations

- At-least-once dead letters with no route wait on the source and keep their journal
  space. With nothing bound to the dead-letter exchange they can fill the quota.
- A publish to several queues commits per queue, so a failure can leave a partial
  fanout. The publisher gets `basic.nack` in confirm mode, as from RabbitMQ.
- The shard count is fixed for the life of a cluster.
- Retired node IDs receive a permanent tombstone and cannot rejoin. Downgrading a
  cluster's on-disk data to an older incompatible format isn't supported.
- Experimental cluster options are off by default. Keep format-affecting
  settings consistent across brokers and restarts. Configure them when creating
  the cluster. See [Experimental options](docs/CLUSTERING.md#experimental-options).

The published numbers come from one laptop. They haven't been confirmed on separate
server hosts yet.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report bugs through
[GitHub Issues](https://github.com/maxpert/strangeq/issues) and vulnerabilities through
the [security policy](SECURITY.md). Release notes are in [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE).
