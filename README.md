# StrangeQ

**A RabbitMQ-compatible message broker in one Go binary.**

[![Build Status](https://github.com/maxpert/strangeq/actions/workflows/build.yml/badge.svg)](https://github.com/maxpert/strangeq/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

[Quick start](#quick-start) · [Benchmarks](docs/BENCHMARKS.md) · [Clustering](docs/CLUSTERING.md) · [RabbitMQ compatibility](docs/RABBITMQ_COMPATIBILITY.md) · [Documentation](docs/README.md) · [Changelog](CHANGELOG.md)

- **Your clients don't change.** AMQP 0-9-1, MQTT 3.1.1 and 5.0, and HTTP in one broker, with RabbitMQ's semantics, management API and user format.
- **More from the same machine.** Against RabbitMQ 4.4.1 with 64 KiB messages: 1.66x the throughput on one node and 1.26x to 1.75x on a 3-node cluster, sooner median confirms at the same load, and less memory per node in every AMQP workload (1.22x less for MQTT at 1,000 msg/s).
- **One node or a replicated cluster.** The same binary and storage engine, with Raft-replicated queues like quorum queues.

## Why StrangeQ

- **Throughput.** With 64 KiB persistent, confirmed messages, StrangeQ moved 1.66x RabbitMQ's rate on one node, and 1.26x to 1.75x on a 3-node cluster against quorum queues. Across the AMQP workloads measured the range is 1.26x to 3.06x.
- **Latency at the same load.** Held at the highest rate RabbitMQ sustains, StrangeQ's median publisher confirm arrived 1.31x to 3.88x sooner with 64 KiB messages. Confirm p99s are lower or level in every workload; the one figure StrangeQ loses is a single-node end-to-end p99, by 5.8%.
- **Memory.** 151 to 514 MiB per node at maximum rate in the AMQP workloads, where RabbitMQ used 224 to 3,431 MiB.
- **No client changes.** Standard AMQP 0-9-1 libraries (pika, amqplib, amqp091-go, RabbitMQ's Java PerfTest) and MQTT 3.1.1 and 5.0 clients work as they are. The management HTTP API, definitions format, password hashes and permission model follow RabbitMQ's, so tooling and exported users carry over.
- **One binary, one engine.** A single static executable with no runtime to install. One node and a cluster run the same storage engine, so going from one node to three is a config change and a `SIGHUP`, not a migration.
- **Three protocols, nothing to enable.** AMQP, MQTT over TCP and WebSockets, HTTP publish and Server-Sent Events live in the same broker, with optional AMQP-to-MQTT bridging. No plugins.

## Benchmarks

StrangeQ v0.16.0 against RabbitMQ 4.4.1, both run natively on one Apple M3 Pro with their data on the same RAM disk, driven by RabbitMQ PerfTest 2.26.0 (AMQP) and omq 0.60.2 (MQTT) with identical flags. Each side's durability is paired by what a confirm waits for:

- **1 node:** StrangeQ's `process` durability (no disk sync before the confirm; survives a broker crash, not an OS crash) against RabbitMQ classic queues, which also don't sync first.
- **3 nodes:** StrangeQ's default `barrier` durability (confirm after a majority of replicas has synced) against 3-replica quorum queues, which do the same. See [durability modes](docs/CLUSTERING.md#durability).

**Throughput and memory at maximum rate**

| Workload | Throughput, msg/s<br>StrangeQ vs RabbitMQ | Ratio | Peak memory per node, MiB<br>StrangeQ vs RabbitMQ | Ratio |
|---|---:|---:|---:|---:|
| 1 node, 64 KiB | **42,775** vs 25,667 | 1.66x ¹ | **359** vs 1,598 | 4.45x |
| 3 nodes, 64 KiB, 1 producer / 1 consumer | **18,861** vs 10,747 | 1.75x | **394** vs 885 | 2.24x |
| 3 nodes, 64 KiB, 4 producers / 4 consumers | **18,183** vs 14,419 | 1.26x | **514** vs 1,116 | 2.17x |
| 1 node, 1 KiB | **265,604** vs 86,788 | 3.06x | **151** vs 224 | 1.48x |
| 3 nodes, 1 KiB | **91,202** vs 48,360 confirmed | 1.88x | **174** vs 2,376 | 13.6x |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB | **6,867** vs 2,847 | 2.41x ² | not compared | |

**Publisher confirm latency at the same load**, in milliseconds. StrangeQ is capped at RabbitMQ's maximum rate (1,000 msg/s for MQTT).

| Workload | Rate, msg/s | p50, StrangeQ vs RabbitMQ | p99, StrangeQ vs RabbitMQ |
|---|---:|---:|---:|
| 1 node, 64 KiB | 24,711 | **0.104** vs 0.270 (2.59x) | 1.480 vs 1.492 (level) |
| 3 nodes, 64 KiB, 1 producer / 1 consumer | 10,731 | **1.574** vs 2.070 (1.31x) | **3.436** vs 6.131 (1.78x) |
| 3 nodes, 64 KiB, 4 producers / 4 consumers | 14,314 | **3.138** vs 12.182 (3.88x) | **6.767** vs 36.400 (5.37x) |
| 1 node, 1 KiB ³ | 85,512 | **0.083** vs 9.000 (108x) | **0.290** vs 12.340 (42.5x) |
| 3 nodes, 1 KiB ³ | 47,464 | **1.169** vs 16.415 (14.0x) | **1.846** vs 32.813 (17.7x) |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, PUBACK | 1,000 | **0.403** vs 0.427 (1.06x) | 0.642 vs 0.673 (level) |

StrangeQ wins every throughput and memory cell, and every confirm-latency median. Two p99s are level, within run-to-run variation, and StrangeQ was behind on both in its release-candidate run. The one figure it loses is the 1-node 64 KiB end-to-end p99 (publish to consumer), 1.575 against 1.488 ms, 5.8% behind.

¹ A single run on the release code; the release candidate measured 1.28x.<br>
² Weak and indicative only: RabbitMQ's runs filled the RAM disk and stopped inside the warm-up, so its figure is a mean over about 5 s.<br>
³ RabbitMQ is at its limit at this rate and keeps about 800 of its 1,000 allowed confirms outstanding, so most of its latency here is time queued in the client's confirm window.

Caveats:
- Everything ran on one machine, with each cluster as three processes over loopback.
- The RAM disk makes a disk sync nearly free for both brokers, so real SSDs would add cost to both.
- Several RabbitMQ baseline runs had 0.5 to 1.3 cores of other host load; StrangeQ's busiest run had 0.48.
- RabbitMQ figures are the better of two runs; each StrangeQ figure is one run. Memory compares StrangeQ's highest node with RabbitMQ's lowest.

[docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the method, the commit and run behind every number, end-to-end latencies, run-to-run variation, and the commands to rerun it.

## Clustering

A StrangeQ cluster does what a RabbitMQ cluster with quorum queues does, from the same binary you run as a single node.

| You want | RabbitMQ | StrangeQ |
|---|---|---|
| Replicated, durable queues | Quorum queues, one Raft group per queue | Every queue is replicated. Queues are spread over Raft shards (32 by default), each with up to 3 voting replicas |
| Confirms that survive a node loss | Confirm after a majority has synced | The same with `barrier`: confirm after a majority of the shard's replicas has synced |
| Failover | Both brokers elect a follower as the new leader. Clients connected to surviving nodes keep their connections, and clients of the failed node reconnect to another node. | The same |
| Connect anywhere | Any node serves any queue | Any node routes each operation to the owning shard |
| Replicated users and permissions | Cluster-wide metadata store | Replicated auth store; changes apply on every node |
| Rolling upgrades | Drain, revive, rebalance | `drain_for_upgrade`, `undrain`, `balance_leaders` and `remove_node` through the management API |
| Replicated MQTT state | Session queues are classic unless `mqtt.durable_queue_type = quorum`; retained messages are node-local | Sessions and retained messages replicated, stored Wills recovered after a restart; regular and shared subscriptions routed across nodes |

Start with one node and add peers while it serves traffic, or start three seed nodes at once. Peers authenticate with a shared token, and traffic between hosts requires TLS.

### How it scales

Each queue hashes to one shard, and each shard is a Raft group with 3 replicas. The replicas are picked from all nodes by rendezvous hashing of the shard and node IDs, and the top-ranked node is the shard's preferred leader. So a cluster can have more than three nodes, and each added node takes a share of the replicas and leaders.

```mermaid
flowchart LR
  Q1["queue: orders"] -->|hash| S3["shard 3"]
  Q2["queue: emails"] -->|hash| S17["shard 17"]
  S3 -->|leader| N1["node 1"]
  S3 --> N2["node 2"]
  S3 --> N4["node 4"]
  S17 -->|leader| N3["node 3"]
  S17 --> N4
  S17 --> N1
```

- **Adding a node.** Shards whose top three now include the new node add it as a learner, promote it once it has caught up, then drop the replica that fell out of the top three. Leadership moves to the preferred leader. With rendezvous hashing only those shards move, about 3/N of them in an N-node cluster.
- **Removing a node.** `remove_node` retires it, and its shards re-replicate onto the next-ranked nodes.
- **Limits.** The membership list is capped at 1,024 nodes in code, and the tests cover clusters of up to four nodes. The shard count (32 by default, up to 1,024) is fixed when the cluster is created.
- **One queue, one leader.** A queue's rate is bound by its shard leader, as a quorum queue's is by its leader. Many queues spread over every node.

Multi-queue scale-out throughput hasn't been benchmarked yet; the numbers above use one queue. See the [clustering guide](docs/CLUSTERING.md#how-it-scales) for setup, failure behaviour and the configuration reference.

## Quick start

### Run it

Download an archive for your OS and architecture from the [releases page](https://github.com/maxpert/strangeq/releases) and verify it ([steps](QUICKSTART.md#pre-built-binary)), or build from source with the Go version in [go.mod](src/amqp-go/go.mod):

```sh
git clone https://github.com/maxpert/strangeq.git
cd strangeq/src/amqp-go
go build -o amqp-server ./cmd/amqp-server
./amqp-server
```

The broker listens on `127.0.0.1:5672` and keeps its data in `./data`. Authentication is off and every listener binds to loopback, so set up [authentication](docs/AUTHORIZATION.md) and [TLS](docs/TLS.md) before exposing it.

Or build the container image from the repository root. It listens on all interfaces with authentication off, so publish the port on loopback only:

```sh
docker build -t strangeq src/amqp-go
docker run --rm -p 127.0.0.1:5672:5672 -v strangeq-data:/var/lib/amqp strangeq
```

### Connect

Any AMQP 0-9-1 client works. With Python and pika:

```python
import pika

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost"))
ch = conn.channel()
ch.confirm_delivery()
ch.queue_declare(queue="hello", durable=True)
ch.basic_publish(exchange="", routing_key="hello", body=b"Hello, StrangeQ")
print(ch.basic_get(queue="hello", auto_ack=True)[2])
conn.close()
```

The [client examples](CLIENT_EXAMPLES.md) cover Python, Node.js and Go, and the [quick start guide](QUICKSTART.md) covers MQTT, WebSockets, HTTP publish and Server-Sent Events.

### Run a 3-node cluster

Create a shared peer token, then one config per node. For nodes 2 and 3, change `node_id`, the AMQP port (5673, 5674), `peer_address` (7662, 7663) and `storage.path`.

```sh
umask 077
openssl rand -base64 32 | tr -- '+/' '-_' | tr -d '=\n' > peer.token
```

```yaml
# node-1.yaml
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
  allow_loopback_plaintext: true   # local testing only; use peer TLS across hosts
```

```sh
for i in 1 2 3; do ./amqp-server --config node-$i.yaml --initialize-cluster; done
for i in 1 2 3; do ./amqp-server --config node-$i.yaml & done
```

Or run the ready-made [three-node demo](src/amqp-go/examples/cluster-demo/README.md), which you can stop and start from a browser.

## Features

**AMQP 0-9-1**
- Direct, fanout, topic and headers exchanges, exchange-to-exchange bindings and alternate exchanges.
- Publisher confirms, `mandatory` returns, acks, nacks and rejects, `basic.qos` prefetch, transactions and consumer cancel notifications.
- Message TTL, queue expiry, and length limits with `drop-head`, `reject-publish` and `reject-publish-dlx` overflow.
- [Dead-letter exchanges](docs/DEAD_LETTERING.md) with RabbitMQ's `x-death` headers, at-most-once or at-least-once.

**MQTT and HTTP** ([support matrix](docs/MQTT.md))
- MQTT 3.1.1 and 5.0 over TCP, TLS and WebSockets, QoS 0, 1 and 2.
- Persistent sessions with offline delivery, retained messages with wildcard replay, Last Will with delay, shared subscriptions.
- HTTP publish, retained-message queries and Server-Sent Events subscriptions; optional AMQP-to-MQTT bridging.

**Durability** ([details](docs/CLUSTERING.md#durability))
- `barrier` (default): a confirm survives a process crash and an OS crash.
- `flush`: also survives power loss on macOS (`F_FULLFSYNC`); the same as `barrier` on Linux.
- `process`: no disk sync before the confirm, for single nodes; survives a broker crash while the OS stays up, like a RabbitMQ classic queue.

**Operations**
- [Management API and web UI](docs/MANAGEMENT.md) following the RabbitMQ 4.4 management API, including definitions import and export.
- [Prometheus metrics and a `/health` probe](docs/METRICS.md), per-stage latency tracing, and a Grafana dashboard.
- Memory and disk alarms that send `connection.blocked`, as RabbitMQ does.
- [Users, permissions and MQTT topic ACLs](docs/AUTHORIZATION.md) with RabbitMQ-format password hashes, provisioned at runtime.
- [TLS](docs/TLS.md) for clients, mutual TLS, and TLS between cluster peers.

## Compatibility and status

StrangeQ is under active development. It is tested against pika, amqplib, amqp091-go and RabbitMQ's PerfTest and omq, and an AMQP conformance suite runs against both StrangeQ and a real RabbitMQ. Where StrangeQ differs, RabbitMQ's documented behaviour is treated as the spec. [RabbitMQ compatibility](docs/RABBITMQ_COMPATIBILITY.md) lists every known difference.

### When not to use StrangeQ

Pick RabbitMQ, or wait, if you need any of these:

- Virtual hosts other than `/` to isolate tenants.
- Streams, priority queues, consumer priorities or single active consumer. Their arguments are accepted and ignored, or refused for streams.
- Policies, federation, shovel or plugins.
- SASL `EXTERNAL`, or mapping client certificates to users.
- Proven numbers across separate hosts or on SSDs, or for many queues spread over a cluster. None of these has been benchmarked yet.
- More than 4,096 queues per shard, or a shard count you can change later.

## Documentation

- [Quick start](QUICKSTART.md): install, configure, MQTT and HTTP, production deployment.
- [Clustering](docs/CLUSTERING.md): set up a cluster, durability modes, failure behaviour, rolling upgrades.
- [Benchmarks](docs/BENCHMARKS.md): full results against RabbitMQ 4.4, method and how to rerun them.
- [RabbitMQ compatibility](docs/RABBITMQ_COMPATIBILITY.md): what matches, what differs, what is missing.
- [All documentation](docs/README.md): management, metrics, authorization, TLS, MQTT, dead lettering.

`./amqp-server --generate-config config.yaml` writes every setting with its default, and the commented [sample config](src/amqp-go/config.sample.yaml) explains each one.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Report bugs on [GitHub Issues](https://github.com/maxpert/strangeq/issues) and vulnerabilities through the [security policy](SECURITY.md).

## License

[MIT](LICENSE)
