# StrangeQ

**A RabbitMQ-compatible message broker in one Go binary: AMQP 0-9-1, MQTT 3.1.1 and 5.0, and HTTP, on a single node or a replicated cluster.**

[![Build Status](https://github.com/maxpert/strangeq/actions/workflows/build.yml/badge.svg)](https://github.com/maxpert/strangeq/actions/workflows/build.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

[Quick start](#quick-start) · [Benchmarks](docs/BENCHMARKS.md) · [Clustering](docs/CLUSTERING.md) · [RabbitMQ compatibility](docs/RABBITMQ_COMPATIBILITY.md) · [Documentation](docs/README.md) · [Changelog](CHANGELOG.md)

Your existing RabbitMQ clients connect to StrangeQ without code changes. In head-to-head runs against RabbitMQ 4.4.1 on the same machine, with RabbitMQ's own load generators, StrangeQ moved 1.26x to 3.06x as many messages per second, confirmed publishes sooner when both carried the same load, and used 1.22x to 13.6x less memory per node.

## Why StrangeQ

- **More throughput from the same hardware.** 265,604 persistent, confirmed 1 KiB messages per second on one node, against RabbitMQ's 86,788. On a 3-node replicated cluster, 1.26x to 1.88x RabbitMQ quorum queues.
- **Lower confirm latency at the same load.** Held at the highest rate RabbitMQ sustains in each workload, StrangeQ's median publisher confirm is 1.31x to 108x sooner in the AMQP workloads, and its MQTT PUBACK 1.06x sooner. The p99 is lower in every workload, though only by 0.8% in one.
- **A fraction of the memory.** 151 to 514 MiB per node at maximum rate across the AMQP benchmarks, where RabbitMQ used 224 to 3,431 MiB.
- **No client changes.** Standard AMQP 0-9-1 libraries (pika, amqplib, amqp091-go, RabbitMQ's Java PerfTest) and MQTT 3.1.1 and 5.0 clients work as they are. The management HTTP API, definitions format, password hashes and permission model follow RabbitMQ's, so tooling and exported users carry over.
- **One binary, one engine.** A single static executable with no runtime to install. One node and a cluster run the same storage engine, so going from one node to three is a config change and a `SIGHUP`, not a migration.
- **Three protocols, nothing to enable.** AMQP, MQTT over TCP and WebSockets, HTTP publish and Server-Sent Events live in the same broker, with optional AMQP-to-MQTT bridging. No plugins.

## Benchmarks

StrangeQ v0.16.0 (some rows from its release candidate) against RabbitMQ 4.4.1, both run natively on the same Apple M3 Pro with their data on the same RAM disk, driven by RabbitMQ PerfTest 2.26.0 (AMQP) and omq 0.60.2 (MQTT) with identical flags. Single-node StrangeQ (`process` durability) is compared with RabbitMQ classic queues; neither syncs to disk before confirming. The 3-node cluster (`barrier` durability, the default) is compared with 3-replica quorum queues; both sync on a majority before confirming. Bold is the better value.

| Workload | Throughput, msg/s<br>StrangeQ vs RabbitMQ | Confirm latency p50 / p99, ms, at the same load<br>StrangeQ vs RabbitMQ | Peak memory per node, MiB<br>StrangeQ vs RabbitMQ |
|---|---|---|---|
| 1 node, 1 KiB | **265,604** vs 86,788 (3.06x) | **0.083 / 0.290** vs 9.000 / 12.340 | **151** vs 224 |
| 1 node, 64 KiB | **42,775** vs 25,667 (1.66x) | **0.104 / 1.480** vs 0.270 / 1.492 | **359** vs 1,598 |
| 3 nodes, 1 KiB | **91,202** vs 48,360 (1.88x) | **1.169 / 1.846** vs 16.415 / 32.813 | **174** vs 2,376 |
| 3 nodes, 64 KiB, 1 producer / 1 consumer | **18,861** vs 10,747 (1.75x) | **1.574 / 3.436** vs 2.070 / 6.131 | **394** vs 885 |
| 3 nodes, 64 KiB, 4 producers / 4 consumers | **18,183** vs 14,419 (1.26x) | **3.138 / 6.767** vs 12.182 / 36.400 | **514** vs 1,116 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB | **6,867** vs 2,300-2,800, then overflow | PUBACK **0.403 / 0.642** vs 0.427 / 0.673 | **192** vs 234 |

StrangeQ wins every throughput, confirm-latency and memory cell. RabbitMQ's figures are the better of its two runs, and memory compares StrangeQ's highest node with RabbitMQ's lowest (MQTT memory at 1,000 msg/s). Latency is measured with StrangeQ capped at RabbitMQ's maximum rate (1,000 msg/s for MQTT), where RabbitMQ is at its limit, so in the 1 KiB rows most of RabbitMQ's latency is time queued in the client's confirm window. In the 3-node 1 KiB row RabbitMQ confirmed 48,360 msg/s but delivered only 30,778, and its queue grew. The 1-node 64 KiB p99s are level (0.8% apart), and the one result StrangeQ loses is that row's end-to-end p99, by 5.8%.

Everything ran on one machine, with each cluster as three processes over loopback. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) has the method, the commit and run behind every number, the end-to-end latencies, and the commands to rerun it.

## Clustering

A StrangeQ cluster gives you what a RabbitMQ cluster with quorum queues gives you, from the same binary you run as a single node.

| You want | RabbitMQ | StrangeQ |
|---|---|---|
| Replicated, durable queues | Quorum queues, one Raft group per queue | Every queue is replicated. Queues are spread over Raft shards (32 by default), each with up to 3 voting replicas |
| Confirms that survive a node loss | Confirm after a majority has synced | Same with `barrier`: confirm after a majority of the shard's replicas has synced |
| Automatic failover | New queue leader elected; clients reconnect | New shard leader elected; confirms and deliveries pause and resume on the same connection while the client's node survives |
| Connect anywhere | Any node proxies to the queue leader | Any node routes each operation to the owning shard |
| Replicated users and permissions | Cluster-wide metadata store | Replicated auth store; changes apply on every node |
| Rolling upgrades | Maintenance mode, rebalance | `drain_for_upgrade`, `undrain`, `balance_leaders` and `remove_node` through the management API |
| Replicated MQTT state | Durable sessions on quorum queues | Sessions and retained messages replicated, stored Wills recovered after a restart; regular and shared subscriptions routed across nodes |

Start with one node and add peers to it while it serves traffic, or start three seed nodes at once. New nodes join as learners, catch up, then vote. Peers authenticate with a shared token, and traffic between hosts requires TLS. Throughput spreads across nodes as queues land on shards led by different nodes; a single queue lives on one shard, so its rate is bound by that shard's leader, as a quorum queue's is by its leader.

See the [clustering guide](docs/CLUSTERING.md) for setup, failure behaviour and the configuration reference.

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

Or build the container image. It listens on all interfaces with authentication off, so publish the port on loopback only:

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

[Client examples](CLIENT_EXAMPLES.md) cover Node.js and Go, and the [quick start guide](QUICKSTART.md) covers MQTT, WebSockets, HTTP publish and Server-Sent Events.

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

StrangeQ is under active development. It is tested against pika, amqplib, amqp091-go and RabbitMQ's PerfTest and omq, and an AMQP conformance suite runs against both StrangeQ and a real RabbitMQ. Where StrangeQ differs, RabbitMQ's documented behaviour is treated as the spec.

Not supported yet: virtual hosts other than `/`, streams, priority queues, single active consumer, policies, federation and shovel. [RabbitMQ compatibility](docs/RABBITMQ_COMPATIBILITY.md) lists every known difference.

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
