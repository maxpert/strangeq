# RabbitMQ compatibility

StrangeQ aims to behave like RabbitMQ 4.4 for the clients and tools that talk to it.
Where the two differ, RabbitMQ's documented behaviour is treated as the spec, and
StrangeQ changes to match rather than keeping its own. This page lists what carries
over unchanged, how RabbitMQ concepts map onto StrangeQ, and every known difference.

## What works unchanged

- **AMQP 0-9-1 clients.** Tested with pika, amqplib, amqp091-go and RabbitMQ's Java
  PerfTest. The AMQP conformance suite runs against both StrangeQ and a real
  RabbitMQ (`make conformance-strangeq` and `make conformance-rabbitmq`, see
  [CONTRIBUTING](../CONTRIBUTING.md#amqp-compliance)), and an opt-in
  [interop suite](../src/amqp-go/docs/rabbitmq-tests.md) runs low-level checks against
  RabbitMQ.
- **MQTT 3.1.1 and 5.0 clients**, over TCP, TLS and WebSockets. Tested with RabbitMQ's
  omq. See the [MQTT support matrix](MQTT.md#support-matrix).
- **Exchanges and routing.** Direct, fanout, topic and headers exchanges,
  exchange-to-exchange bindings, alternate exchanges, auto-delete exchanges.
- **Queue arguments.** `x-message-ttl`, per-message `expiration`, `x-expires`,
  `x-max-length`, `x-max-length-bytes`, `x-overflow` (`drop-head`, `reject-publish`,
  `reject-publish-dlx`), `x-dead-letter-exchange`, `x-dead-letter-routing-key` and
  `x-dead-letter-strategy`. `x-queue-type` selects which arguments a queue accepts and
  is compared on redeclare, as in RabbitMQ.
- **Delivery semantics.** Publisher confirms, `mandatory` returns, acks, nacks, rejects
  and requeue, `basic.get`, `basic.qos` prefetch (per consumer, as in RabbitMQ 4.3 and
  later), transactions, consumer cancel notifications and exclusive consumers.
- **Dead lettering** with RabbitMQ's `x-death` and `x-first-death-*` headers, at-most-once
  or at-least-once. See [Dead-letter exchanges](DEAD_LETTERING.md).
- **Flow control.** Memory and disk alarms that send `connection.blocked` and pause
  publishers, with RabbitMQ's default memory threshold (0.6 of host memory).
- **Non-durable queues.** Refused for non-exclusive queues unless permitted with
  `deprecated_features.permit.transient_nonexcl_queues`, as in RabbitMQ 4.3 and later.
- **Users and permissions.** Configure, write and read permission triples per user,
  topic permissions, and user tags. Passwords use RabbitMQ's salted hash format and
  `hashing_algorithm` names, so hashes move between the two brokers in either
  direction. See [Authorization](AUTHORIZATION.md).
- **Management API.** A subset of the RabbitMQ 4.4 management HTTP API on port 15672,
  including definitions import and export and `POST /api/auth/hash_password`. See
  [Management](MANAGEMENT.md).

## RabbitMQ concepts in StrangeQ

| RabbitMQ | StrangeQ |
|---|---|
| Classic queue | Any queue on a single node. With `storage.durability: process`, confirms don't wait for a disk sync, as with a classic queue. |
| Quorum queue | Any queue on a cluster. It lives on one Raft shard with up to 3 voting replicas, and with the default `barrier` durability a confirm waits until a majority has synced it. |
| One Raft group per quorum queue | A fixed set of Raft shards (32 by default), chosen when the cluster is created. Each queue is placed on a shard by a hash of its name. |
| `queue_leader_locator` | Each shard's 3 replicas and preferred leader are chosen by rendezvous hashing over all nodes. `balance_leaders` evens out leadership. See [How it scales](CLUSTERING.md#how-it-scales). |
| `rabbitmqctl join_cluster` | Start the new node with the cluster's `id`, `seeds` and peer token. It joins as a learner, catches up, then votes. |
| `rabbitmqctl forget_cluster_node` | The `remove_node` operation. The node ID is retired for good. |
| `rabbitmq-upgrade drain` / `revive` | The `drain_for_upgrade` and `undrain` operations. |
| `rabbitmq-queues rebalance` | The `balance_leaders` operation. |
| Erlang cookie | A shared peer token. Peer traffic between hosts needs TLS. |
| Prometheus plugin | Built in, on the telemetry listener (port 9419). See [Metrics](METRICS.md). |
| MQTT and Web MQTT plugins | Built in. Enable with `mqtt.enabled` and `mqtt.ws_enabled`. |

The cluster operations are described in
[Upgrades and cluster administration](CLUSTERING.md#upgrades-and-cluster-administration).

## Differences

### Protocol and queues

- Only the default virtual host `/` exists. Opening another vhost fails with 402.
- `x-max-priority`, `x-priority`, `x-single-active-consumer` and `x-queue-mode` are
  accepted and have no effect. Priority queues, consumer priorities, single active
  consumer and lazy queues are not implemented.
- `x-queue-type: stream` is refused with 406. There are no streams.
- Every queue type is stored the same way. On a cluster that means a queue declared as
  classic is replicated too.
- A nonzero prefetch size closes the connection with `540 NOT_IMPLEMENTED`. A consumer
  holds at most 2,000 unacknowledged deliveries.
- SASL mechanisms are `PLAIN` and `ANONYMOUS`. `AMQPLAIN` and `EXTERNAL` aren't
  supported, and mutual TLS doesn't map client certificates to users.
- A publish routed to several queues commits separately on each queue's shard, so a
  failure can leave it on some queues and not others. As in RabbitMQ, a confirm-mode
  publisher gets `basic.nack` and the channel stays open.
- If a single ack or reject fails to commit, the broker cancels that consumer with
  `basic.cancel` and the message is redelivered. Clients should handle consumer cancel
  notifications. This can also happen during a leader change.
- An auto-ack consumer is at-most-once. If it, its connection or the broker dies, up to
  about 100 messages already taken from the queue but not yet sent can be lost.
- An at-least-once dead letter with no matching route waits on the source until a route
  appears, and keeps its journal space while it waits.

See [Behavior and limits](CLUSTERING.md#behavior-and-limits) for the full list and the
per-shard limits, and [Protocol limits](../CLIENT_EXAMPLES.md#protocol-limits) for client
notes.

### Clustering

- The shard count is fixed for the life of the cluster, and one queue lives on one
  shard. Queues are placed by hash rather than by a balanced leader locator.
- A shard keeps committing while one of its three replicas is down. With two voters,
  every commit needs both.
- Each node's journal is capped by `cluster.journal_quota_bytes` (8 GiB by default).
  Near the cap the broker raises the disk alarm; at the cap publishers wait for space.
- Retired node IDs are tombstoned and can't rejoin.

### Management API

StrangeQ implements a subset of the management API. Policies, parameters, feature
flags, vhost and user limits, federation and shovel return empty lists on read and
`501` on write. There are no plugins. Some health-check endpoints return `501` rather
than an invented answer. [Differences from RabbitMQ](MANAGEMENT.md#differences-from-rabbitmq)
has the complete list.

### MQTT

RabbitMQ 4.4 implements MQTT QoS 0 and 1. StrangeQ adds QoS 2, shared subscriptions
and wildcard replay of retained messages. In a RabbitMQ cluster, MQTT session queues are
classic queues unless `mqtt.durable_queue_type = quorum` is set, and retained messages
are node-local, neither replicated nor queried across nodes
([RabbitMQ MQTT documentation](https://www.rabbitmq.com/docs/mqtt)). StrangeQ
replicates sessions and retained messages in a Raft group. MQTT 5 enhanced authentication and topic
aliases aren't available in StrangeQ; a CONNECT with an Authentication Method gets
`0x8C` Bad authentication method, as in RabbitMQ. See the
[MQTT support matrix](MQTT.md#support-matrix).

## Not supported

- Virtual hosts other than `/`
- Streams and stream queues
- Priority queues, consumer priorities, single active consumer
- Policies and operator policies
- Federation and shovel
- Plugins
- SASL `EXTERNAL` and `AMQPLAIN`
- Prefetch by size
