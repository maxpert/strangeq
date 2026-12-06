# Clustering and the Raft journal

StrangeQ uses one unified storage engine — the segmented Raft journal — for both
single-node and multi-node deployments. Starting `amqp-server` without `cluster.id`
opens a single-node local Raft instance that can be promoted to a multi-node cluster
later without restarting or dropping AMQP connections.

With the Raft journal, queues are spread over a fixed number of shards (32 by default).
Each shard is its own Raft group with up to 3 voting replicas. On a cluster, a shard
keeps committing while one of its 3 replicas is down. Clients connect to any broker in
the cluster, and that broker routes each queue operation to the shard that owns the
queue.

## Compared with a RabbitMQ cluster

A StrangeQ cluster covers what a RabbitMQ cluster with quorum queues is used for:

- **Replicated queues.** Every queue on a cluster is replicated, whatever type it is
  declared with. Its shard has up to 3 voting replicas, like a 3-member quorum queue.
- **Majority confirms.** With the default `barrier` durability, a publisher confirm
  means a majority of the shard's replicas have synced the message, as with a quorum
  queue. See [Durability](#durability).
- **Failover.** As in RabbitMQ, if a shard leader fails a follower is elected leader.
  Clients connected to surviving brokers keep their connections while confirms and
  deliveries pause and resume; clients of the failed broker reconnect to another one.
  See [Leader loss and publisher confirms](#leader-loss-and-publisher-confirms).
- **Any node serves any queue.** Clients connect to any broker, which routes each
  operation to the owning shard.
- **Replicated metadata.** Users, permissions and MQTT topic ACLs are replicated in
  their own Raft group. MQTT sessions and retained messages are replicated in another.
  RabbitMQ keeps MQTT session queues as classic queues unless
  `mqtt.durable_queue_type = quorum` is set, and its retained-message store is
  node-local.
- **Membership and upgrades.** Nodes join while the cluster runs, and the management
  API drains, removes and rebalances them. See
  [Upgrades and cluster administration](#upgrades-and-cluster-administration).

The main structural difference is placement. RabbitMQ runs one Raft group per quorum
queue and places leaders with `queue_leader_locator`. StrangeQ runs a fixed set of
shards and places each queue on one by a hash of its name; see
[How it scales](#how-it-scales).
[RabbitMQ compatibility](RABBITMQ_COMPATIBILITY.md#rabbitmq-concepts-in-strangeq) maps
RabbitMQ's cluster commands onto StrangeQ operations.

On one machine, with three nodes as separate processes over loopback, a StrangeQ
cluster moved 1.26x to 1.88x as many confirmed AMQP messages per second as a 3-node
RabbitMQ 4.4.1 cluster with quorum queues, had a lower confirm median at the same load,
and used 2.17x to 13.6x less memory per node. Those runs use a single queue, so they
measure one shard leader rather than spreading across nodes. See
[Benchmarks](BENCHMARKS.md#rabbitmq-44-head-to-head-december-2026) for the numbers,
the method and their limits.

## How it scales

Each queue hashes to one shard (`cluster.shards`, 32 by default, 1 to 1,024, fixed for
the life of the cluster). Each shard is its own Raft group with up to 3 voting replicas.
The replicas are chosen from all enrolled nodes by rendezvous hashing of the shard and
node IDs, and the top-ranked node is the shard's preferred leader. A cluster can
therefore have more than three nodes, and each node holds replicas of, and leads, a
share of the shards. Every node keeps one journal that all of its shard replicas write
to, capped by `cluster.journal_quota_bytes`.

```mermaid
flowchart LR
  Q1["queue: orders"] -->|hash| S3["shard 3"]
  Q2["queue: emails"] -->|hash| S17["shard 17"]
  S3 --> N1a["node 1 · leader"]
  S3 --> N2a["node 2"]
  S3 --> N4a["node 4"]
  S17 --> N3b["node 3 · leader"]
  S17 --> N4b["node 4"]
  S17 --> N1b["node 1"]
```

- **Adding a node.** When a node enrolls, each shard whose top three now include it
  adds it as a learner, promotes it to voter once it has caught up, then removes the
  replica that fell out of the top three. Leadership then moves to the shard's
  preferred leader. Rendezvous hashing moves only those shards, about 3/N of them in
  an N-node cluster. The cluster's control groups (catalog, auth and MQTT) keep up to
  three voters and don't move when a node joins.
- **Removing a node.** `remove_node` retires the node, and its shards re-replicate onto
  the next-ranked nodes. See [Upgrades and cluster administration](#upgrades-and-cluster-administration).
- **Leadership.** Leaders follow the hash, and `balance_leaders` evens them out after
  maintenance.
- **Limits.** The membership list is capped at 1,024 nodes in code, and the tests cover
  clusters of up to four nodes. Each shard holds up to 4,096 queues.
- **One queue, one leader.** A queue's publishes and deliveries go through its shard
  leader, so a single queue's rate is bound by that node, as a quorum queue's is by its
  leader. Many queues spread over every node's leaders. Placement is by hash, not
  balanced, so a few queues can land on the same node or shard.

Multi-queue scale-out throughput hasn't been benchmarked yet. The published benchmarks
use one queue.

## Availability

The unified Raft journal and clustering ship in release archives from v0.16.0 on.
Releases before v0.16.0 predate them. Use a v0.16.0 or later archive, or build
`amqp-server` from source at the same revision as this guide.
[Source build instructions](../QUICKSTART.md#from-source)

The legacy standalone WAL engine has been retired. Existing legacy WAL directories
(`wal/`, `metadata/`, `segments/`) are rejected at startup; start with a fresh
`storage.path`.

On restart of a standalone broker that has never activated peers, AMQP messages with
`delivery_mode: 1` or an omitted delivery mode are discarded and unsettled persistent deliveries
are requeued. In a peer-enabled deployment, messages remain in replicated
storage across individual broker restarts. Pending reliable dead-letter transfers
survive standalone restarts.

## Start one node, add peers later

This runs two brokers on one machine. The first one starts as a single-node local Raft
broker that can accept peers later.

### Start the first broker

Save this as `local.yaml` with a fresh data directory (omitting `cluster.id` already
starts in single-node local mode):

```yaml
network:
  address: "127.0.0.1:5672"
storage:
  path: "./local-data"
cluster:
  shards: 32
```

```sh
amqp-server --config local.yaml
```

On first start the broker creates its journal and prints a line like
`Cluster lineage: <id>; node ID: <n>`. Write both values down. The joiner needs them.
Keep the data directory for restarts. You can publish and consume on `127.0.0.1:5672`
right away.

### Create a peer token

Run this once per cluster. Every broker uses the same token. On multiple hosts,
distribute it as a secret file.

```sh
umask 077
openssl rand -base64 32 | tr -- '+/' '-_' | tr -d '=\n' > peer.token
```

### Turn on peer connections

While the first broker runs, add these lines under its `cluster` key. Keep the data
directory and the shard and storage settings.

```yaml
  peer_address: "127.0.0.1:7661"
  token_file: "./peer.token"
  allow_loopback_plaintext: true
```

Then send SIGHUP: `kill -HUP PID`. The broker opens its peer listener on port 7661 and
keeps its journal and its AMQP connections. Repeating this with the same settings is
safe. Keep the new config and the token for restarts. For brokers on separate hosts,
use [peer TLS](#peer-tls) instead of `allow_loopback_plaintext`.

Turning on peers is one-way for durability. If the node ran with
`storage.durability: process`, it switches to full durability and stays there, even if
the config still says `process`.

### Join a second broker

Save this as `node-2.yaml`. Replace `SOURCE_LINEAGE` and `SOURCE_NODE_ID` with the
values the first broker printed. Use a unique positive `node_id` and a fresh data
directory.

```yaml
network:
  address: "127.0.0.1:5673"
storage:
  path: "./node-2-data"
cluster:
  id: "SOURCE_LINEAGE"
  node_id: 2
  peer_address: "127.0.0.1:7662"
  seeds: ["SOURCE_NODE_ID@127.0.0.1:7661"]
  shards: 32
  token_file: "./peer.token"
  allow_loopback_plaintext: true
```

```sh
amqp-server --config node-2.yaml
```

The joiner enrolls when it starts. Never run `--initialize-cluster` on a joiner. Publish
with confirms on port 5672 and consume the same queue on port 5673 to check routing.
Add a third broker the same way with its own ID, ports and data directory.

With two voters, every commit needs both. Wait until three voters have caught up
before you count on surviving one broker failure. See
[Readiness and quorum](#readiness-and-quorum).

## Start a cluster with fixed seeds

Use this when every broker should have its peer listener from the start.
[Create a peer token](#create-a-peer-token) first.

Save this as `node-1.yaml`:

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

Write `node-2.yaml` and `node-3.yaml` the same way with their own `node_id`, ports and
data directory, and the same `seeds` list. `seeds` names one to three original voters.

Initialize each original voter once. It provisions the disk and exits. Then start all of
them:

```sh
for i in 1 2 3; do amqp-server --config node-$i.yaml --initialize-cluster; done
for i in 1 2 3; do amqp-server --config node-$i.yaml & done
```

`--initialize-cluster` refuses to run if it can reach an enrolled broker with the same
cluster credentials, so it won't overwrite a running cluster by accident. Use it only for
a new cluster.

### Add a node

Keep the cluster `id`, the original `seeds`, the shard count and the token. Give the new
broker a new `node_id`, its own `peer_address` and its own data directory, then start it
normally. It joins as a learner, catches up, and then votes.

If the original seeds are unreachable later, set `discovery` to the peer addresses of
brokers that are still enrolled. Keep `seeds` unchanged.

### Peer TLS

For traffic between hosts, drop `allow_loopback_plaintext` and set `peer_cert_file` and
`peer_key_file` to a certificate and key for the advertised peer address. Set
`peer_ca_file` if the certificate comes from a private CA. `peer_listen` changes the bind
address and keeps the advertised one. Plaintext peer traffic is only allowed on numeric
loopback addresses.

Any broker holding the token is trusted to take part in consensus, so guard it like a
password. Keep clocks on all brokers synced with NTP.

Client TLS and authentication are set up separately. See [TLS](TLS.md) and
[Authorization](AUTHORIZATION.md).

## Configuration reference

| Key under `cluster` | Default | Purpose |
|---|---|---|
| `local` | `false` | Optional compatibility flag. Single-node local Raft is the default whenever `cluster.id` is unset. |
| `id` | empty | Cluster ID. Turns on cluster mode for addressed brokers. Joiners use the lineage the first local broker printed. |
| `node_id` | required for peers | Unique positive node ID. Generated on first start for `local`. |
| `peer_address` | required for peers | Advertised peer `host:port`. |
| `peer_listen` | `peer_address` | Bind address for peer traffic. |
| `seeds` | required for addressed peers | One to three original voters as `node_id@host:port`. Same list on every broker. A `local` broker must not set it. |
| `discovery` | empty | Extra peer `host:port` addresses used to find enrolled brokers. |
| `shards` | `32` | Shard count, 1 to 1024. Fixed for the life of the cluster. Same value on every broker. |
| `journal_quota_bytes` | `0` (8 GiB) | Disk space the journal may keep on each node. 0 means 8 GiB. Allowed range 1 GiB to 8 GiB. |
| `token_file` | required for peers | Shared 32-byte token, unpadded base64url. |
| `peer_cert_file`, `peer_key_file` | empty | PEM certificate and key for peer TLS. |
| `peer_ca_file` | system roots | PEM roots for a private CA. |
| `allow_loopback_plaintext` | `false` | Allow peer traffic without TLS on numeric loopback addresses, for local tests. |
| `min_peer_protocol_version`, `max_peer_protocol_version` | `0` | Inclusive peer protocol bounds for compatible upgrades. Each unset bound defaults to the running protocol. |
| `experimental_*` | `false` | See [Experimental options](#experimental-options). |

Cluster data lives under `storage.path/cluster`. Relative paths resolve from the working
directory.

In cluster mode `server.maxmessagesize` can't exceed about 23.8 MiB with the default
frame size. The default of 16 MiB is fine. Startup fails if the value is too large.

## Durability

`storage.durability` sets what a publisher confirm promises on the Raft journal:

| Value | Before the confirm | Survives |
|---|---|---|
| `barrier` (default) | The write reaches a majority of replicas, each issuing `F_BARRIERFSYNC` on macOS or `fdatasync` on Linux | Process crash and OS crash. On macOS, a power cut can lose the last few confirmed writes still in the drive cache. |
| `flush` | Same, but with `F_FULLFSYNC` on macOS | Power loss too. On Linux it's the same as `barrier`. |
| `process` | No disk sync. Only for single-node local mode (without `cluster.id`) before peers are turned on | Broker process crash while the OS keeps running. Not an OS crash or power loss. |

Any other `storage.durability` value fails at startup.

`process` is the single-node mode the benchmarks compare with RabbitMQ classic queues,
which also don't sync before confirming. `barrier` on 3 nodes is compared with RabbitMQ
quorum queues, which sync on a majority.

## Journal space

Each node keeps at most `journal_quota_bytes` of journal on disk (8 GiB by default).
Space frees up as messages are consumed and acked.

When the journal nears its quota, the broker raises the disk alarm and sends
`connection.blocked` to clients that support it, so well-behaved publishers pause. This
journal alarm is always on and doesn't force-pause connections. If the quota does fill,
publishes wait for space instead of failing. The alarm clears as space comes back.

Memory and disk resource alarms are configured under `resourcealarms`. They always run
and pause publishing connections while raised. See [Metrics](METRICS.md) for the alarm gauges.

A long backlog, slow consumers, or dead letters that can't be delivered (see
[Behavior and limits](#behavior-and-limits)) all hold journal space.

## Readiness and quorum

With [telemetry](METRICS.md) on, `/health` reports whether the broker has enrolled in
the cluster. A ready broker can still hit a shard without quorum. To check that a
particular queue takes writes, publish to it with confirms. If enrollment stalls, check
the peer port, the seed list, the token, and the peer certificate and CA.

Restart a broker with its existing config and data directory. If a shard loses quorum,
bring back enough of its voters. New commits wait until it has a majority again.

### Leader loss and publisher confirms

If a shard leader fails while the broker the client is connected to and a majority of
voters survive, confirms and deliveries pause while a new leader is elected. The
connection and channel stay open.

When the outcome of a publish is unknown, the broker asks the shard which messages it
stored, acks those, and resends the rest. A leader change doesn't duplicate a message.

- A publish is stored at most once per queue while its channel stays open, across
  leader changes, lost replies, broker restarts and snapshot installs.
- An ack means stored. A nack means at least one routed queue didn't store the message.
  Other routed queues may hold it, as in RabbitMQ.
- The broker tries to settle an unknown outcome for up to 20 s, with at most 3
  attempts. The limit is 4 s on a connection with consumers, and for a message whose
  body is about 1 MiB or larger. After that it nacks, and the message may
  still have been stored.
- Nothing is deduplicated across a closed channel or connection. A client that
  republishes after reconnecting can create duplicates, and so can a confirm lost on
  the client socket.
- Publishes through the management API aren't deduplicated, and `tx.*` commits staged
  operations per queue on `tx.commit`.

If the broker the client is connected to dies, reconnect to another broker. Use
publisher confirms and idempotent consumers, and expect redelivery after a failure.

## Upgrades and cluster administration

StrangeQ supports mixed-version peer protocol negotiation for compatible rolling
upgrades. During an upgrade, set the inclusive
`cluster.min_peer_protocol_version` and `cluster.max_peer_protocol_version` on
brokers that need to accept both versions. A zero bound resolves to the
broker's own protocol version. The configured range must include the running
version. After the rollout, return both bounds to zero for strict matching.
Data directories and peers from builds before v0.16.0 are not compatible:
start such nodes from a fresh directory and upgrade every node together. New durable
MQTT queue records use MessagePack with binary payloads. Existing JSON records
remain readable and are delivered as subscribers drain their queues.

Cluster administration is available through the management API and web UI.

- `GET /api/strangeq/cluster` combines live peer metadata (protocol version,
  readiness, and drain state) with local Raft leadership and replication data.
- `POST /api/strangeq/cluster/plans` runs quorum and observation preflight checks
  without mutating state.
- `POST /api/strangeq/cluster/operations` executes catalog-persisted
  `drain_for_upgrade`, `undrain`, `remove_node`, and `balance_leaders` operations.

To perform a rolling upgrade one broker at a time:

1. Drain the target node with `drain_for_upgrade` so shard leaders step down cleanly.
2. Stop the drained broker, replace the binary, and start it again.
3. Confirm the broker is ready, then run `undrain`. Run `balance_leaders` after
   all nodes are upgraded if leadership needs rebalancing.

To retire a node permanently, run `remove_node`. The catalog writes a permanent
retirement tombstone so the removed node ID cannot rejoin. Downgrading a cluster's
on-disk data to an older incompatible format isn't supported.

## Behavior and limits

What works on the unified Raft journal, single node or cluster:

- Direct, fanout, topic and headers exchanges, exchange-to-exchange (E2E) bindings,
  auto-delete exchanges, and `alternate-exchange` routing.
- Durable, exclusive, auto-delete and server-named queues (non-durable,
  non-exclusive queues need `deprecated_features.permit.transient_nonexcl_queues`,
  as in RabbitMQ 4.3+), exclusive consumers, publish, `basic.get`, consume, ack, nack, reject and requeue, in the
  default virtual host `/`.
- Publisher confirms, `mandatory` returns, `basic.qos` prefetch, and AMQP transactions
  (`tx.*`) with bounded staging.
- Message TTL (`x-message-ttl`, per-message `expiration`), queue expiry (`x-expires`),
  and queue length limits (`x-max-length`, `x-max-length-bytes`, with `x-overflow`
  `drop-head` or `reject-publish`).
- [Dead-lettering](DEAD_LETTERING.md) (`at-least-once` and `at-most-once`) on
  rejection, TTL expiry, and length limits.
- Memory and disk alarms with `connection.blocked`, plus an always-on alarm when the
  journal nears its quota.
- Sibling `auth` and `mqtt` Raft groups for replicated credentials, permissions,
  MQTT sessions, and retained messages. Brokers host these groups even when
  their local management or MQTT listeners are disabled.

### Clustered MQTT persistence

See the [MQTT support matrix](MQTT.md#support-matrix) for client-facing behavior and limits.

When MQTT is enabled, session metadata and retained messages are replicated
through the sibling MQTT Raft group.

- **0-RTT local reads:** Each node hydrates an in-memory retained trie from committed
  Raft applies and restores, so retained lookups stay local with zero Raft round-trips.
- **Session fencing:** Monotonic `Epoch` numbers fence cross-node ClientID takeovers so
  stale connections from an older epoch are disconnected cleanly.
- **Bounded `msgp` snapshots and memory caps:** State snapshots use bounded
  MessagePack decoding with hard limits of `100,000` sessions and `100,000` retained
  messages (`64 MiB` total retained payload bytes).
- **Offline QoS 1/2 delivery.** Persistent sessions use durable queue shards.
  Deferred deliveries settle after MQTT PUBACK or PUBCOMP. When the session's
  owner is unreachable, a publishing broker can queue the delivery for the
  client's next connection. Regular live QoS 1 deliveries to a persistent
  subscriber also enter its durable queue before delivery. The broker batches
  claims and acknowledges them as the subscriber returns PUBACK.
- **Live routing.** Regular subscriptions receive live traffic from other MQTT
  brokers over the peer transport. For every matching exact
  `$share/<name>/<filter>` group, the broker that accepts the publication selects
  one connected member from replicated session state and sends that decision with
  the live peer publication. The selected broker rechecks that the client is still
  connected and subscribed, applies the current topic ACL, and caps delivery QoS by
  both the publication and subscription. Each matched group delivers its own copy,
  even when the selected client also gets a regular delivery or a copy from
  another shared group. Once a QoS 2 shared delivery starts on a persistent
  session, reconnect resumes it with the original packet ID and handshake stage.
  An assignment can expire while waiting for its first send. Session expiry
  ends the assignment. Before a durable assignment, delivery can still fail
  if the selected broker is unreachable.
  Retrying an uncertain publish can select another group member.
  Shared-target metadata is capped at 1,048,576 records, 65,535 bytes per client ID
  or filter, and a 16 MiB total peer publication. The total-size limit is normally
  reached first. When the metadata cannot be encoded, regular peer fanout continues
  with the plain publication while remote shared selections are omitted.

  Shared-target metadata uses a separate authenticated peer endpoint. During a
  rolling update within the same Raft command epoch, a definitive HTTP 404 from a
  peer without that endpoint occurs before dispatch, so the sender retries once on
  the plain live endpoint. Regular
  fanout therefore continues without retrying ambiguous failures, but cross-node
  shared selections assigned to an older peer are omitted. Older senders likewise do
  not make cluster-wide shared selections. Full clustered shared routing begins after
  every MQTT broker has the new endpoint; the normal peer authentication protocol
  range does not negotiate this endpoint independently.
- **Delayed and recovered Wills.** The broker records the MQTT 5 Will deadline
  as the earlier of the Will Delay Interval and session expiry. Reconnecting to
  the same session before the deadline cancels a pending Will. The broker
  preserves Will properties, including ordered User Properties and Message
  Expiry Interval, when publishing after restart. Will Delay Interval stays
  out of the PUBLISH packet. Topic ACLs use the original username and client ID.
  A failed or uncertain publication can be retried and may be delivered more
  than once. Non-retained QoS 0 Wills are best-effort when a peer is unavailable.
  MQTT listeners and bridge ingress wait for startup recovery while AMQP and
  peer transport can start.

Refused:

- Virtual hosts other than `/`.

Behavior that differs from RabbitMQ:

- A publish routed to several queues commits separately on each queue's shard, so a
  failure can leave it on some queues and not others. As in RabbitMQ, a confirm-mode
  publisher gets `basic.nack` for it and the channel stays open.
- Single acks and rejects are committed after the broker reads them, in order, without
  waiting for each commit. If a commit fails, the broker cancels that consumer with
  `basic.cancel` and the message is redelivered. Clients should handle consumer cancel
  notifications and re-subscribe. A consumer can also be cancelled this way during a
  leader change.
- An auto-ack (`noAck`) consumer is at-most-once. If it, its connection or the broker
  dies, up to about 100 messages already taken from the queue but not yet sent are lost.
- An at-least-once dead letter with no matching route waits on the source until a
  route appears. Those messages keep their journal space, so a dead-letter exchange with
  nothing bound can fill the quota and trip the disk alarm.

Operational limits:

- The shard count is fixed for the life of the cluster. One queue lives on one shard.
- Each shard holds up to 4,096 queues, 8,000,000 messages and 8,192 consumer sessions.
- Removing a broker via `remove_node` writes a permanent retirement tombstone; retired
  node IDs cannot rejoin, and a lost original voter's disk shouldn't be rebuilt with
  `--initialize-cluster`.

The [management API](MANAGEMENT.md#cluster-administration) runs on every broker and
provides live cluster observation, rolling-upgrade controls, and 14 `amqp_cluster_*`
Metrics Vitals tiles in the web UI. When telemetry is enabled, Prometheus exports
29 `amqp_cluster_*` metrics covering the node journal, Raft leadership, entry cache, and
queue-machine deliveries (see [METRICS.md](METRICS.md#cluster--raft-journal-amqp_cluster_)),
and `amqp_disk_usage_bytes` refreshes every 5s.
The [three-node demo](../src/amqp-go/examples/cluster-demo/README.md) starts a local
cluster you can stop and start from the browser.

## Experimental options

These are off by default and weren't used for the published benchmarks. Most of them
change the on-disk format, so pick them when you create a cluster, set them the same on
every broker, and keep them on every restart.

| Key under `cluster` | What it does | Requires |
|---|---|---|
| `experimental_raft_range_sync` | Linux only: uses `pwritev2(RWF_DSYNC)` for eligible journal appends. Other platforms keep normal sync. Can change between restarts and doesn't need to match across brokers. | |
| `experimental_raft_journal_dual_stream` | Two journal streams per node. Pick at provisioning. | `experimental_raft_range_sync` |
| `experimental_ack_and_claim` | Combines manual acks and delivery refill in one replicated command. Fresh cluster, every broker. | not with `experimental_assignments` |
| `experimental_assignments` | Delivers through committed consumer assignments. Fresh cluster, every broker. | not with `experimental_ack_and_claim` |
| `experimental_replica_bodies` | Lets a broker read 32-128 KiB delivery bodies from its own journal copy instead of the leader's. Can change between restarts. | `experimental_assignments` |
| `experimental_journal_body_compression` | Lossless compression of 32-128 KiB bodies in the journal. Clients get the original bytes. Fresh cluster, every broker. | `experimental_assignments` |
| `experimental_journal_small_body_compression` | Extends compression down to 1 KiB bodies. | `experimental_journal_body_compression` |
