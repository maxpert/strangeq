# Changelog

## [Unreleased]

## [0.16.0] - 2026-12-05

This is the first release with the Raft journal engine, clustering and MQTT in the
release archives. It was measured against RabbitMQ 4.4.1 on the same machine and RAM
disk, with RabbitMQ's own PerfTest and omq clients. StrangeQ wins every throughput and
memory cell, and every confirm-latency median. With 64 KiB messages at maximum rate it
delivers 1.66x RabbitMQ's throughput on one node and 1.75x and 1.26x on a 3-node cluster
against quorum queues, with 2.17x to 4.45x less memory per node. Held at the highest rate
RabbitMQ sustains, its median publisher confirm arrives 1.31x to 3.88x sooner with
64 KiB messages. In the 1 KiB workloads the medians are 14x and 108x sooner, but there
RabbitMQ is at its limit and most of its latency is time queued in the client's confirm
window. Two p99s are level within run-to-run variation: the single-node 64 KiB confirm
p99 and the MQTT 3.1.1 PUBACK p99 at 1,000 msg/s. The one figure where StrangeQ is
behind is the single-node 64 KiB end-to-end p99, by 5.8%. Some rows come from the
release code and some from its release candidate; see
[Benchmarks](docs/BENCHMARKS.md#where-each-number-comes-from).

### Added

- **Raft journal engine and clustering.** The default single-node broker and
  multi-node clusters use the same journal. Queues are spread over a fixed set of
  shards (32 by default), each with up to 3 voting replicas, and a shard keeps committing
  while one replica is down. Clients connect to any broker. Start with one node and add
  peers later, or start with up to three seed nodes. Peers authenticate with a shared
  token, and traffic between hosts needs TLS. See [Clustering](docs/CLUSTERING.md).
- `storage.durability: process` for a single Raft node. The broker doesn't sync to disk
  before confirming, so a confirm survives a broker process crash while the OS stays up.
  Adding peers switches the node to full durability for good.
- Journal quota, `cluster.journal_quota_bytes` (default 8 GiB per node). As the journal
  nears it, the broker raises the disk alarm and sends `connection.blocked`. When it's
  full, publishers wait for space instead of getting nacks. Space is freed as messages
  are acked, so a slow queue no longer keeps the whole journal alive.
- At-least-once dead-lettering on the Raft journal for messages rejected or nacked with
  `requeue=false`, on the same shard or across shards. See
  [Dead-letter exchanges](docs/DEAD_LETTERING.md).
- Publishes on the Raft journal are stored at most once per queue while the channel stays
  open, across leader changes, lost replies and restarts. When the outcome of a publish
  is unknown, the broker asks the shard what it stored, acks that, and resends the rest.
- Memory and disk alarms always run, as in RabbitMQ.
- Cluster observation, preflight plans, and management operations for draining,
  removing, and rebalancing brokers. Peers can negotiate a configured protocol
  version range during rolling upgrades between 0.16.x builds.
- MQTT 3.1.1 and 5.0 over TCP/TLS and WebSockets, with HTTP publish, retained
  message management, and SSE subscriptions. Raft backs persistent sessions and
  retained messages. Regular and shared subscriptions route across peers, and
  the broker recovers stored Wills after an abrupt restart. See the
  [MQTT support matrix](docs/MQTT.md#support-matrix) and
  [MQTT benchmark results](docs/BENCHMARKS.md#rabbitmq-44-head-to-head-december-2026).
- Opt-in AMQP and MQTT bridging with `mqtt.bridge_enabled` and dedicated
  `mqtt.ingress` and `mqtt.egress` exchanges.
- Replicated user, permission, MQTT ACL, and API key provisioning. Management
  reads use live auth state, and revoked users' MQTT connections are closed.
- A three-node demo under `src/amqp-go/examples/cluster-demo`.
- perftest flags for the published benchmarks: `-queues`, `-dlx` with `-dlq-consumers`,
  `-body random`, `-persistent`, `-fanout`, `-role`, `-queue-type`, `-autoack`,
  `-multiack`, `-prefill` and `-rate`, plus exit codes. With `-dlx`, perftest checks that
  every confirmed message reached a dead-letter queue exactly once.
- `src/amqp-go/scripts/local_rabbitmq.sh` runs a Homebrew RabbitMQ 4.4 as one node
  (classic queues) or a 3-node quorum cluster, with all state under one directory. It
  mirrors the RabbitMQ settings of `cluster_compare.py` and never touches the default
  Homebrew node.
- `src/amqp-go/scripts/cluster_compare.py` runs RabbitMQ's Java PerfTest against both
  brokers. See [the runner's guide](src/amqp-go/benchmark/CLUSTER_COMPARISON.md).
- Experimental `cluster.experimental_*` options, off by default. See
  [Experimental options](docs/CLUSTERING.md#experimental-options).
- Cluster telemetry on `/metrics` (2026-11-28). New `amqp_cluster_*` families: applied
  entries and bytes per command kind, deliveries by source (inline, hot cache, disk),
  journal recent-entry hits and misses, sync and directory-sync counts and time, retention
  bytes per holder, and shard groups led. The disk-usage gauge now refreshes every 5 s in
  cluster mode instead of 60 s, and the shutdown journal line adds `sync_ns`, `dir_syncs`
  and `dir_sync_ns`.

- `mqtt.prefetch`, RabbitMQ's key for the most unacknowledged QoS 1 PUBLISH packets
  delivered to a subscriber from its queue (default 16). An MQTT 5.0 client's Receive
  Maximum lowers it per session. Values from 1 to 2000 are accepted; higher values are
  refused at startup, matching the 2000 cap on AMQP consumer prefetch. A session's
  outgoing queue grows to its window instead of being allocated up front.

- Per-message stage tracing. `telemetry.stagesample` (default 64) traces one message in
  N through each stage from socket read to confirm, including replica appends and
  consume, and on a cluster an MQTT QoS 1 publish through to its PUBACK. Per-stage
  percentiles are served at `/debug/stages` on the telemetry listener and as
  `amqp_stage_*` metrics. 0 turns it off. Measured overhead was within 1%.
- New metrics: `amqp_cluster_hot_payload_bytes` (message bodies held in memory on the
  node), `amqp_reader_pending_peak_bytes` (the largest unread frame backlog any
  connection has held), `amqp_cluster_route_reads_total` (exchange lookups by source),
  `amqp_cluster_apply_body_checksums_total`, and per-peer counters for the Raft streams
  between nodes.
- Topic permissions can be read back through the management API:
  `GET /api/topic-permissions`, `/api/vhosts/{vhost}/topic-permissions`,
  `/api/topic-permissions/{vhost}/{user}` and `/api/users/{user}/topic-permissions`
  return RabbitMQ's fields plus the full topic ACL list. Definitions export and import
  carry `topic_permissions`.
- Passwords are stored in RabbitMQ's form, salted SHA-256 by default, with SHA-512 and
  MD5 accepted and existing bcrypt hashes still verified. The management API accepts
  and reports `hashing_algorithm`, and definitions export and import users and
  permissions as RabbitMQ 4.4 does. An HTTP publish authenticates in about 3 µs instead
  of 50 ms.
- `src/amqp-go/benchmark/native.py` runs the published head-to-head against RabbitMQ:
  both brokers as local processes, each run on a fresh RAM disk, driven by RabbitMQ's
  PerfTest and omq, with StrangeQ's latency runs held at the highest rate RabbitMQ
  sustains. `src/amqp-go/benchmark/matrix.py` runs a wider set of workloads.

### Changed

- A cluster shard leader sends new entries to its followers while its own journal write
  is in flight, instead of waiting for that write to finish. Proposal-to-send wait at
  the leader fell from about 0.5 ms to 13 µs (p50) on the 3-node 1 KiB latency runs,
  and leader syncs per entry did not rise. The journal gets the same records in the same
  order. Sole voters and control groups are unchanged, and a leader whose disk stalls
  still goes silent after one heartbeat interval.
- When a cluster broker dies, its consumers' unacked messages are requeued in about 4 ms
  instead of about 600 ms. Each broker holds a watch stream open to every peer. When a
  stream ends and the peer's port refuses a connection, that ends the dead process's
  sessions with one `GatewayDown` commit, with no wait for a probe tick. A stream that
  ends while its peer still accepts connections is no verdict. Those are counted in
  `cluster_peer_watch_lost_alive_total`.

- A standalone restart discards transient AMQP deliveries and requeues unsettled
  persistent deliveries. Peer-enabled deployments keep their replicated queues
  across broker restarts.

- Removed retired WAL storage options, recovery APIs, metrics, and management
  tiles. The Grafana dashboard uses Raft journal metrics.
- A single node in `storage.durability: process` writes one journal frame per
  publish instead of two. The commit point is written with the next entry
  instead of in a separate frame. After a crash the node re-applies its log
  and recovers exactly the messages it had confirmed.
- A single node in `storage.durability: process` no longer stops publishing while a
  checkpoint waits for the journal to reach disk. The checkpoint asks for a recovery
  root and returns. The writer publishes a root once at least 1 s and 64 MiB of new
  journal have passed since the last one, within 5 s of unrooted writes, or at once
  when space is short. A helper goroutine syncs the
  root's sealed files first, so the writer only syncs the active extent, the root and
  the directory. Full-durability nodes still wait. New metrics:
  `amqp_cluster_journal_certifies_total`, `amqp_cluster_journal_certify_seconds_total`,
  `amqp_cluster_journal_presync_seconds_total` and `amqp_cluster_journal_uncertified_bytes`.
- Internal storage and replication formats are now msgp keyed maps (2026-11-28). This covers queue
  commands, replies and pages, the cluster catalog, identity and activation files, the exchange
  machine, process recovery roots and the ref snapshot header. Each record frame carries its kind
  at byte 1, and every decoder checks lengths before it allocates. Publish batches share repeated
  envelope headers through a per-batch dictionary, so each header is stored once per batch. On
  the 1 KiB runs the journal writes about 70 B less per message (-6%), settle entries are about
  half the size, and the 3-node 64 KiB dead-letter workload confirms 7% faster. The queue machine has
  one format, and the upgrade command and old snapshot paths are gone.

- The Raft journal syncs the way RabbitMQ quorum queues do: `F_BARRIERFSYNC` on macOS
  and `fdatasync` on Linux under `barrier`. `flush` issues `F_FULLFSYNC` on macOS.
- The broker pipelines publishes per connection, batches consumer acknowledgments,
  and applies committed entries sooner. A single-voter shard can start the next
  barrier write while applying the previous durable batch. See the measured
  [AMQP results](docs/benchmarks/history.md#local-append-overlap-and-publish-admission).
- On a cluster, a batch of single acks that covers every delivery still unacked on
  its channel goes to the queue at once instead of waiting 250 µs for more acks,
  since none can arrive until it frees credit. A 3-node prefetch-10 consumer on the
  leader node moves 1.36× as many messages (5,144 to 6,986/s).
- When active consumers are draining a queue near 16,384 ready messages or 8 MiB
  of estimated ready data, an ordered publisher waits for room for its next
  batch. Synchronous publishers use the reader's half-depth resume threshold.
  Pending dead letters contribute to backpressure.
- Durable MQTT queue records use MessagePack with binary payloads. Existing
  queued JSON records remain readable. See the [MQTT benchmark results](docs/benchmarks/history.md#messagepack-queue-records).
- On a single `process` node, a persistent MQTT session gets its delivery credit
  back when the client's PUBACK arrives, as a RabbitMQ classic queue consumer does.
  The next message is sent while the acknowledgment is still being stored. Clustered
  and `barrier` nodes still return credit once the acknowledgment commits.
- On a single `process` node, a persistent MQTT session's PUBACKs are stored in the
  same commit as the claim of its next messages instead of in a commit of their own.
  PUBACKs that arrive once the queue is empty are stored on their own, as before.
- An MQTT publish to an idle queue is stored at once instead of waiting up to 250 µs
  for more publishes. A connection can stage up to 4 MiB of QoS 1 publishes while the
  previous batch commits (was 1 MiB).
- MQTT PUBLISH bodies up to 128 KiB are read into one buffer of their exact size, and
  over TCP a payload of 32 KiB or more is sent without copying it into the frame.
- SSE subscribers follow RabbitMQ's MQTT QoS 0 rule: a message is dropped only while
  the subscriber's socket is busy and more than 200 messages are already queued for
  it. Publishers never wait for SSE subscribers. Drops are counted in
  `amqp_mqtt_live_dropped_total{reason="qos0_backlog"}`. Each published message is
  encoded once for all matching SSE subscribers, and the HTTP bridge's SSE JSON no
  longer escapes `<`, `>`, and `&` (the same JSON values).
- Dead-lettering into a queue that has consumers no longer copies the message body.
  A dead-letter queue with no consumers, or deeper than 4,096 messages, still gets
  copies.
- A deep queue keeps its backlog in a compact form. Past 16,384 ready messages, new
  journal-backed messages are stored as 16-byte records in chunks of 4,096. Each
  chunk moves back to the head of the queue as consumers reach it. Ready-message
  bookkeeping falls from 221 to about 20 bytes per message, so a shard now holds up to
  8,000,000 messages (was 2,000,000). An unacked message keeps at most 128 refilled
  bodies alive, and a pending dead letter keeps none. Delivery order, TTL, requeue
  position, max-length, purge, snapshots and restart recovery stay as before.
- Several consumers calling `basic.consume` on a new queue at the same time all attach.
  Before, some got `541 INTERNAL_ERROR`.
- Queue and exchange declare, delete, purge and bind retry during a leader change
  instead of closing the connection with 541.
- On a cluster, a publish whose outcome is unknown, or whose shard has no leader, is
  held until the shard answers, as RabbitMQ holds a quorum queue confirm, instead of
  being nacked after 20 seconds (4 seconds without a leader). This includes publishes
  held under the disk or journal alarm. Only a connection that also consumes still
  gets a nack after 4 seconds, since its acks wait behind the held publish.
- A publish without confirms whose outcome can't be settled no longer closes the
  connection with 541. It's logged and counted in
  `amqp_publish_refused_total{reason="unresolved"}`. Confirm publishers still get a nack.
- Acks or rejects for the deliveries of a consumer the server ended (its queue was
  deleted, or its session failed) are ignored instead of closing the connection
  with 541.
- Connections opened while 32 or more are already open use smaller buffers, which
  lowers memory with many connections.
- `network.readbuffersize` and `network.writebuffersize` default to 0, which leaves the
  OS socket buffers and their autotuning in place, as RabbitMQ does when `recbuf` and
  `sndbuf` are unset. Before, every connection was pinned to 256 KiB. A pinned receive
  buffer can't grow while the broker holds a publisher back, so the kernel dropped
  segments and the publisher waited out a 200 ms retransmit. A positive value still
  pins the buffer.
- The broker gives the Go garbage collector at least 64 MiB of headroom over a small live
  heap, at most 8 times the live heap. With a live heap of a few MB it collected about
  40 times a second. A `GOGC` set in the environment turns this off.
- The Raft publish and consume path no longer makes a deadline context and timer for each
  routing step of each message, and a 1 KiB publish reuses its command storage. Delivery
  frames, the content header and the journal envelope are written straight into their
  buffers. At 20,000 msg/s of 1 KiB a single node allocates about 10% fewer bytes and
  collects garbage about 12% less often, and p99 delivery latency falls by about 10%.

- Cluster publishes at low and moderate rates no longer wait for the previous batch to
  commit. A single message is issued into the publish window at once, and a partial burst
  waits behind batches in flight only once they carry 64 KiB. At 1,000 msg/s on a 3-node
  cluster, confirm latency falls by about 30% at the median and 60% at p99.
- Clustered MQTT follows RabbitMQ's session model. A client's QoS 0 filters bind one queue
  and its QoS 1 and 2 filters another, so overlapping filters deliver once per queue at
  the highest QoS granted. MQTT 5.0 No Local, Retain As Published, Retain Handling and
  Subscription Identifiers work across peers. A new subscription replays the retained
  messages for that exact filter. A disconnected persistent session keeps its QoS 0
  messages, and each one is settled once it is written. A publisher whose subscriber's
  queue is over its mark is paced and shown in state `flow`, unless the publisher
  subscribes too. Cluster MQTT session queues are consumed through push sessions, and
  a gateway that leaves the cluster is marked down so other nodes stop forwarding to it.
- A single node confirms large publishes much sooner. Each connection may now queue
  unread frames up to one publish batch (1 MiB) per batch it keeps in flight, plus one
  frame, and is read again once half of that is free, as RabbitMQ's credit flow works.
  Before, a connection could queue 32 MiB, about 490 messages of 64 KiB, ahead of the
  broker, and each publish waited about 16 ms in that queue. At 24,700 msg/s of 64 KiB
  the confirm p50 is now 0.12 ms. A cluster node, or a single node in `barrier` or
  `flush`, keeps a window of 16 batches. The
  default `network.readeroverflowhardcapbytes` rises from 64 MiB to 96 MiB.
- A 3-node cluster in `barrier` durability delivers committed bodies of 32 KiB and up
  from memory, as a RabbitMQ quorum queue does, instead of reading every one back from
  the journal. Disk reads per delivered 64 KiB message fell from 1 to 0.02-0.08.
- Message bodies held in memory share one 64 MiB budget per node instead of eight
  fixed 4 MiB buckets. When the budget is full the newest body is refused instead of
  the oldest evicted, so the head of each queue, the next to be delivered, stays in
  memory. One busy queue can use the whole budget. A body that has sat in memory for at
  least 2 seconds is the exception, whether undelivered (a paused consumer, a
  dead-letter queue) or delivered and not yet acked: its shard evicts it, oldest first,
  to make room for new bodies, so an idle backlog can't starve an active queue that
  shares its shard. The shard notices about 2 seconds after it starts refusing, and
  within 2 to 4 seconds of a body's arrival while it keeps refusing; when refusals are
  sparse it can take longer. An active queue on any other shard is guaranteed one
  eighth of the budget (8 MiB).
- Raft traffic between nodes runs on long-lived authenticated streams to each peer
  instead of an HTTP request per batch, with several batches in flight per follower.
  Each node keeps the last 128 MiB of Raft entries in memory (was 16 MiB), enough to
  cover the replication window, so followers no longer fall behind reading entries back
  from disk.
- A follower no longer syncs its journal when an append only moves the commit index.
  The commit is written with the next entry, as RabbitMQ's Raft followers do.
- Publishes route on each node's own copy of the exchanges and bindings, updated as the
  node applies changes, instead of asking the exchange's shard leader for each burst.
  A publish that follows a declare or bind on the same node always sees it.
- Journal housekeeping (deleting retired files, preparing the next one) no longer runs
  on the journal writer, and the statistics poll reads queues from the node's own
  replicas. On 3 nodes, the 64 KiB 1 producer / 1 consumer p99 fell from about 12 ms
  to about 7 ms, and the 64 KiB MQTT p99 at 1,000 msg/s from about 1.2 ms to 0.95 ms.
- A publisher waiting for a queue to drain is woken as soon as there is room, instead
  of at its next 5 ms check.
- On a single `process` node, the recovery-point sync runs beside the journal writer
  instead of on it, so publishes no longer wait for it.
- On arm64, journal checksums run three CRC32C chains in parallel. A 64 KiB body takes
  2.2 µs instead of 6.1 µs. A single `process` node also no longer checksums each large
  body a second time when it applies it.
- A deep backlog of journal-held messages costs about 95 bytes of memory per message,
  down from about 270.
- MQTT 3.1.1 QoS 1 publishes are pipelined like MQTT 5.0 ones instead of waiting for
  each commit. As in RabbitMQ, an unauthorized publish or a failed commit closes a
  3.1.1 connection after the PUBACKs it already earned, and a PUBLISH whose packet ID is
  still waiting for its commit is ignored, for both versions.
- On a cluster, an MQTT session's queue is placed on a shard led by the node its client
  connected to, as RabbitMQ's default `client-local` leader locator does. A resumed
  session keeps its queue where it is.
- WebSocket payloads are unmasked eight bytes at a time.
- Dead-lettering follows RabbitMQ 4.4.1's strategies. At-most-once dead letters (the
  default) are delivered without confirmation on every path: a full `reject-publish`
  classic target drops them, a quorum target takes them past its max length, and one
  with no route is dropped. A quorum queue declared `at-least-once` without
  `reject-publish` overflow or without a dead-letter exchange is accepted with
  RabbitMQ's warning and runs at-most-once, or without dead-lettering when there is no
  exchange. A classic queue still refuses `at-least-once`.
- Memory and disk alarms follow RabbitMQ's defaults. They always run. The memory high
  watermark defaults to 0.6 with a 1 s check and accepts RabbitMQ's absolute units, and
  0 blocks publishers at once. The Go runtime memory limit is 90% of the watermark, and
  memory goes back to the OS while the alarm is raised. The disk free limit defaults to
  50,000,000 bytes.
- Runtime and queue-depth metrics refresh every 5 s, RabbitMQ's statistics interval.

### Fixed

- A single node paces an MQTT QoS 1 publisher to its subscriber's queue, as a cluster
  does. The subscriber's session reads its queue without registering a consumer, so the
  depth mark never held the publisher and the queue grew without bound.
- With several publishers on one node, the buffers that carry publish batches to the
  journal are reused again. A full buffer pool kept buffers of sizes that were never
  asked for again and turned away the 1 MiB batch buffers in demand, so 69% of batches at four
  publishers allocated a fresh 1 MiB buffer. A full pool now drops its oldest buffer.
- A consumer on a Raft queue is no longer cancelled when committing its acks, nacks or
  rejects takes longer than 4 s, for example while a shard has no quorum or its leader
  changes. As RabbitMQ does, the broker resends the settlement until the shard answers,
  so the consumer keeps its queued settlements and its connection, and a rejected message
  is dead-lettered once. Only a certain answer, such as a deleted queue or an expired
  session, ends the consumer. While a settlement waits, a warning names its queue once a
  minute, and `amqp_cluster_sessions_in_pursuit` and
  `amqp_cluster_session_pursuit_oldest_seconds` report it. basic.cancel, channel.close
  and connection.close still complete within 4 s during an outage.
- A single node in `storage.durability: process` could refuse to open its journal after
  a host reset, and a message kept only by a checkpoint could lose its body. The
  recovery point now keeps and syncs every journal file that holds a body a checkpoint
  still references. Recovery also deletes no journal file until it has checked that no
  checkpoint references it.
- AMQP behaviour now matches RabbitMQ 4.x in these cases:
  - `basic.consume` and `queue.bind` with `no-wait` send no reply.
  - `basic.consume` with an empty queue name uses the channel's last declared queue.
  - `queue.bind`/`queue.unbind` with an empty queue and routing key bind on that
    queue's name.
  - `basic.qos` applies only to consumers created after it.
  - A routable mandatory publish refused by `reject-publish` without confirms is
    dropped instead of returned.
  - A malformed `expiration` closes the channel with 406 and RabbitMQ's reply text,
    after the exchange checks (404, 403) and before the `user_id` check. The
    management API publish answers 400 for it, and publishes to `amq.default`
    reach the default exchange. Publishing to an internal exchange
    says `cannot publish to internal exchange`. The management API publish
    checks in RabbitMQ's order: a missing exchange is 404 before the body is
    read, then a property of the wrong type is 400 `["not_string","expiration"]`
    (or `not_int`), then an internal exchange, then the expiration.
  - A reply text that is still over 255 bytes after RabbitMQ's 255-character
    limit (multibyte characters) closes the connection with `541 INTERNAL_ERROR`,
    as RabbitMQ does when it cannot encode the close.
  - A queue redeclare compares the arguments of the queue's type (`x-queue-type`),
    and reports a value present on both sides as RabbitMQ prints it. It checks
    equivalence only: argument values are validated when a queue is created,
    not on the redeclare of an existing one. A queue declared without
    `x-queue-type` stores `x-queue-type: classic`, as RabbitMQ does.
  - A new queue refuses arguments that only another queue type defines, with
    406: classic, quorum and stream alike. An unknown or non-string
    `x-queue-type` is 406, also on a transient declare.
    **At-least-once dead-lettering now needs `x-queue-type: quorum`**:
    a classic queue refuses `x-dead-letter-strategy`.
  - Non-durable and exclusive queues, with their messages and bindings, are
    deleted when a single-node broker restarts.
  - A definitions import skips a queue that would be refused as transient and
    non-exclusive, instead of failing it, and leaves an existing queue as it is.
    The import and the management queue PUT ignore `exclusive`: no connection
    owns such a queue, so an exclusive one is declared as non-durable.
  - No `basic.deliver` follows `basic.cancel-ok`, or the server's
    `basic.cancel`, for that consumer tag.
  - Cancelling an auto-ack consumer no longer loses messages. Every message the
    queue already handed to the consumer is delivered before `basic.cancel-ok`.
    Before, messages already settled for it could be dropped, and some of those
    drops weren't counted in `amqp_deliveries_dropped_total`.
  - A quorum queue that is exclusive, auto-delete or non-durable is refused with
    406 `invalid property '...'`, and a server-named quorum queue with 406, as in
    RabbitMQ. A server-named queue of an unknown type gets 406 `unknown queue type`.
    The management queue PUT ignores the body's `type` field, and a definitions
    import ignores it too and skips a queue that's refused this way.
  - A consume that conflicts with an exclusive consumer gets 403 instead of 405.
  - Cancelling a manual-ack consumer leaves its unacked messages on the channel,
    as in RabbitMQ. Acks, nacks, rejects and `basic.recover` after
    `basic.cancel-ok` settle them; before, they were requeued at the cancel and
    later acks were ignored. The channel's close, or its connection's, requeues
    what is left. The cancel still frees an exclusive consumer's lock and deletes
    an auto-delete queue whose last consumer it was; a settlement of a deleted
    queue's delivery is ignored, also after the cancelled consumer's lease
    renewal has noticed the delete. This holds for any number of unacked
    messages (up to the 2000 delivery credit), and a channel that consumes and
    cancels in a loop holds one broker session per queue, not one per cancel.
  - A requeued message goes back to its original place in the queue, as in a
    RabbitMQ classic queue: nack and reject with requeue, `basic.recover`, a
    consumer cancel and a channel or connection close all requeue in publish
    order. Before, requeued messages went to the back of the queue. A message
    no client received (claimed for a consumer the client cancelled, or whose
    dead-lettered body couldn't be read) goes back without `redelivered`.
  - `queue.delete` with `if-empty` or `if-unused` and `exchange.delete` with
    `if-unused` are refused with RabbitMQ's text, for example
    `PRECONDITION_FAILED - queue 'q' in vhost '/' not empty`.
  - `x-queue-type: stream` is refused with 406, as an unknown type is, until
    streams are implemented. Before, the declare made a classic queue.
  - A publish that a target queue fails to store gets `basic.nack` in confirm mode,
    and the channel stays open. The other queues the publish routes to keep their
    copy, on both the per-message and the batched fanout path. Before, the failure
    closed the connection. Counted in `amqp_publish_refused_total{reason="target_failed"}`.
  - Declaring a new queue that is neither durable nor exclusive closes the
    connection with 541, as RabbitMQ 4.3+ does for the deprecated feature
    `transient_nonexcl_queues`. Set `deprecated_features.permit.transient_nonexcl_queues: true`
    to allow it. The management API answers 400 for such a queue, and a definitions
    queue without `durable` is durable. `perftest` declares durable queues by default.
- Build with Go 1.27.4 and use `amqp091-go` 1.14.0 to pick up upstream
  maintenance and security fixes.
- AMQP delivery, get and return paths split message bodies using the receiving
  connection's negotiated frame limit.
- Management login lockout now works as documented. The failed-login limit is checked
  before the password. After `security.authfailurelimit` failures from a client, every
  login from that client gets 429, with the right password or not, until its window
  passes (`security.authfailurewindowms`, one minute when it's 0). This covers session
  login and HTTP Basic. Before, a correct password still logged in during a lockout.
  Each client's window starts at its own first failure, `Retry-After` is the seconds
  left in it, and IPv6 clients are grouped by /64 like the AMQP listener. Lockout
  refusals count in `amqp_management_rate_limited_total` (session login included) and
  show as `amqp_management_auth_failures_total{reason="locked_out"}`.
- Management health checks no longer always report ok. `disk-space` returns 503 while
  the disk alarm (including the journal alarm) is active. `aliveness` returns 503 while
  the AMQP listener is down. Any single check that fails returns 503.
  `below-node-connection-limit` and `certificate-expiration` return 501 and are no
  longer listed. The 501 reply for `ready-to-serve-clients` says to use `/api/health`.
- `amqp_resource_alarm_active` kept its old value on brokers with more than 2,000
  queues. It now updates on every poll.
- Under a heavy backlog the connection reader could lose its place in the frame stream
  and close producer connections with `frame exceeds frame-max`, leaving publishes
  unconfirmed.
- On the Raft journal, a node with `process` durability could corrupt its journal under
  sustained load.
- A follower that fell far behind could refuse the very acks that would free its journal
  space, which stalled dead-lettering across the cluster. It now catches up from a
  snapshot, and a node near its quota hands shard leadership to a node with room.
- Dead-lettering could deadlock near the journal quota and stay stuck after a restart.
- Dead-lettering on 3 nodes fell behind publishers and tripped the journal alarm.
- A 3-node cluster could stay in the journal alarm after its dead-letter backlog
  drained. A replica that fell behind while the journals filled could catch up only from
  a snapshot. Leaders under pressure refused to send it, and followers past their
  refusal line refused to stage it, so each node held space that only another node's
  snapshot could free. As in RabbitMQ, the alarm now blocks only publishers:
  - Under pressure, the quota admits commands by what they do to journal space, so
    dead-letter moves and acks keep their room after publishes stop.
  - A pressured leader still streams snapshots.
  - A follower stages a snapshot that replaces at least as many bytes of its stale
    copy from a catch-up budget above the quota's lines.
  - Reclaim frees the dead bytes of journal extents that still hold checkpointed
    entries.
  - basic.consume, basic.get and consumer lease renewals that a leader refuses as busy
    wait for space while the connection is open instead of failing after 4 s.
- Acks sent just before an unclean disconnect are committed instead of requeued,
  including acks of a cancelled consumer's messages and of `basic.get` messages.
- Deleting a queue while a consumer read one of its messages after a restart could stop
  that queue's shard.
- A redundant MQTT acknowledgment wake no longer requests another offline queue
  page when it releases no receive credit.
- An MQTT client that publishes and subscribes with large payloads could be disconnected
  with a broken pipe: the reader's PUBACK waited for a writer blocked on that same client.
  Replies now go out behind the current write without blocking the reader.

- On a cluster, a publish the broker had read before a `channel.close` or
  `connection.close` could be dropped if it was waiting for queue room or for a busy
  shard. Without confirms it was lost silently; with confirms it was never confirmed.
  As in RabbitMQ, every publish read before the close is now stored, and confirmed,
  before `close-ok`. A close waits at most one request deadline for busy shards.
- A publisher that gave up waiting in the publish limiter could leave the limiter's
  waiter list corrupt, which could hang every publisher on the node.
- Cluster dead-lettering could stop for good under load when looking up the
  dead-letter exchange was slow, and a failed lookup could dead-letter a message to
  only part of its route. Dead letters now route on the node's own copy of the
  exchanges, and an unknown answer moves nothing that round.
- A message at the head of a cluster queue now expires when its TTL passes, as in
  RabbitMQ.
- The cluster queue-depth mark now holds back a producer that waits for its own
  confirms. Before, such a producer kept publishing past the mark: 22,756 messages
  confirmed against 2,275 consumed in one test.
- `basic.consume` after a long publish backlog could fail with 541 when the commit of
  its session took over 4 s. It now waits for the commit while the connection is open.
- An MQTT client connecting while its session queue's shard moved to its preferred
  leader could get `0x88 Server unavailable`. The queue declare is now retried while
  its outcome is unknown.
- MQTT 5 clients that send Request Problem Information, Request Response Information
  or Authentication Data in CONNECT are accepted, as in RabbitMQ. Before, the
  connection was closed as malformed. A CONNECT with an Authentication Method gets
  CONNACK `0x8C Bad authentication method`, as in RabbitMQ.
- An MQTT session queue is no longer recreated by a stale connect after a clean-start
  takeover, when the connecting node can see the takeover. A connection replaced
  while it is still connecting is closed without a CONNACK, as in RabbitMQ.
- A leadership transfer to a live, caught-up peer could be refused with "learner has
  not caught up". Peers heard from within one election timeout now count as live.
- A journal write failure could crash a cluster node instead of stopping the group
  cleanly. A restart recovered its data.
- A data race between the resource-alarm broadcast and a connection still in its
  handshake.
- A forced journal seal could hang on a stale size estimate, and shutdown now waits for
  the metrics collector and the alarm monitor.
- A configuration with information units (for example `1228MiB`) written out as JSON
  could not be read back.

### Upgrade notes

- From v0.15.0 or earlier releases: the legacy WAL storage is gone and is not migrated.
  A `storage.path` holding `wal/`, `metadata/` or `segments/` is refused at startup.
  Drain your queues, then start 0.16.0 on a fresh `storage.path`.
- `storage.durability: none` is refused at startup. Use `process` (single node only) for
  the closest behaviour, or remove the key for the `barrier` default.
- Retired 0.15.0 keys stop the broker at startup with a message naming the key:
  `storage.crccheck` and the legacy engine settings (`engine.wal_*`, `engine.segment_*`,
  `engine.compaction_*`, `engine.hot_cache_*`, `engine.max_queue_backlog`,
  `engine.unsafe_recovery`, `engine.shared_body_*` and `engine.unlimited_prefetch_cap`).
  Remove them. Only `engine.consumer_select_timeout_ms` and
  `engine.consumer_max_batch_size` remain.
- `resource_alarms.enabled` is reported as an unknown key and ignored, since the alarms
  always run.
- Memory and disk alarms now always run with RabbitMQ's defaults (watermark 0.6, disk
  free limit 50,000,000 bytes). In 0.15.0 they were off.
- Raft data directories written by any source build before 0.16.0 are refused (shard
  snapshot format 2, queue machine format 8, or "trailing pin bytes" checkpoints). Start
  those nodes from a fresh directory.
- 0.16.0 peers don't talk to any earlier build: stop every node of a source-built
  cluster and upgrade them together. Peer protocol negotiation
  (`cluster.min_peer_protocol_version` / `max_peer_protocol_version`) applies to rolling
  upgrades between 0.16.x builds that share a protocol range.
- Keep broker clocks in sync with NTP. A broker whose clock runs far ahead can't settle
  unknown publish outcomes until real time catches up, so those publishes are nacked.

## [0.15.0] - 2026-11-09

### Breaking changes

This release removes exported Go symbols and configuration keys that nothing in the
module used. They're removed, not deprecated, so Go code that imports them must be
updated.

**Removed exported symbols**

- `interfaces`: `Config`, `Transactional`, `ConnectionHandler`, `ResourceVHost`,
  `StorageStats`, `MetadataStats`, `ErrCorruptedStorage`, `ErrRecoveryInProgress`.
- `config`: `(*AMQPConfig).GetManagement`, `(*AMQPConfig).GetResourceAlarms`.
- `config.ConfigBuilder` setters: `WithHeartbeat`, `WithTCPKeepAlive`,
  `WithBufferSizes`, `WithCRCCheck`, `WithTLSCA`, `WithAuthentication`,
  `WithFileAuthentication`, `WithAuthorization`, `WithVirtualHost`,
  `WithAccessControl`, `WithAuthFailureLimit`, `WithTelemetry`, `WithDaemonize`,
  `WithProtocolLimits`, `WithCacheSize`, `WithMaxFiles`, `WithRetention`.
  `ConfigBuilder`, `NewConfigBuilder`, `FromConfig`, `Build`, `BuildUnsafe` and the
  other setters stay.
- `protocol` method-ID constants: `ConnectionStart`, `ConnectionSecure`,
  `ConnectionTune`, `ChannelOpenOK`, `ExchangeDeclareOK`, `ExchangeDeleteOK`,
  `QueueDeclareOK`, `BasicQosOK`, `BasicConsumeOK`, `BasicReturn`, `BasicDeliver`,
  `BasicGetOK`, `BasicGetEmpty`, `BasicRecoverAsync`, `BasicRecoverOK`,
  `ConfirmClass`, `ConfirmSelectOK`. `BasicGet` and the `tx` constants stay.
- `protocol`: `(*Frame).MarshalBinaryPooled`,
  `(*Connection).HasPendingConfirmNacks`, `EncodeHeaderFrameForChannel`,
  `FragmentBodyIntoFrames`, `NewTxSelectFrame`, `NewTxCommitFrame`,
  `NewTxRollbackFrame`, `ParseTransactionMethod`. The `NewTx*OKFrame` constructors
  stay.
- `server`: the `AMQPServer` constant, `(*Server).StartWithQuitChannel`,
  `(*ServerBuilder).WithLogger`, `(*ServerBuilder).WithProtocolLimits`,
  `(*ServerBuilder).WithConnectionHandler`, and the `RecoveryOutcomeBenign` and
  `RecoveryOutcomeFatal` constants. `RecoveryOutcomeDegraded` stays.
- `errors`: `ContentTooLarge`, `NoRoute`, `NoConsumers`. `broker.ErrNoRoute` is
  unaffected.

**Removed configuration keys**

- `storage.cachemb`, `storage.maxfiles` and `storage.retentionms`. They were accepted
  but had no effect. A config that sets them now gets an unknown-key report at load.

### Fixed

- `amqp_messages_redelivered_total` and the management UI's Redelivered tile always
  read zero in the standard build. They now count redeliveries.
- In the management UI, gated controls (Create binding, Close connection, delete
  binding) could stay disabled for good if the user's capabilities loaded after the
  screen rendered. They now update when capabilities arrive or change.
- A race when several publishers wrote to the same queue at once could leave the
  broker's record of the newest published delivery tag behind the real one.

### Changed

- Raw-protocol tests no longer fail just because a CI host is slow. Frame reads are
  bounded by one stall guard, `SQ_WSB_FRAME_DEADLINE` (default 10 s).
- The README performance table was re-measured on 0.15.0 in the default `barrier`
  mode. StrangeQ is ahead of RabbitMQ 4.4 classic queues on four of the five
  workloads and ties on the fifth, with 12% to 79% less peak memory.

## [0.14.3] - 2026-11-09

### Fixed

- A broker shutting down while a client was finishing the connection handshake could
  drop the socket without sending `connection.close`. Clients saw the connection die
  (the client library reports `501 FRAME_ERROR`) instead of getting
  `320 CONNECTION_FORCED`. The broker now gives such a connection up to 500 ms to
  finish opening and then sends the 320 close. A connection that never sends
  `connection.open` is still just closed, since AMQP doesn't allow a close frame
  before that point. Shutdown time stays bounded either way.

## [0.14.2] - 2026-11-09

### Added

- Management `/api/connections` objects report `secure` (with the legacy alias
  `ssl`) and `auth_mechanism`, as RabbitMQ does. `secure` is `true` only for
  connections accepted on the TLS listener, never because of the SASL mechanism, so
  `PLAIN` over plain TCP reports `false`. `auth_mechanism` is the mechanism that
  authenticated the connection, such as `PLAIN`. It's empty when authentication is
  off or the handshake hasn't finished. These fields only report; TLS support is
  unchanged.
- The connections screen shows a labelled `SSL` badge on secure connections, and the
  connection detail page shows SSL Yes/No and the auth mechanism.

## [0.14.1] - 2026-11-09

### Changed

- Management Metrics tab fixes (see [docs/METRICS.md](docs/METRICS.md)):
  - `amqp_consumer_register_errors_total`, `amqp_deliveries_dropped_total`,
    `amqp_deliveries_requeued_total`, `amqp_delivery_send_errors_total` and
    `amqp_publish_refused_total` are shown in their own groups instead of `Other`.
    `Other` is only for families the UI doesn't know.
  - The `Unroutable` tile is a warning, not an error. A mandatory publish with no
    matching binding is a normal outcome for the caller.
  - The `WAL full flushes` tile is an error only under `barrier` durability. Under
    `storage.durability: flush` a full flush per confirm is expected, so the tile is
    informational.
- Tile values follow documented rules: a family the broker doesn't emit shows a dash
  with "not emitted by this broker", a filtered sum that matches no series shows `0`,
  other selectors that match nothing show a dash, and a malformed `=~` or `!~`
  pattern shows a dash naming the pattern instead of a misleading `0`.

### Fixed

- `config.sample.yaml` and the config docs claimed every `storage.durability` value
  syncs with `fdatasync` on Linux and is safe against power loss. Only `barrier` and
  `flush` are. `none` doesn't sync.
- The management UI browser tests timed out under CPU load and could pass with every
  UI test skipped. They now allow up to 90 s per tab, fail with the test name and
  stage on timeout, and clean up the browser page after a timed-out setup.

## [0.14.0] - 2026-11-08

### Added

- Management API and web UI: a subset of the RabbitMQ 4.4 management REST API plus a
  web UI built into the binary, with nothing extra to install or serve. It's off by
  default and listens on loopback only. Turn it on with `--management` or
  `management.enabled`. Access is deny-by-default, checked per user tag and per
  vhost, with server-side sessions, CSRF protection, host ACLs and rate limits. The
  broker refuses to start with unsafe `management.authentication` settings. See
  [docs/MANAGEMENT.md](docs/MANAGEMENT.md).
- A Metrics tab in the management UI with 45 summary tiles, a searchable list of
  metric families and a raw text view. It reads a new authenticated
  `GET /api/metrics` on the management listener, which serves the same data as the
  telemetry `/metrics` endpoint. With telemetry off, the route returns `501` and the
  tab says so. No new config keys.
- Telemetry metrics for broker failures and back-pressure: recovery faults, discards,
  duration and messages recovered, WAL and segment durability failures, refused
  publishes, consumer registration errors, publisher pauses, requeued and dropped
  deliveries, connections closed by cause, shutdown result and duration, resource
  alarm trips, and recovered panics. Every label has a fixed set of values. The full
  list is in [docs/METRICS.md](docs/METRICS.md).
- `--management`, `--management-address` and `--management-port` flags.

### Changed

- `amqp_wal_settle_drained_total` is renamed `amqp_wal_settle_drained`, since it's a
  gauge, not a counter. Update dashboards and alerts that use the old name.

### Fixed

- `amqp_message_delivery_duration_seconds` was never recorded. It now times each
  delivery batch write.
- `amqp_channels_total` stayed high when a connection closed with channels still
  open.
- `basic.ack` or `basic.nack` with `multiple=true` counted one settled delivery
  instead of all of them.
- `amqp_consumers_total` didn't drop when a channel closed without its connection.
- Deleting a queue left its per-queue metric series behind, so the series count grew
  without bound.
- Deleting an exclusive queue on disconnect didn't increment
  `amqp_queues_deleted_total`.
- Messages published through the management API weren't counted in
  `amqp_messages_published_total`.
- The bundled Grafana dashboard queried `amqp_messages_dropped_total`, which the
  broker never emits. The panel now uses `amqp_deliveries_dropped_total` and
  `amqp_publish_refused_total`.
- The `Management 5xx` tile never showed a value because it matched the wrong
  `status_class` label value.
- A data race between the AMQP handshake setting a connection's user and vhost and
  the management API reading them.
- The management binding count could drop below the real number of bindings when a
  binding delete failed.
- `POST /api/exchanges/{vhost}/{name}/publish` now applies all `properties`, so
  `delivery_mode: 2` makes the message persistent. Before, messages published this
  way were transient even on durable queues, and the properties were copied into the
  message headers.
- Management requests rejected with 503 under load are now counted in
  `amqp_management_requests_total` (`status_class="5"`, endpoint `pre_route`).
- A delivery dropped because its consumer was removed is now counted in
  `amqp_deliveries_dropped_total{reason="consumer_removed"}`.

## [0.13.0] - 2026-11-08

### Changed

- `storage.durability` (`none`, `barrier` or `flush`) replaces `storage.fsync` and
  `storage.crash_model`. `barrier` is the default. On macOS it syncs confirms with
  `F_BARRIERFSYNC`, which survives a process or OS crash and is much faster than a full
  drive-cache flush. `flush` keeps `F_FULLFSYNC` for power-loss safety. `none` skips the
  sync. On Linux `barrier` and `flush` both use `fdatasync`.
- A config that still sets `storage.fsync` or `storage.crash_model` fails at startup
  with a message naming the `storage.durability` value to use instead.
- Faster durable publishing: reclaimed WAL files are deleted outside the index locks
  and the next WAL file is opened ahead of time.

## [0.12.0] - 2026-11-07

### Changed

- Builds and releases use Go 1.27.3, including CI and the Dockerfile.
- The default listener binds `127.0.0.1:5672` instead of all interfaces. Set
  `network.address` (or `AMQP_NETWORK_ADDRESS`) to expose the broker, and read the
  startup security warnings before you do.
- `AMQP_*` environment variables always apply, with or without `--config`. Precedence
  is defaults, then the config file, then the environment, then flags you set
  explicitly.
- Config files are layered onto the defaults, so a minimal file (for example only
  `storage.path`) no longer fails validation. Snake_case keys are accepted.
- `network.port` is honoured. It replaces the port in `network.address`, and a
  conflicting pair is rejected with a clear error.
- `security.authmechanisms` is authoritative. A list without `PLAIN` no longer offers
  PLAIN anyway, and unknown names are reported at startup.
- Telemetry listens on loopback (`127.0.0.1`) by default, and pprof is opt-in.
- The sample config sets `engine.walcleanupcheckintervalms` to 1000 ms, the same as
  the code default. Slower WAL cleanup holds more memory.

### Added

- Connection access control: `security.allowedhosts` and `security.blockedhosts` (IP,
  CIDR or `localhost`), `security.allowedusers` and `security.blockedusers`, and a
  per-client limit on failed logins (`security.authfailurelimit`,
  `security.authfailurewindowms`).
- `--telemetry-address`, `--enable-pprof` and `--healthcheck` flags.
- `/health` is a readiness probe. It returns 503 until recovery finishes and the
  listener is bound, and again during shutdown. It reports resource alarms without
  taking the broker out of rotation.
- Version, commit and build date are stamped into every build and shown by
  `--version`.
- Prometheus metrics for auth failures, resource alarms, build info and queue ready
  depth.
- A Dockerfile and `.dockerignore`, an environment file example, a shipped config and
  a systemd smoke test script. The systemd unit was updated to match.

### Fixed

- `--telemetry-port` and `--tls-*` flags no longer override the config file with
  their defaults when you don't pass them.
- A login with an unknown username no longer fails measurably faster than one with a
  wrong password.
- The crash and stress scripts use real flags, free ports and readiness checks, and
  only stop the broker they started.
- `--version` reports the stamped version instead of a hard-coded one.
- On macOS, a full drive-cache flush no longer blocks other broker work while it runs.
- With `storage.fsync: false`, the broker no longer syncs the WAL directory.
  Transactions still sync.
- WAL bookkeeping grows only with unacknowledged messages and shrinks once they're
  acked, which lowers peak memory on the 1 KiB workloads.
- Flaky CI tests: some `basic.get` tests assumed a publish on one connection is
  visible on another right away, which AMQP doesn't promise, and one test could hang
  for 10 minutes on shutdown.

## [0.11.0] - 2026-10-25

### Added

- Message and queue TTL (`x-message-ttl`, per-message `expiration`, `x-expires`).
- Dead-letter exchanges with `x-death` headers, for rejected, nacked and expired
  messages.
- Queue length limits (`x-max-length`, `x-max-length-bytes`) with `x-overflow`.
- Memory and disk resource alarms that block publishers with `connection.blocked`.
- Publisher confirms, exchange-to-exchange bindings, `basic.get`, `basic.return`,
  `basic.recover`, `queue.purge` and `channel.flow`.
- Topic exchange `*` and `#` wildcards, and headers exchange `x-match: any`.
- Passive `queue.declare` and `exchange.declare`.
- `server.maxqueues` and `server.maxexchanges` limits.
- `cmd/perftest`, a load generator for benchmarks.

### Changed

- Faster durable publishing: the WAL commits in a pipeline, publisher confirms are
  batched into `multiple=true` acks, and a large body published to several queues is
  stored once.
- Publishers share a bounded, fair budget for message bytes in flight, and a slow
  broker pushes back over TCP instead of buffering without limit.
- A channel error closes only that channel, not the connection.
- SIGTERM triggers a graceful shutdown.

### Fixed

- Wire compatibility with RabbitMQ clients: the `exchange.unbind-ok` method ID, bit
  fields in seven client methods, argument-aware `queue.unbind`, frame-max accounting
  and content-header validation.
- Redeclaring a queue or exchange checks equivalence the way RabbitMQ does.
- The WAL repairs partial writes and failed syncs, and recovery keeps one copy of a
  message found in several segments.

## [0.10.0] - 2026-07-02

### Added

- TLS listener with optional mutual TLS (`--tls`, `--tls-cert`, `--tls-key`,
  `--tls-ca`).
- Authorization with RabbitMQ-style configure, write and read permissions per vhost,
  checked on every AMQP operation.
- WAL checkpointing into segments, and time-based WAL retention.

### Changed

- Lower memory and faster delivery: no global publish lock, cached WAL file handles
  and pooled buffers.
- `engine` settings reach the WAL and segment storage.

### Fixed

- Messages in flight to a cancelled consumer are requeued.
- CRC verification and several data races in storage.

## [0.9.1] - 2025-11-05

### Fixed

- The release workflow packaged the config file under the wrong name.

## [0.9.0] - 2025-11-05

### Added

- A new storage layer (in-memory cache, WAL and segments) configured in YAML, with
  cached metadata.
- Frame fragmentation for large messages, following AMQP 0.9.1 `frame-max`.
- More Prometheus metrics, plus a Prometheus and Grafana monitoring stack.
- A RabbitMQ-style performance benchmark suite.

### Changed

- Higher consumer delivery throughput and fewer allocations.

### Fixed

- Data races on connection state.

## [0.2.0] - 2025-10-30

### Added

- Release archives (`.tar.gz`) include the sample config and docs.

### Changed

- Reorganized the documentation.

## [0.1.7] - 2025-10-30

### Added

- Release archives (`.tar.gz`) with the sample config and docs.

## [0.1.6] - 2025-10-30

### Changed

- Dropped Windows builds. Release builds target Linux and macOS.

### Fixed

- Daemon mode uses `golang.org/x/sys/unix`, so release builds compile for every
  target.

## [0.1.5] - 2025-10-30

### Fixed

- Removed the Docker job from the release workflow, which failed validation.

## [0.1.4] - 2025-10-30

### Fixed

- The test workflow no longer compiles the examples directory, which broke CI.

## [0.1.3] - 2025-10-30

### Fixed

- The release workflow now runs for releases published in the GitHub UI and for pushed
  `v*` tags, so binaries get uploaded.

## [0.1.2] - 2025-10-30

### Fixed

- CI lints with the standard Go tools instead of golangci-lint, which didn't support
  Go 1.25.1, and skips examples and test data.

## [0.1.1] - 2025-10-30

### Fixed

- `go vet` errors from copying mutexes.

## [0.1.0] - 2025-10-30

### Added

- AMQP 0.9.1 server with the connection, channel, exchange, queue, basic and tx
  method classes.
- Direct, fanout, topic and headers exchanges.
- Durable exchanges and queues and persistent messages, stored in BadgerDB and
  recovered on startup. An in-memory backend is also available.
- `basic.qos`, `basic.get`, `basic.ack`, `basic.nack` and `basic.reject`.
- Transactions (`tx.select`, `tx.commit`, `tx.rollback`).
- SASL `PLAIN` and `ANONYMOUS` authentication with a file-based user store.
- Prometheus metrics.
- JSON config file, command-line flags, and a Unix daemon mode.
- A systemd unit and a multi-platform release workflow.

[Unreleased]: https://github.com/maxpert/strangeq/compare/v0.15.0...HEAD
[0.15.0]: https://github.com/maxpert/strangeq/releases/tag/v0.15.0
[0.14.3]: https://github.com/maxpert/strangeq/releases/tag/v0.14.3
[0.14.2]: https://github.com/maxpert/strangeq/releases/tag/v0.14.2
[0.14.1]: https://github.com/maxpert/strangeq/releases/tag/v0.14.1
[0.14.0]: https://github.com/maxpert/strangeq/releases/tag/v0.14.0
[0.13.0]: https://github.com/maxpert/strangeq/releases/tag/v0.13.0
[0.12.0]: https://github.com/maxpert/strangeq/releases/tag/v0.12.0
[0.11.0]: https://github.com/maxpert/strangeq/releases/tag/v0.11.0
[0.10.0]: https://github.com/maxpert/strangeq/releases/tag/v0.10.0
[0.9.1]: https://github.com/maxpert/strangeq/releases/tag/v0.9.1
[0.9.0]: https://github.com/maxpert/strangeq/releases/tag/v0.9.0
[0.2.0]: https://github.com/maxpert/strangeq/releases/tag/v0.2.0
[0.1.7]: https://github.com/maxpert/strangeq/releases/tag/v0.1.7
[0.1.6]: https://github.com/maxpert/strangeq/releases/tag/v0.1.6
[0.1.5]: https://github.com/maxpert/strangeq/releases/tag/v0.1.5
[0.1.4]: https://github.com/maxpert/strangeq/releases/tag/v0.1.4
[0.1.3]: https://github.com/maxpert/strangeq/releases/tag/v0.1.3
[0.1.2]: https://github.com/maxpert/strangeq/releases/tag/v0.1.2
[0.1.1]: https://github.com/maxpert/strangeq/releases/tag/v0.1.1
[0.1.0]: https://github.com/maxpert/strangeq/releases/tag/v0.1.0
