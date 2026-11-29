# Telemetry and Metrics

Enable the telemetry listener to scrape Prometheus metrics and check broker readiness.
It's separate from the [management HTTP API and UI](MANAGEMENT.md) and works on
standalone and Raft brokers. When both are on, the management listener can show the
same metrics in its Metrics tab.

## Serving telemetry

The telemetry listener is **off by default** and binds to **loopback** by default.
Profiling is off unless you also pass `--enable-pprof`.

```bash
amqp-server --enable-telemetry \
  --telemetry-address 127.0.0.1 \
  --telemetry-port 9419
```

| Flag | Config key | Default | Description |
|------|-----------|---------|-------------|
| `--enable-telemetry` | `telemetry.enabled` | `false` | Enable the telemetry listener |
| `--telemetry-address` | `telemetry.address` | `127.0.0.1` | Bind address |
| `--telemetry-port` | `telemetry.port` | `9419` | Bind port |
| `--enable-pprof` | `telemetry.pprofenabled` | `false` | Register `/debug/pprof/*` |

Environment equivalents are `AMQP_TELEMETRY_ENABLED`, `AMQP_TELEMETRY_ADDRESS`,
`AMQP_TELEMETRY_PORT`, and `AMQP_TELEMETRY_PPROFENABLED`.

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/metrics` | GET | Prometheus text format, unauthenticated. |
| `/health` | GET | Readiness probe. The telemetry listener starts after recovery, so connections are refused while the broker recovers. After that it returns `503 NOT READY: <reason>` until the AMQP listener is bound and, in cluster mode, the broker has enrolled in the cluster. It returns `503` again during shutdown, and `200 OK` when ready. During a resource alarm it still returns `200`, with `OK (resource alarm active: memory,disk)` naming the active alarms. |
| `/debug/pprof/*` | GET | Go profiling, only with `--enable-pprof`. Turning it on also enables full mutex and block profiling, which costs some CPU. Heap and goroutine dumps are unauthenticated, so keep the listener on loopback or behind a firewall. |

Check the listener after startup.

```sh
curl --fail http://127.0.0.1:9419/health
curl --fail http://127.0.0.1:9419/metrics
```

In cluster mode, readiness includes cluster enrollment. It doesn't prove every shard
has quorum. To check that a queue accepts writes, publish to it with publisher confirms.
See [cluster readiness](CLUSTERING.md#readiness-and-quorum).

Per-queue gauges refresh every 15 seconds. Above 2,000 queues the per-queue series stop
updating, and values already emitted can go stale. `amqp_queues_total` and the
resource-alarm gauges keep updating.

### Management `GET /api/metrics` and the Metrics tab

On the management listener, `GET /api/metrics` returns the same scrape wrapped as JSON
(`{"text": "..."}`) so the management UI can render it. The route needs
authentication and can return these statuses.

- `200` with the metrics text.
- `501` when telemetry is off.
- `503` if the scrape fails (with `Retry-After`).

The [Metrics tab](MANAGEMENT.md#metrics-tab) shows vital-stat tiles, a searchable
metric browser and the raw text. It works the same on standalone and Raft brokers, as
long as telemetry is on.

## Metric reference

Broker metrics use the `amqp_` prefix. The endpoint also serves the standard `go_*`,
`process_*` and `promhttp_metric_handler_*` families. Types are Prometheus `counter`, `gauge`,
`histogram` or `summary`. `gauge (func)` is a gauge computed at scrape time. Labels take
the fixed values listed, unless noted. Per-queue metrics carry `queue` (and sometimes
`vhost`) labels.

A metric being registered doesn't mean every storage engine updates it. The WAL and
segment metrics below come from the standalone storage engine. `cluster.local` and
clustered brokers instead export 27 `amqp_cluster_*` metrics covering the Raft node
journal, shard leadership, recent-entry cache, and queue-machine apply/delivery activity
(see [Cluster / Raft journal](#cluster--raft-journal-amqp_cluster_)), along with
`amqp_disk_usage_bytes` (refreshed every 5s in cluster mode) and the resource-alarm metrics
(the journal alarm shows up as `disk`, see [below](#resources-alarms-and-authentication)).

### Startup, build, and process

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_build_info` | gauge | `version`, `commit`, `go_version` | Build identity; the value is always `1`. |
| `amqp_server_uptime_seconds` | gauge | none | Server uptime in seconds. |
| `amqp_memory_used_bytes` | gauge | none | Memory the Go runtime has obtained from the OS (`runtime.MemStats.Sys`). This isn't RSS. |
| `amqp_memory_heap_bytes` | gauge | none | Heap memory in use. |
| `amqp_memory_gc_pause_seconds` | summary | none | GC pause duration (p50/p90/p99). |
| `amqp_goroutines_total` | gauge | none | Number of active goroutines. |
| `amqp_file_descriptors_open` | gauge | none | Open process file descriptors from `/proc/self/fd` on Linux. Always `0` on macOS and Windows. |
| `amqp_disk_free_bytes` | gauge | none | Free disk space in the data directory. |
| `amqp_disk_usage_bytes` | gauge | none | Total disk used by server data (refreshed every 5s in cluster mode, every 60s in standalone mode). |
| `amqp_unsafe_recovery_discarded_artifacts` | gauge | none | Artifacts discarded at boot because `--unsafe-recovery` was set; `0` on a clean boot. **Non-zero means the broker is serving from data it could not fully recover.** |

### Connections

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_connections_total` | gauge | none | Current number of active connections. |
| `amqp_connections_created_total` | counter | none | Connections created since start. |
| `amqp_connections_closed_total` | counter | none | Connections closed since start. |
| `amqp_connection_errors_total` | counter | `error_type` | Connection errors by type. Observed values: `read`, `reader_overflow`, `handshake_backlog`, `oversized_ack`; protocol errors use the stringified AMQP reply code. |
| `amqp_connections_closed_by_cause_total` | counter | `cause` | Connections closed, by cause. `cause` is one of `client_eof`, `protocol_error`, `heartbeat_timeout`, `forced_shutdown`, `reader_overflow`, `oversized_ack`, `body_stall`, `handshake_backlog`, `write_error`, `lease_close`. |

### Channels

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_channels_total` | gauge | none | Current number of active channels. |
| `amqp_channels_created_total` | counter | none | Channels created since start. |
| `amqp_channels_closed_total` | counter | none | Channels closed since start. |
| `amqp_channel_errors_total` | counter | `error_type` | Channel errors by type; the label is the stringified AMQP reply code. |

### Consumers

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_consumers_total` | gauge | none | Current number of active consumers. |
| `amqp_consumer_register_errors_total` | counter | none | `basic.consume` registrations refused by the broker. |

### Exchanges

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_exchanges_total` | gauge | none | Current number of exchanges. |
| `amqp_exchanges_declared_total` | counter | none | Exchanges declared since start. |
| `amqp_exchanges_deleted_total` | counter | none | Exchanges deleted since start. |

### Queues

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_queues_total` | gauge | none | Current number of queues. |
| `amqp_queues_declared_total` | counter | none | Queues declared since start. |
| `amqp_queues_deleted_total` | counter | none | Queues deleted since start. |
| `amqp_queue_messages_ready` | gauge | `queue`, `vhost` | Messages ready to be delivered in the queue. |
| `amqp_queue_messages_unacknowledged` | gauge | `queue`, `vhost` | Messages delivered but not yet acknowledged. Emitted only when the broker's unacked depth is known. |
| `amqp_queue_messages_total` | gauge | `queue`, `vhost` | Ready + unacknowledged. Emitted only when both are known. |
| `amqp_queue_consumers` | gauge | `queue`, `vhost` | Number of consumers on the queue. |
| `amqp_queue_depth_high_water` | gauge | `queue`, `vhost` | Highest depth the queue has reached since it was created, counting ready and unacknowledged messages. |

### Messages through and depth

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_messages_published_total` | counter | none | Messages published since start. |
| `amqp_messages_published_bytes_total` | counter | none | Bytes published since start. |
| `amqp_messages_delivered_total` | counter | none | Messages delivered to consumers since start. |
| `amqp_messages_delivered_bytes_total` | counter | none | Bytes delivered since start. |
| `amqp_messages_acknowledged_total` | counter | none | Messages acknowledged since start. |
| `amqp_messages_redelivered_total` | counter | none | Messages redelivered since start. |
| `amqp_messages_rejected_total` | counter | none | Messages rejected since start. |
| `amqp_messages_unroutable_total` | counter | none | `mandatory` publishes returned because no queue matched. Unroutable publishes without `mandatory` aren't counted. |
| `amqp_messages_inflight` | gauge (func) | none | Messages delivered but not yet settled across every queue. |
| `amqp_messages_dropped_total` | counter | `queue`, `reason` | Deprecated; no production writer. Use `amqp_publish_refused_total` and `amqp_deliveries_dropped_total`. |
| `amqp_message_publish_duration_seconds` | histogram | none | Time taken to publish a message. |
| `amqp_message_delivery_duration_seconds` | histogram | none | Time taken to deliver a message to a consumer. |

### Transactions

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_transactions_started_total` | counter | none | Transactions started since start. |
| `amqp_transactions_committed_total` | counter | none | Transactions committed since start. |
| `amqp_transactions_rolledback_total` | counter | none | Transactions rolled back since start. |

### Publish refusal, back-pressure, and parking

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_publish_refused_total` | counter | `reason` | Publishes refused by the broker after routing. `reason` is one of `x_max_length`, `queue_closed`, `unresolved` (a publish without confirms whose outcome was unavailable or unknown). Unroutable messages are counted in `amqp_messages_unroutable_total`. |
| `amqp_publish_lease_used_bytes` | gauge (func) | none | Bytes of publish bodies in flight, counted against `network.publishinflightbudgetbytes` (default 256 MiB). |
| `amqp_publish_lease_budget_bytes` | gauge (func) | none | The publish in-flight budget in bytes. |
| `amqp_publish_lease_waiters` | gauge (func) | none | Connections waiting for room in the publish budget. |
| `amqp_publish_lease_waits_total` | counter | none | Times a publish waited for room in the publish budget. |
| `amqp_publish_lease_oversized_total` | counter | none | Publishes larger than the whole budget, let through when nothing else was in flight. |
| `amqp_publish_lease_overbudget_closes_total` | counter | none | Connections closed with `506` because a publish couldn't get room in the budget. |
| `amqp_publish_lease_body_stall_closes_total` | counter | none | Connections closed because a publish body stopped arriving for longer than the write timeout. |
| `amqp_publish_lease_leaked_total` | counter | none | Budget the broker had to reclaim because a publish never released it. **Should stay 0.** |
| `amqp_publish_lease_wait_seconds` | histogram | none | Time spent waiting for room in the publish budget. |
| `amqp_publisher_parked_total` | counter | none | Times a publishing connection stopped reading because its queue was too deep (one per pause). |
| `amqp_publisher_park_seconds_total` | counter | none | Total seconds publishing connections spent paused on queue depth. |
| `amqp_publisher_park_duration_seconds` | histogram | none | Length of one queue-depth pause. |
| `amqp_publisher_parked_current` | gauge (func) | none | Queue-depth pauses in progress now. |
| `amqp_depth_gate_armed_total` | counter | none | Times a producer-only connection was held back because a queue it publishes to was too deep. |
| `amqp_depth_gated_current` | gauge (func) | none | Connections held back by queue depth right now. |
| `amqp_reader_paused_total` | counter | none | Times a connection stopped reading because it already had 32 MiB of frames waiting to be processed. |
| `amqp_reader_paused_current` | gauge (func) | none | Connections paused that way right now. |

### Delivery

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_deliveries_requeued_total` | counter | `reason` | Deliveries requeued after a delivery-path failure. `reason` = `write_error`. |
| `amqp_deliveries_dropped_total` | counter | `reason` | Deliveries dropped without requeue. This is a **message-loss signal**. `reason` = `consumer_removed`. |
| `amqp_delivery_send_errors_total` | counter | none | `basic.deliver` batch write failures to a consumer. |
| `amqp_hot_cache_delivery_hits_total` | counter | `queue` | Deliveries served from the in-memory cache. |
| `amqp_hot_cache_delivery_cold_reads_total` | counter | `queue` | Deliveries read from disk because the message was no longer in memory. |
| `amqp_hot_cache_delivery_preads_total` | counter | `queue` | Disk reads issued to load those deliveries from the WAL. |

### WAL and storage

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_wal_size_bytes` | gauge | none | Total size of WAL files. |
| `amqp_wal_write_total` | counter | none | Messages written to the WAL. |
| `amqp_wal_fsync_total` | counter | none | fsync operations on the WAL. |
| `amqp_wal_fsync_duration_seconds` | histogram | none | Time taken for WAL fsync operations. |
| `amqp_wal_write_errors_total` | counter | none | WAL write failures (page-cache write). |
| `amqp_wal_fsync_errors_total` | counter | none | Failed WAL durability barriers (fdatasync / `F_BARRIERFSYNC` / `F_FULLFSYNC`); distinct from a failed write. |
| `amqp_wal_roll_errors_total` | counter | none | Failed WAL roll (open the next file); the current file stays active. |
| `amqp_wal_compaction_errors_total` | counter | none | Failed WAL compactions; the file keeps its bytes and index unchanged. |
| `amqp_wal_reclaim_fsync_errors_total` | counter | none | Failed directory fsync after WAL reclamation. |
| `amqp_wal_files` | gauge | none | Number of `.wal` files in the shared WAL directory (unreclaimed-file leak signal). |
| `amqp_wal_full_flush_total` | counter | `site` | Full drive-cache flushes (`F_FULLFSYNC`) by code site. macOS only. Should stay `0` under `barrier`. A `site` ending in `:fence_fallback` means the filesystem doesn't support `F_BARRIERFSYNC`, so the broker used a full flush instead. |
| `amqp_wal_inventory_records` | gauge (func) | none | Records tracked for the WAL file currently being written. |
| `amqp_wal_index_copies` | gauge (func) | none | Message copies currently tracked by the WAL index. |
| `amqp_wal_settle_drained` | gauge (func) | none | Settled records removed from tracking for the WAL file currently being written. It's a gauge, so **don't `rate()` it**. |
| `amqp_storage_close_errors_total` | counter | none | Failures closing the storage tier during shutdown. |

### Segments

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_segment_count` | gauge | `queue` | Number of segment files per queue. |
| `amqp_segment_size_bytes` | gauge | `queue` | Total size of segment files per queue. |
| `amqp_segment_compaction_total` | counter | none | Segment compactions performed. |
| `amqp_segment_compaction_failures_total` | counter | none | Segments withdrawn from compaction because they cannot be rewritten (no data is lost). |
| `amqp_segment_read_errors_total` | counter | none | Segment read failures. |
| `amqp_segment_roll_errors_total` | counter | none | Failed segment file create/open (roll). |
| `amqp_segment_fsync_errors_total` | counter | none | Failed segment fsync barriers (seal / temp-file) during a rewrite. |

### Recovery

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_recovery_faults_total` | counter | `stage`, `outcome` | Classified recovery faults. `stage` is one of `storage-validation`, `metadata`, `exchange-recovery`, `queue-recovery`, `message-recovery`, `wal-scan`, `pending-acks`, `ordinal-allocator`; `outcome` is one of `benign`, `degraded`, `fatal`. A non-zero `degraded` or `fatal` value records an incomplete recovery; a fatal fault can prevent startup. |
| `amqp_recovery_discarded_records_total` | counter | `stage` | Recovered records deliberately discarded or quarantined at boot, by stage (same enum). |
| `amqp_recovery_duration_seconds` | histogram | none | Wall-clock duration of the boot recovery pass. |
| `amqp_recovery_messages_recovered` | gauge | none | Persistent messages recovered into the running broker at boot. |

### Resources, alarms, and authentication

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_resource_alarm_active` | gauge | `resource` | `1` while the named alarm is raised. `resource` is `memory` or `disk`. |
| `amqp_resource_alarm_trips_total` | counter | `resource` | Alarms raised (counted when the broker goes from no alarm to an alarm). `resource` is `memory` or `disk`. |
| `amqp_auth_failures_total` | counter | `reason` | Refused authentication attempts. `reason` is one of `host_blocked`, `host_not_allowed`, `user_blocked`, `user_not_allowed`, `rate_limited`, `bad_credentials`, `unsupported_mechanism`. |

Memory and disk alarms (`resourcealarms.*`) are off by default on a standalone broker
and on by default on Raft brokers (`cluster.local` or clustered) unless you set
`resourcealarms.enabled` yourself. Raft brokers also have a journal alarm that is always
on. It raises as the node's journal nears `cluster.journal_quota_bytes` and shows up in
both alarm metrics as `resource="disk"`. Unlike a real disk alarm, the journal alarm
sends `connection.blocked` to clients that support it but doesn't pause publishers.

### Shutdown

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_shutdown_total` | counter | `result` | Broker shutdowns. `result` is one of `clean`, `forced`, `incomplete`. |
| `amqp_shutdown_duration_seconds` | histogram | none | How long broker shutdown took. |
| `amqp_shutdown_connections_forced_total` | counter | none | Connections told to close by broker shutdown. |

### Panics

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_panics_total` | counter | `component` | Recovered panics, by component. `component` is one of `reader`, `processor`, `delivery`, `forwarder`, `heartbeat`, `cleanup`, `other`. |

### Management control plane (`amqp_management_*`)

These metrics exist **only** when the management listener is enabled (and telemetry is on).

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_management_requests_total` | counter | `endpoint`, `method`, `status_class` | Requests by route template, HTTP method and status class. `endpoint` is the route template (e.g. `/api/queues/{vhost}/{name}`) or `pre_route` for a request refused before routing; `status_class` is one of `2`, `3`, `4`, `5`. |
| `amqp_management_request_duration_seconds` | histogram | `endpoint` | Request latency by route template. |
| `amqp_management_in_flight` | gauge | none | Requests currently being served. |
| `amqp_management_sessions` | gauge | none | Session-store usage. |
| `amqp_management_auth_failures_total` | counter | `reason` | Refused management authentication attempts. `reason` is `bad_credentials` for a failed login or `locked_out` for a login refused because the client is over its failed-login limit. |
| `amqp_management_rate_limited_total` | counter | none | Requests refused by the in-flight cap (`503`) or by the failed-login lockout (`429`, for both session login and HTTP Basic). The per-principal publish, get, purge, declare and import limits aren't counted here. |
| `amqp_management_snapshot_partial_total` | counter | `endpoint` | Degraded snapshots by route template. |
| `amqp_management_snapshot_duration_seconds` | histogram | `endpoint` | Snapshot cost by route template. |
| `amqp_management_snapshot_lock_wait_seconds` | histogram | none | Time a snapshot waited for the broker's connection list lock. |
| `amqp_management_forbidden_lock_acquired_total` | counter | `lock` | Always `0` (see below). |
| `amqp_management_publish_backpressure_total` | counter | none | HTTP publishes refused with `503` because the target queue was too deep. |
| `amqp_management_jobs` | gauge | `state` | Async job pool by state. `state` is one of `queued`, `running`, `done`, `failed`. |
| `amqp_management_audit_dropped_total` | counter | none | Audit-hook failures; the production logger hook does not report write failures. |
| `amqp_management_capability_denied_total` | counter | `capability` | Requests denied by the capability gate, by capability. |
| `amqp_management_unauthenticated` | gauge | none | `1` when the management surface runs with authentication disabled. |
| `amqp_management_insecure_bind` | gauge | none | `1` when the management listener is non-loopback without TLS. |
| `amqp_management_ui_requests_total` | counter | `status_class` | UI asset/route requests by status class. |
| `amqp_management_panics_total` | counter | `endpoint` | Management handler panics recovered by the dispatch guard, by route template; **must stay 0**. |

### Cluster / Raft journal (`amqp_cluster_*`)

These 27 metrics are exported when running with `cluster.local` or clustered peers (and telemetry is on). They are read from the cluster node at scrape time.

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `amqp_cluster_journal_frames_total` | counter | none | Frames the node journal writer wrote. |
| `amqp_cluster_journal_syncs_total` | counter | none | Physical syncs of the node journal. |
| `amqp_cluster_journal_records_total` | counter | none | Records the node journal writer wrote. |
| `amqp_cluster_journal_entries_total` | counter | none | Raft entries the node journal writer wrote. |
| `amqp_cluster_journal_bytes_total` | counter | none | Bytes the node journal writer wrote. |
| `amqp_cluster_journal_busy_refusals_total` | counter | none | Proposals refused as busy before entering the log. |
| `amqp_cluster_journal_busy_seconds_total` | counter | none | Time the journal writer spent working (seconds). |
| `amqp_cluster_journal_idle_seconds_total` | counter | none | Time the journal writer waited with nothing queued (seconds). |
| `amqp_cluster_journal_sync_seconds_total` | counter | none | Time the journal writer spent inside syncs (seconds). |
| `amqp_cluster_journal_dir_syncs_total` | counter | none | Directory syncs by this process. |
| `amqp_cluster_journal_dir_sync_seconds_total` | counter | none | Time this process spent in directory syncs (seconds). |
| `amqp_cluster_journal_retention_bytes` | gauge | `holder` | Journal bytes by what holds them (`sealed`, `leased`, `pinned_only`, `owner`, `root`, `uncovered`, `active`, `deferred_retiring`). |
| `amqp_cluster_journal_extents` | gauge | none | Journal extents on disk. |
| `amqp_cluster_journal_punch_syncs_total` | counter | none | Syncs the journal punch worker issued. |
| `amqp_cluster_journal_punch_failures_total` | counter | none | Journal punch passes that failed. |
| `amqp_cluster_journal_recent_entry_hits_total` | counter | none | Raft entry reads served from the recent-entry cache. |
| `amqp_cluster_journal_recent_entry_misses_total` | counter | none | Raft entry reads that went to disk. |
| `amqp_cluster_journal_recent_entry_miss_bytes_total` | counter | none | Bytes the missed entry reads took from disk. |
| `amqp_cluster_raft_groups_led` | gauge | none | Data shards this node currently leads. |
| `amqp_cluster_applied_entries_total` | counter | `kind` | Entries the queue machines applied, by command kind (`exchange` for exchange entries, or numeric command kind for non-zero kinds with applied entries). |
| `amqp_cluster_applied_bytes_total` | counter | `kind` | Bytes of the entries the queue machines applied, by command kind (same `kind` values). |
| `amqp_cluster_delivery_total` | counter | `source` | Bodies appended to delivery frames, by read source (`inline`, `hot`, `cold`). |
| `amqp_cluster_delivery_bytes_total` | counter | `source` | Body bytes appended to delivery frames, by read source (`inline`, `hot`, `cold`). |
| `amqp_cluster_dead_letter_read_bytes_total` | counter | none | Body bytes read for dead-letter pages. |
| `amqp_cluster_borrowed_read_bytes_total` | counter | none | Body bytes read for lent-body replies. |
| `amqp_cluster_dict_batches_total` | counter | none | Publish batches applied with a header dictionary. |
| `amqp_cluster_dict_headed_records_total` | counter | none | Records stored without their own envelope header, by dictionary. |

## Alerting: "is something wrong?"

The queries below are starting points. Tune thresholds and windows to your traffic.
The WAL and segment alerts only cover the standalone storage engine.

**Degraded boot / data loss.**

```promql
# The broker discarded artifacts during unsafe recovery.
amqp_unsafe_recovery_discarded_artifacts > 0

# Classified recovery faults that are not benign.
sum by (stage, outcome) (amqp_recovery_faults_total{outcome!="benign"}) > 0

# Records discarded or quarantined at boot.
increase(amqp_recovery_discarded_records_total[1h]) > 0
```

**Durability failures (WAL and segments).**

```promql
increase(amqp_wal_write_errors_total[5m]) > 0
increase(amqp_wal_fsync_errors_total[5m]) > 0
increase(amqp_wal_roll_errors_total[5m]) > 0
increase(amqp_wal_compaction_errors_total[5m]) > 0
increase(amqp_wal_reclaim_fsync_errors_total[5m]) > 0
increase(amqp_segment_fsync_errors_total[5m]) > 0
increase(amqp_segment_roll_errors_total[5m]) > 0
increase(amqp_segment_read_errors_total[5m]) > 0
increase(amqp_segment_compaction_failures_total[5m]) > 0

# A growing number of unreclaimed WAL files.
amqp_wal_files > 100
```

**Message loss / refusal / no-route.**

```promql
increase(amqp_deliveries_dropped_total[5m]) > 0      # silent message loss
increase(amqp_publish_refused_total[5m]) > 0         # x_max_length / queue_closed / unresolved
increase(amqp_messages_unroutable_total[5m]) > 0     # mandatory publish, no matching route
increase(amqp_delivery_send_errors_total[5m]) > 0
increase(amqp_deliveries_requeued_total[5m]) > 0
```

**Back-pressure and pacing.**

```promql
amqp_publisher_parked_current > 0
amqp_depth_gated_current > 0
amqp_reader_paused_current > 0
rate(amqp_publisher_park_seconds_total[5m]) > 0
```

**Resource alarms.**

```promql
max by (resource) (amqp_resource_alarm_active) == 1
increase(amqp_resource_alarm_trips_total[5m]) > 0
```

**Shutdown and storage teardown.**

```promql
increase(amqp_shutdown_total{result="incomplete"}[1h]) > 0
increase(amqp_storage_close_errors_total[1h]) > 0
increase(amqp_shutdown_connections_forced_total[1h]) > 0
```

**Panics and connection faults.**

```promql
increase(amqp_panics_total[5m]) > 0
increase(amqp_connection_errors_total[5m]) > 0
increase(amqp_channel_errors_total[5m]) > 0
increase(amqp_auth_failures_total{reason="bad_credentials"}[5m]) > 10
```

**Management control plane.**

```promql
# Management 5xx responses (status_class is the literal "5").
sum(rate(amqp_management_requests_total{status_class="5"}[5m])) > 0
sum(rate(amqp_management_requests_total{status_class="4"}[5m])) > 0

# In-flight cap 503s and failed-login lockout 429s (not per-principal limits).
increase(amqp_management_rate_limited_total[5m]) > 0
increase(amqp_management_auth_failures_total{reason="locked_out"}[5m]) > 0
increase(amqp_management_panics_total[5m]) > 0
increase(amqp_management_audit_dropped_total[5m]) > 0
increase(amqp_management_capability_denied_total[5m]) > 0

amqp_management_insecure_bind == 1     # non-loopback without TLS
amqp_management_unauthenticated == 1   # auth disabled
```

## What isn't emitted, and why

Some missing or constant values mean something specific.

- `amqp_cluster_*` metrics are emitted only when running with `cluster.local` or
  clustered peers; WAL and segment metrics are emitted only by the standalone storage
  engine.
- `amqp_management_forbidden_lock_acquired_total` is registered but always
  zero. Management requests never take the broker's message-path locks.
- `amqp_messages_dropped_total` remains registered for compatibility, without
  a production writer. Use the refusal and delivery-drop counters instead.
- `amqp_queue_messages_unacknowledged` and `amqp_queue_messages_total` are
  emitted only when the broker knows the required depths. Missing series do
  not mean zero.
- Above 2,000 queues, per-queue series stop updating and can keep stale values.
  `amqp_queues_total` and the resource-alarm gauges still update.
