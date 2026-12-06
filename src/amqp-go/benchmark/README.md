# perftest

For MQTT 5 throughput over TCP and WebSockets, see the [MQTT benchmark suite](MQTT.md).

## Go benchmarks for broker hot paths

Run these from `src/amqp-go` with other broker load stopped. Use the same Go
version and filesystem for both revisions. Capture several runs and use
`benchstat` to compare throughput, time, and allocations.

```bash
go test ./mqtt -run '^$' \
  -bench '^Benchmark(PublishEncode1KiB|PublishRead1KiB|TopicMatch|WSFrameRoundTrip)$' \
  -benchtime=200ms -benchmem -count=5
```

The MQTT benchmarks cover 1 KiB QoS 1 PUBLISH encode and read, subscription
matching, and WebSocket framing. These cases keep the journal and network outside
the timed section.

```bash
go test ./server -run '^$' \
  -bench '^Benchmark(AMQPDeliveryAck1KiB|AMQPPublisherConfirmFold|ProcessCompleteMessage)$' \
  -benchtime=200ms -benchmem -count=5
```

The AMQP benchmarks measure small-message delivery encoding and delivery-tag
settlement, publisher-confirm bookkeeping, and the handler for a complete
publish. The confirm benchmark isolates the per-channel acknowledgment state.

```bash
go test ./server -run '^$' -bench '^BenchmarkClusterQueueBatchLifecycle$' \
  -benchtime=120x -benchmem -count=5
```

The shared queue benchmark publishes, claims, and acknowledges 1 KiB messages
in batches of 1, 4, and 16. The memory case runs the real queue state machine
directly. The barrier case runs the same broker API against one local Raft
shard and its journal. The assignment-barrier case uses the same durability
and reads deliveries that publish and settlement assigned in their own Raft
writes. Each iteration completes a batch. Use `msg/s` and
`syncs/msg` to compare batch sizes, and `sync-ns/msg` to measure time inside
the journal's physical sync calls. The benchmark excludes network transport.

```bash
go test ./server -run '^$' -bench '^BenchmarkClusterQueueBatchLifecycle$/^barrier$/^4msg$' \
  -benchtime=500x -cpuprofile=/tmp/strangeq-queue.cpu \
  -trace=/tmp/strangeq-queue.trace -o /tmp/strangeq-server.test
go tool pprof -top /tmp/strangeq-server.test /tmp/strangeq-queue.cpu
go tool trace -pprof=syscall /tmp/strangeq-queue.trace > /tmp/strangeq-queue.syscall
go tool pprof -top /tmp/strangeq-queue.syscall
```

## AMQP load generator

`cmd/perftest` is a load generator for any AMQP 0.9.1 broker. It uses
[amqp091-go](https://github.com/rabbitmq/amqp091-go). Producers and consumers run on
separate connections, and consumers use manual acks with a QoS prefetch unless you pass
`-autoack`. It's the client behind the earlier
[StrangeQ vs RabbitMQ numbers](../../../docs/benchmarks/history.md), which also lists the exact
flags for each workload. The current [Benchmarks](../../../docs/BENCHMARKS.md) use
RabbitMQ's PerfTest and omq through `native.py`.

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
| `-warmup` | 0 | Warm-up before the measured window: producers run `-warmup` plus `-duration`; window counts, rates and latency cover only the `-duration` after it |
| `-drain-timeout` | 30s | How long to drain the backlog after the publish window before counting the rest as lost |
| `-size` | 1024 | Message body size in bytes. The body starts with its publish time in Unix nanoseconds, so sizes below 8 are sent as 8 bytes |
| `-body` | `default` | `default` (zero-filled) or `random` (unique high-entropy body per message) |
| `-durable` | true | Durable queues and persistent messages. `-durable=false` declares non-durable, non-exclusive queues, which RabbitMQ 4.3+ and StrangeQ refuse unless `deprecated_features.permit.transient_nonexcl_queues` is set |
| `-persistent` | follows `-durable` | Persistent messages, set on its own. `-durable -persistent=false` sends transient messages to a durable queue |
| `-confirm` | false | Publisher confirms. The run fails if any publish is never confirmed |
| `-confirm-grace` | 15s | How long to wait for outstanding confirms after the run |
| `-outstanding` | 1000 | Max unconfirmed publishes per producer (0 = unbounded) |
| `-prefetch` | 100 | Consumer QoS prefetch count |
| `-autoack` | false | Consume with auto-ack |
| `-multiack` | 1 | Ack with `multiple=true` every N deliveries (N <= prefetch) |
| `-rate` | 0 | Per-producer publish rate in msgs/s (0 = unlimited) |
| `-max-lag` | 0 | Pause publishers while confirmed minus consumed exceeds N messages (0 = off); needs `-confirm` |
| `-prefill` | 0 | Consume-only run: publish exactly N confirmed messages first, then consume them with no producers |
| `-prefill-pause` | 0 | With `-prefill`: hold the full backlog this long before the consumers start (excluded from every phase timing) |
| `-queue` | `perf-test` | Queue name |
| `-queues` | 1 | Number of queues (`<queue>-1` to `<queue>-N`). Producers and consumers are spread round-robin |
| `-exchange` | (empty) | Exchange name (empty = default exchange) |
| `-fanout` | false | Bind all queues to one fanout exchange (`-exchange`, default `<queue>-fanout`) and publish to it |
| `-dlx` | false | Dead-lettering run: each source queue dead-letters to `<queue>-dlq-i`, source consumers reject without requeue, DLQ consumers ack, and the run reconciles confirmed messages against DLQ deliveries. Needs `-durable` and `-confirm` |
| `-dlq-consumers` | 0 | DLQ consumers with `-dlx` (0 = same as `-consumers`) |
| `-queue-type` | (empty) | `x-queue-type` on every queue (`classic`, `quorum` or `stream`). With `-dlx`, `quorum` also sets `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish`. A stream needs `-durable`, manual acks and `-prefetch` > 0, takes no `-dlx`, and every consumer reads its whole stream, so `-consumers` must be a multiple of `-queues` |
| `-stream-offset` | (empty) | `x-stream-offset` for stream consumers: `first`, `last`, `next`, an absolute offset, or an interval such as `1h` (empty sends none, which RabbitMQ reads as `next`). `-prefill` on a stream needs `first` |
| `-rss-pid` | 0 | Broker process id whose RSS is sampled every second; the summary adds `Broker RSS : peak … last …`, and a failed sample fails the run |
| `-delete-queues` | false | At exit, delete every queue the run declared (DLQs included) over a fresh connection; a failed delete fails the run |
| `-stall-timeout` | 0 | Exit 3 with `stalled: true` when published+confirmed+consumed make no progress for this long (0 = off) |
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
Consumer latency  p50=…  p75=…  p95=…  p99=…  p99.9=…  max=…
Confirm latency   p50=…  p75=…  p95=…  p99=…  p99.9=…  max=…
```

Consumer latency is publish to consume, from the nanosecond publish time the
producer writes into the first 8 bytes of every body, as RabbitMQ PerfTest does;
the AMQP `timestamp` property only carries whole seconds. It works against any
broker. With `-role` split across hosts it also includes their clock offset.

`-body random` fills 256 random bodies once per producer and cycles through
them. Each message writes its count, XOR a random salt of its slot, into bytes
16 to 23, after the two send times. So every body in a run is distinct (bodies of
24 bytes or more) and its bytes stay uniform, and a message costs a stamp of a few
nanoseconds. Refilling a 64 KiB body from ChaCha8 per message cost 32 µs, about
half the time of a publisher at 14k msg/s. A body repeats
its slot's random bytes every 256 messages, 16 MiB apart at 64 KiB and 256 KiB
apart at 1 KiB. Neither broker compresses bodies, so this repetition does not
help either one. The same client and bodies drive both brokers.

`Consumed` is the receive rate inside the publish window. `Delivered` counts every
delivery, including the drain after the window. `Lost` is published minus delivered at
the drain deadline. A backlog still queued at that deadline shows up as lost, so give
saturating runs a long `-drain-timeout` (the published numbers use 180 s). Any loss
fails the run with exit code 1. `Published
avg/s` can include messages the broker buffered rather than delivered, so read the
per-second `recv` series for steady throughput. With `-dlx` the summary adds rejected,
DLQ and reconcile lines.

The last stdout line is always `BENCH_JSON {...}` (schema 2, also on failure and on a stall):
window and total counts, per-second series, lag, scheduled-send and actual-send latency
histograms, drain, client CPU and the failed gates. `benchmark/matrix.py` parses only that
line and the `[Ns]` progress lines; `mqtt-window-bench` prints the same schema. With `-rate`,
latency is measured from each message's scheduled send time, so a stalled sender is not hidden
(coordinated omission).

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
RabbitMQ without touching its services. See [the benchmark history](../../../docs/benchmarks/history.md#rabbitmq).

perftest declares its queues, and with `-fanout` the fanout exchange and bindings. For
any other nonempty `-exchange`, declare the exchange and bind each queue to it with the
queue name as routing key first. Use fresh queues for each run, since a leftover backlog
skews the numbers.

The [cluster comparison runner](CLUSTER_COMPARISON.md) is a separate harness that drives
RabbitMQ's Java PerfTest against both brokers.

## Benchmark matrix

`benchmark/matrix.py` runs StrangeQ and RabbitMQ 4.4 head to head with the same Go
clients (`cmd/perftest`, `cmd/mqtt-window-bench`) on the host. It needs Docker
(linux/arm64), Go and `htpasswd`. It builds the broker and the clients from this tree.

```sh
python3 benchmark/matrix.py list                                  # the cells
python3 benchmark/matrix.py screen  --out DIR                     # every cell, one block: ranks, 15 to 20 min
python3 benchmark/matrix.py screen  --out DIR --cells 'single-amqp-1p1c-1k$'   # one cell after a fix
python3 benchmark/matrix.py confirm --out DIR --cells REGEX       # looks at 2/4/8 blocks until decided
python3 benchmark/matrix.py certify --out DIR --target 1.10 --budget 45m       # every cell + A/A control
python3 benchmark/matrix.py calibrate --out DIR --exp E1,E3       # bench-method section 8 experiments
python3 benchmark/matrix.py summarize --out DIR
```

Scoreboard: single node compares StrangeQ `storage.durability: process` with RabbitMQ
classic queues; the 3-node cluster compares StrangeQ `barrier` with RabbitMQ quorum queues
(MQTT: `mqtt.durable_queue_type = quorum`). Both brokers run from `rabbitmq:4.4.0`
(StrangeQ as a static binary entrypoint) with `--cpuset-cpus 0-3 --memory 2g` (cluster
nodes 0-3, 4-7, 8-11 sharing one network namespace) and the same memory alarm: 0.6 of the
container limit (StrangeQ `resourcealarms.memoryhighwatermark: 0.6`, RabbitMQ
`vm_memory_high_watermark.absolute = 1228MiB`).

The client is a Linux binary in a container of the same image, inside the broker's network
namespace (loopback, no port forward), on its own cpuset: `--client container`, the default.
Single node: broker 0-3, client 4-7. Cluster: the 12-core VM holds three nodes and the client, so
each node gets 3 cores (0-2, 3-5, 6-8) and the client 9-11, the same for both brokers (measured:
no node of either broker uses more than 1.1 cores on the cluster cells, the client under 0.3).
`--client host` runs the macOS client through the VM's port forward with 4-core nodes, as before;
`--client-cpuset` and `--cluster-cpusets` override the placement.

A probe sidecar (`--no-probe` to drop it) samples the VM twice a second: `/proc/diskstats`
(write MB/s, flushes/s and flush latency, queue depth), Dirty/Writeback, per-vCPU time and every
container's cgroup CPU and I/O. Each segment row carries that window (`vm`), the idle gap before it
(`gap_vm`), the data directory sizes and ready count at its start, and the macOS host's CPU with its
busiest processes (`host_cpu`). Two notes come from it: `sync-latency?` (the VM disk's flush latency
up 25% on the side's median with msg/s down 10%) and `host-noise` (foreign host processes using half
a core or more, named). Neither changes a verdict. The cluster 64 KiB cells run at the disk's flush
rate on both brokers (msg/s follows flushes/s, correlation 0.9), so read their flush columns before
their ratio. The cool-down after a segment is 1.5 s per GiB the probe saw written to the VM disk.
`--per-side N`, `--only sq|rmq` and `screen --block K` run longer or one-sided cluster halves and
further blocks into one `--out`.

Cells come in four kinds. *Sustained*: uncapped publishers with a client-side lag bound
(`-max-lag`, 20,000 messages at 1 KiB, 2,000 at 64 KiB; cluster AMQP 5,000 and cluster MQTT 2,000,
about half a second of throughput), scored on end-to-end rate and
RSS. *Latency*: a fixed offered rate, p50 and p99 measured from the scheduled send time,
and the broker must deliver 99% of the offered rate or it forfeits the cell. *Backlog*:
publish N confirmed messages, pause, then consume them; scored on publish and consume rate
from count thresholds and RSS at full backlog. *Accumulate*: publish-only at a fixed rate
with no consumer, scored on RSS at the end. HTTP publish (RabbitMQ: management API) and
SSE (RabbitMQ reference: Web-MQTT QoS0 subscribe; any loss fails the cell) are labelled rows.

Cluster AMQP cells put the queue leader on the client's node 1 on both brokers: RabbitMQ's
client-local default (the client connects to node 1) and, for StrangeQ, the queue name
`perf-test-l1`, which hashes to a node-1-led shard. `cluster-amqp-1p1c-1k-leader-remote`
declares through node 3 and uses `perf-test` (StrangeQ leader on node 3), so both brokers
have a remote leader there.

One perftest process tops out near 2 cores, so the single-node `4x1p1c` cells run four
perftest processes at once, each 1 producer and 1 consumer on its own queue with its own lag
bound, against both brokers alike. The driver merges their BENCH_JSON into one: counts,
per-second series, latency histograms and client CPU are summed, the window is the shortest
measured one, `lag.max` is the worst process, and the segment fails if any process fails,
stalls or prints no BENCH_JSON. The watchdog kills all four when any one goes silent. Every
cell's notes say what bounds each side from CPU accounting: `broker-bound` (at least 80% of
the broker's cpuset), `client-bound?` (broker under half its cpuset while one client process
burns a full core) or neither.

A segment is one client run (1 s warm-up, 4 s window) on a fresh queue; a block is SQ RMQ
RMQ SQ (BAAB on even blocks), or SQ SQ | RMQ RMQ on fresh clusters for cluster cells.
SCREEN runs one block per cell on brokers reused for a group and calls WIN, LOSS or UNCLEAR
from noise pooled over the cells of a class. CONFIRM and CERTIFY start a fresh pair per
cell and compute a paired t interval on ln(SQ/RMQ) after 2, 4 and 8 blocks (98.33% per
look, 95% for `confirm` by default); p99 uses pooled histograms with a segment bootstrap and
never holds a cell past 4 blocks. `--target R` asks for a wide win: WIN only if the whole
interval is above R, BELOW-TARGET if it is wholly below. `--budget` spends extra blocks on
the undecided cells closest to a decision. CERTIFY and a full SCREEN add an A/A control
(StrangeQ vs StrangeQ; a WIN or LOSS there voids the run) and writes `noise.json` for the next SCREEN.
A failed block is rerun once on fresh brokers; a client with no progress for 10 s stops itself
(`-stall-timeout`, `stalled` in BENCH_JSON), the driver kills one silent for 15 s, and the broker's
alarm state is recorded. A stall on a backlog or accumulate cell is a wedge: that broker forfeits, no rerun.

Output: `results.jsonl` (one row per segment, block, instance and RSS reading), `raw/`
(client output), `meta.json` (git SHA, image, binary hashes, configs, wall clock per tier)
and `summary.md`. Unit tests: `python3 -B -m unittest discover -s benchmark -p 'test_*.py'`.

## Native macOS runner

`benchmark/native.py` runs the matrix's sustained cells with no VM and no container: StrangeQ built
for darwin against a Homebrew RabbitMQ (`/opt/homebrew/opt/rabbitmq/sbin`, override with
`NATIVE_RMQ_SBIN`), every process on 127.0.0.1. It takes the hypervisor out of the comparison: in
the VM the latency of a journal sync depends on how quickly a vCPU wakes up.

```bash
python3 benchmark/native.py build     --out DIR                       # binaries, bench user, meta.json
python3 benchmark/native.py block     --out DIR --cell NAME --block N  # one block, under 300 s
python3 benchmark/native.py summarize --out DIR
```

The cells, client flags, prefetch, queue arguments, MQTT settings, warm-up and window are
`matrix.py`'s. What differs:

- A block is one invocation. Single node: both brokers up, segments SQ RMQ RMQ SQ (mirrored on even
  blocks). Cluster: SQ SQ | RMQ RMQ, each half on a fresh 3-node cluster on localhost. Data lives
  under `DIR/.data` and is removed when the block ends; the brokers are stopped by pid (StrangeQ) or
  `rabbitmqctl stop` (RabbitMQ). RabbitMQ nodes register with a private epmd on port 46299.
- Durability is the same call on both sides. On macOS Erlang's `file:datasync` and `file:sync` are
  both `fcntl(F_BARRIERFSYNC)` (OTP `unix_prim_file.c`, `efile_sync`), which is what Ra's WAL issues
  and what StrangeQ's `barrier` level issues. Single node is RabbitMQ classic durable queues with
  persistent messages against StrangeQ `process`: neither syncs before the confirm.
- Nothing is pinned (macOS has no cpuset) and nothing is memory-limited; both brokers get the
  absolute memory watermark 1228 MiB the VM matrix gives them.
- Each segment records the host's CPU and the busiest processes that are not part of the benchmark
  (`top`), each broker process's CPU seconds and peak RSS (`ps`), and the MiB the whole disk moved
  (`iostat -I`). Foreign processes at 0.5 core or more flag the segment `host_noise`; run another
  block to pair it.
- The cool-down after a segment is 1.6 s per GiB the disk moved (cap 30 s): the SSD sustains about
  3.2 GB/s for 5 s and 0.64 GB/s after that. `--cooldown-s-per-gib` and `--cooldown-cap-s` change it;
  doubling both changed no rate in the 64 KiB cells.
- A 64 KiB segment moves 5-17 GiB on the disk, a 64 KiB cluster block about 50 GiB. `--max-gib`
  refuses to start once the blocks in `DIR` have moved that much, and `--window-s 2` halves the writes:
  in the 4 s runs the first 2 s read within 1% of the 4 s rate for StrangeQ and 4-8% above it for
  RabbitMQ quorum queues at 64 KiB, whose rate falls during the window.
