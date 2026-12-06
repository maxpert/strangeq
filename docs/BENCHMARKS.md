# Benchmarks

## RabbitMQ 4.4 head-to-head (December 2026)

These are the current results. StrangeQ v0.16.0 and RabbitMQ 4.4.1 ran the same six
workloads on the same Mac, with their data on the same RAM disk, driven by RabbitMQ's own
load generators with identical flags.

**Summary.** At maximum rate StrangeQ delivered 1.26x to 3.06x RabbitMQ's message rate
in the five AMQP workloads, and its peak memory per node was 1.48x to 13.6x lower. Held
at the highest rate RabbitMQ sustains, StrangeQ's median publisher confirm arrived 1.31x
to 108x sooner and its p99 was lower in all five AMQP workloads; in one of them, single
node with 64 KiB messages, the p99s are level (1.480 against 1.492 ms). For MQTT 3.1.1 at
1,000 msg/s, StrangeQ's PUBACK p50 and p99 were 5.7% and 4.6% lower, and it used 1.22x less
memory per node. The one figure where StrangeQ is behind is an end-to-end latency: the
single-node 64 KiB p99, by 5.8% (1.575 against 1.488 ms).

- [Durability pairing](#durability-pairing)
- [Where each number comes from](#where-each-number-comes-from)
- [Method](#method)
- [Latency at the same load](#latency-at-the-same-load)
- [Throughput and memory at maximum rate](#throughput-and-memory-at-maximum-rate)
- [Latency at maximum rate](#latency-at-maximum-rate)
- [Run-to-run comparison](#run-to-run-comparison)
- [Limits of these results](#limits-of-these-results)
- [Run it yourself](#run-it-yourself)

Ratios are written so that above 1 means StrangeQ is better: throughput is StrangeQ ÷
RabbitMQ, and latency and memory are RabbitMQ ÷ StrangeQ. They are computed from the
unrounded figures and truncated, never rounded up, to the precision shown.

### Durability pairing

Each comparison pairs the brokers by what a publisher confirm waits for.

| Label | StrangeQ | RabbitMQ | Before the confirm |
|---|---|---|---|
| 1 node | 1 node, `storage.durability: process` | Classic queue | Neither broker syncs to disk. |
| 3 nodes | 3 nodes, `storage.durability: barrier` (the default) | Quorum queue, 3 replicas | Both write to a majority of nodes and sync there with a write barrier (`F_BARRIERFSYNC` on macOS). |

`process` is opt-in and single-node only: a confirm survives a broker crash but not an
OS crash. `barrier` confirms once a majority of the shard's replicas have synced the
message. RabbitMQ syncs its quorum queue log with Erlang's `file:datasync`, which
Erlang/OTP implements on macOS with `F_BARRIERFSYNC`, the same call StrangeQ makes. See
[how RabbitMQ stores messages](https://www.rabbitmq.com/blog/2025/01/17/how-are-the-messages-stored#what-about-fsync)
for classic queue confirms, and [Publisher confirmation durability](#publisher-confirmation-durability)
for the Erlang/OTP source check.

### Where each number comes from

Every StrangeQ figure comes from a single run. The tables mark each row with its run.

| Run | StrangeQ code | Date | Rows |
|---|---|---|---|
| **A**, release check | Commit `ff699dc3`, the v0.16.0 release code. The release commit, `ed19b1d5`, only dates the changelog. Binary `f5e0159dedab`. | 2026-12-05 | 1 node 64 KiB, maximum rate and same load. 3 nodes 64 KiB 1 producer / 1 consumer, maximum rate and same load. 3 nodes 64 KiB 4 producers / 4 consumers, same load. 3 nodes MQTT, same load. |
| **B**, release-candidate score | Commit `d155ebb2`, whose Go code is identical to `455fb2cb`. Binary `1a1b33a3ced4`, Go 1.27.4. | 2026-12-05 | 1 node 1 KiB, maximum rate and same load. 3 nodes 1 KiB, maximum rate and same load. 3 nodes 64 KiB 4 producers / 4 consumers, maximum rate. 3 nodes MQTT, maximum rate. |
| RabbitMQ baseline | RabbitMQ 4.4.1, Erlang/OTP 29 | Recorded earlier, not rerun | Two runs per workload. Each comparison uses RabbitMQ's better run, figure by figure. |

Run A repeated six of run B's rows on the release code. Rows that only run B measured were not repeated on the release code. Twelve
commits separate the two builds, so the [run-to-run comparison](#run-to-run-comparison)
mixes code changes with run-to-run variation.

Runs are checked for other load on the host. A row is void if processes outside the
benchmark used 0.5 cores or more during it. Every StrangeQ row here used under 0.5 (at
most 0.48, and 0.05 or less in run A). A first attempt at run A was voided, when a
browser used 1.2 to 1.6 cores, and was discarded. Nine of the twelve RabbitMQ runs behind
these tables saw 0.51 to 1.03 cores of other load. They are kept and scored as they are,
RabbitMQ's best against StrangeQ's.

### Method

- **Machine:** Apple M3 Pro (Mac15,7), 12 cores, 36 GiB RAM, macOS 27.2.1.
- **StrangeQ:** built with Go 1.27.4 and run as a native process.
- **RabbitMQ:** 4.4.1 from Homebrew on Erlang/OTP 29, run as a native process with a
  private epmd. Its defaults apply except for what the workload needs: listeners,
  cluster peers, the MQTT plugin's bench user, and `mqtt.durable_queue_type = quorum` on
  the cluster.
- **Memory alarm:** each broker's own default (0.6 of host memory on both).
- **Disk:** every run starts a fresh broker on a fresh 8 GiB APFS RAM disk, ejected
  afterwards. The three nodes of a cluster share that one RAM disk, for both brokers.
- **Clients:** [RabbitMQ PerfTest](https://github.com/rabbitmq/rabbitmq-perf-test)
  2.26.0 for AMQP and [omq](https://github.com/rabbitmq/omq) 0.60.2 for MQTT, on the
  same machine, connecting over loopback. Both brokers get the same flags. The client
  connects to node 1, which leads the queue on both brokers.
- **AMQP flags:** persistent messages on a durable queue, publisher confirms with up to
  1,000 outstanding per producer, manual acks with prefetch 100, one queue
  (`-f persistent -c 1000 -q 100`). On the cluster the queue is declared with
  `x-queue-type=quorum` on both brokers.
- **MQTT flags:** MQTT 3.1.1, QoS 1 for publisher and subscriber, 32 PUBLISH packets in
  flight per publisher, a subscriber session with clean session off (a quorum queue on
  RabbitMQ), 1 publisher and 1 subscriber, 64 KiB messages.
- **Window:** 15 s warm-up, then 60 s measured from the clients' per-second reports.
- **Percentiles:** AMQP p50 and p99 are the medians of PerfTest's per-second p50 and
  p99 over the 60 s window, not percentiles over all messages. MQTT p50 and p99 are
  omq's, over the whole run including the warm-up.
- **Backlog overflow:** if a broker's RAM disk passes 90% full, the harness stops the
  run and records a backlog overflow.

**Latency is measured at the same load.** RabbitMQ first runs uncapped at its maximum
rate. StrangeQ then runs with its producers capped (`--rate`) at the mean of RabbitMQ's
two runs. The clients overshoot the cap slightly: StrangeQ's achieved rate was 0% to
5.7% above it. AMQP latency runs from publish to the publisher confirm. MQTT latency is
omq's publishing latency, from publish to PUBACK (`omq_publishing_latency_seconds`).

This puts RabbitMQ at its limit and StrangeQ below its own. Because RabbitMQ runs
uncapped, in the 1 KiB rows its publisher keeps about 800 of its 1,000 allowed confirms
outstanding, and most of its latency there is time waiting in that window. In the
64 KiB rows RabbitMQ is not held by the window and the gaps are smaller. Read the 1 KiB
ratios with that in mind. Two rows differ from the rule:

- **3 nodes, AMQP, 1 KiB.** RabbitMQ confirmed 46,568 to 48,360 msg/s but delivered only
  28,664 to 30,778, so its queue grew by about a million messages during the minute and
  its end-to-end latency reached 15 s. StrangeQ is held at RabbitMQ's mean confirm rate,
  47,464 msg/s. At RabbitMQ's mean delivered rate, 29,721 msg/s, StrangeQ's confirm
  p50 / p99 were 1.153 / 1.788 ms (run B).
- **MQTT.** RabbitMQ's maximum-rate MQTT runs overflowed, so both brokers ran capped at
  1,000 msg/s.

**Throughput is measured at maximum rate.** Both brokers run uncapped and the row
reports the delivered rate over the 60 s window.

### Latency at the same load

Publisher confirm (AMQP) or PUBACK (MQTT) latency in milliseconds, lower is better.
Bold marks the lower value.

| Workload | Rate, msg/s | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 | Ratio p50 / p99 |
|---|---:|:-:|---:|---:|---:|
| 1 node, AMQP, 1 KiB, 1 producer / 1 consumer | 85,512 | B | 9.000 / 12.340 | **0.083 / 0.290** | 108 / 42.5 |
| 1 node, AMQP, 64 KiB, 1 producer / 1 consumer | 24,711 | A | 0.270 / 1.492 | **0.104 / 1.480** | 2.59 / 1.00 |
| 3 nodes, AMQP, 1 KiB, 1 producer / 1 consumer | 47,464 | B | 16.415 / 32.813 | **1.169 / 1.846** | 14.0 / 17.7 |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | 10,731 | A | 2.070 / 6.131 | **1.574 / 3.436** | 1.31 / 1.78 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | 14,314 | A | 12.182 / 36.400 | **3.138 / 6.767** | 3.88 / 5.37 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, PUBACK | 1,000 | A | 0.427 / 0.673 | **0.403 / 0.642** | 1.06 / 1.04 |

The single-node 64 KiB p99s are 0.8% apart (1.480 against 1.492 ms), within run-to-run
variation, so treat that cell as level. Run B measured StrangeQ's p99 there at 1.497 ms,
0.3% behind.

**End-to-end latency** is the time from publish until the consumer receives the
message, from the same runs. For MQTT it is omq's end-to-end latency.

| Workload | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 | Ratio p50 / p99 |
|---|:-:|---:|---:|---:|
| 1 node, AMQP, 1 KiB | B | 3.628 / 7.115 | **0.109 / 0.384** | 33.2 / 18.5 |
| 1 node, AMQP, 64 KiB | A | 0.233 / **1.488** | **0.132** / 1.575 | 1.76 / 0.94 |
| 3 nodes, AMQP, 1 KiB | B | 15,169 / 15,303 (backlog) | **1.271 / 1.916** | not comparable |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 2.317 / 6.752 | **1.730 / 3.691** | 1.33 / 1.82 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | A | 14.480 / 47.785 | **3.432 / 7.242** | 4.21 / 6.59 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB | A | 0.453 / 0.722 | **0.422 / 0.667** | 1.07 / 1.08 |

On one node RabbitMQ's classic queue delivers a 1 KiB message before it confirms it
(end-to-end p50 3.6 ms against confirm p50 9.0 ms), so the end-to-end gap there is 33
times, not 108. StrangeQ's end-to-end p99 is behind in one row: single node, 64 KiB,
1.575 against 1.488 ms, 5.8% higher. RabbitMQ's other run in that workload had 1.553 ms,
which also beats it.

Peak memory per node in the same-load runs, in MiB: 1 node 1 KiB 146; 1 node 64 KiB 348;
3 nodes 1 KiB 138-151; 3 nodes 64 KiB 1 producer / 1 consumer 318-383; 4 producers /
4 consumers 394-445; MQTT 186-192, against RabbitMQ's 234-246 at the same 1,000 msg/s.

### Throughput and memory at maximum rate

Throughput is messages delivered per second over the 60 s window. Memory is the peak
resident memory of one broker process. A range covers RabbitMQ's two runs and, for a
cluster, the nodes. Each ratio compares StrangeQ with RabbitMQ's better result: its
higher rate, and its lowest node's memory against StrangeQ's highest node.

| Workload | Run | StrangeQ msg/s | RabbitMQ msg/s | Ratio | StrangeQ peak RSS (MiB) | RabbitMQ peak RSS (MiB) | RSS ratio |
|---|:-:|---:|---:|---:|---:|---:|---:|
| 1 node, AMQP, 1 KiB, 1 producer / 1 consumer | B | 265,604 | 84,236-86,788 | 3.06x | 151 | 224-225 | 1.48x lower |
| 1 node, AMQP, 64 KiB, 1 producer / 1 consumer | A | 42,775 | 23,754-25,667 | 1.66x | 359 | 1,598-1,621 | 4.45x lower |
| 3 nodes, AMQP, 1 KiB, 1 producer / 1 consumer | B | 91,202 | 28,664-30,778 delivered, 46,568-48,360 confirmed | 1.88x confirmed, 2.96x delivered | 163-174 | 2,376-3,431 | 13.6x lower |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 18,861 | 10,716-10,747 | 1.75x | 340-394 | 885-961 | 2.24x lower |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | B | 18,183 | 14,209-14,419 | 1.26x | 424-514 | 1,116-1,243 | 2.17x lower |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, 1 publisher / 1 subscriber | B | 6,867 | 2,300-2,800 over 6 s, then backlog overflow | 2.45x | 186-192 at 1,000 msg/s | 234-246 at 1,000 msg/s | 1.22x lower |

In the 3-node 1 KiB row RabbitMQ confirmed publishes faster than it delivered them, so
its queue grew by about a million messages during the minute and its end-to-end latency
reached 15 s. Its memory in that row includes the backlog. StrangeQ delivered all
91,202 msg/s with no backlog growth. The 1.88x ratio is against the rate RabbitMQ
confirmed; against the rate it delivered it is 2.96x.

The MQTT throughput rests on about 6 s of RabbitMQ. Both of RabbitMQ's runs were
stopped inside the warm-up, when its backlog filled the shared 8 GiB RAM disk. In those
seconds it accepted 6,400-9,800 publishes/s and delivered 2,300-2,800. Its quorum
session queue delivers more slowly than it accepts publishes, and the three nodes'
copies of 64 KiB bodies fill the shared RAM disk within seconds. StrangeQ paces the
publisher to its subscriber's queue, so its backlog stays bounded. The 2.45x ratio is
against the top of RabbitMQ's range; against the bottom it is 2.98x. The MQTT memory
figures were taken at 1,000 msg/s, the latency workload, because RabbitMQ's
maximum-rate runs stopped early.

### Latency at maximum rate

For the record, here is the confirm latency of the maximum-rate runs. These are not a
like-for-like latency comparison: StrangeQ is carrying 1.26x to 3.06x RabbitMQ's load in
them. Milliseconds.

| Workload | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 |
|---|:-:|---:|---:|
| 1 node, AMQP, 1 KiB | B | 9.000 / 12.340 | 2.814 / 11.716 |
| 1 node, AMQP, 64 KiB | A | 0.270 / 1.492 | 0.229 / 1.651 |
| 3 nodes, AMQP, 1 KiB | B | 16.415 / 32.813 | 7.665 / 10.553 |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 2.070 / 6.131 | 3.458 / 6.928 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | B | 12.182 / 36.400 | 15.829 / 65.846 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, PUBACK | B | overflowed, no figures | 4.360 / 6.576 |

At maximum rate StrangeQ's latency is higher than RabbitMQ's in three rows: the
single-node 64 KiB p99, and both percentiles in the two 3-node 64 KiB rows, where it
moves 1.75x and 1.26x as many messages.

### Run-to-run comparison

The six rows of run A were also measured in run B. Both are shown so you can see how
much single runs move. Latencies are p50 / p99 in milliseconds.

| Row | Run B (`d155ebb2`) | Run A (`ff699dc3`, release) |
|---|---:|---:|
| 1 node, 64 KiB, maximum rate, msg/s | 33,059 | 42,775 |
| 3 nodes, 64 KiB, 1 producer / 1 consumer, maximum rate, msg/s | 17,269 | 18,861 |
| 1 node, 64 KiB, same load, confirm | 0.107 / 1.497 | 0.104 / 1.480 |
| 3 nodes, 64 KiB, 1 producer / 1 consumer, same load, confirm | 1.650 / 3.370 | 1.574 / 3.436 |
| 3 nodes, 64 KiB, 4 producers / 4 consumers, same load, confirm | 3.234 / 6.994 | 3.138 / 6.767 |
| 3 nodes, MQTT, 1,000 msg/s, PUBACK | 0.404 / 0.742 | 0.403 / 0.642 |
| 1 node, 64 KiB, same load, end-to-end | 0.135 / 1.623 | 0.132 / 1.575 |
| 3 nodes, MQTT, 1,000 msg/s, end-to-end | 0.423 / 0.764 | 0.422 / 0.667 |

In run B StrangeQ was behind RabbitMQ on three latency figures: the MQTT PUBACK p99 by
10% (0.742 against 0.673 ms), the single-node 64 KiB end-to-end p99 by 9%, and the
single-node 64 KiB confirm p99 by 0.3%. In run A only the end-to-end p99 is behind, by
5.8%. Medians moved by under 5% between the runs. MQTT p99s moved by up to 14%, so
treat MQTT p99 differences of that size as noise.

### Limits of these results

Everything ran on one machine over loopback, and each 3-node cluster is three processes
on that machine sharing one RAM disk, so network cost between hosts isn't counted and
peer traffic was plaintext rather than TLS. The data was on a RAM disk, where a disk
sync costs almost nothing, so the 3-node rows don't include the cost of syncing to a
real SSD. Results on SSDs and separate server hosts may differ and have not been
measured. Each StrangeQ row is a single run. The workloads use one queue, so they
measure one shard leader and do not show how throughput spreads across nodes with many
queues.

### Run it yourself

[`src/amqp-go/benchmark/native.py`](../src/amqp-go/benchmark/native.py) runs these
workloads. `std` mode starts one fresh broker per run on a fresh RAM disk, runs the
client, and records the result, client and broker versions, CPU and RSS per node. From
`src/amqp-go`, with a Homebrew RabbitMQ 4.4 installed:

```sh
python3 benchmark/native.py build --out DIR
# Maximum rate, StrangeQ and RabbitMQ, AMQP:
python3 benchmark/native.py std --out DIR --cell cluster-amqp-1p1c-64k \
  --ramdisk-gib 8 --perftest-jar perf-test-2.26.0.jar --order sq,rmq
# StrangeQ held at the rate RabbitMQ reached:
python3 benchmark/native.py std --out DIR --cell cluster-amqp-1p1c-64k \
  --ramdisk-gib 8 --perftest-jar perf-test-2.26.0.jar --order sq --rate 10731
# MQTT:
python3 benchmark/native.py std --out DIR --cell cluster-mqtt-1pub-64k \
  --ramdisk-gib 8 --client omq --omq ./omq --order sq,rmq
python3 benchmark/native.py summarize --out DIR
```

`python3 benchmark/matrix.py list` names every cell. The cells above are
`single-amqp-1p1c-1k`, `single-amqp-1p1c-64k`, `cluster-amqp-1p1c-1k`,
`cluster-amqp-1p1c-64k`, `cluster-amqp-4p4c-64k` and `cluster-mqtt-1pub-64k`.

## Earlier results (November 2026)

The sections below are earlier measurements, kept for reference. They used StrangeQ's
own Go load generators, shorter runs on an SSD or in Linux containers, RabbitMQ 4.4.0,
another Mac, and earlier StrangeQ builds. Each section gives its own setup. Their
numbers are not directly comparable with the December results above, which are
current where the two overlap.

StrangeQ and RabbitMQ 4.4.0 ran the same workloads on the same laptop, with the same
client and the same settings. Every run ended with 0 lost and 0 unconfirmed messages.
The dead-lettering run also checked that every confirmed message reached a dead-letter
queue exactly once.

These are single-machine laptop runs. The 3-node clusters ran as three processes on that
one machine, so network cost between hosts isn't counted. Treat the numbers as a
like-for-like comparison on this hardware, not as lab results. Most rows come from one
to three runs, so small differences are within noise. You can rerun them with the steps
below.

### Setup

This setup applies to the original macOS AMQP comparison. Later sections give
the configuration and measurement method for each follow-up.

- **Machine:** Apple M4 Max, 16 cores, 64 GB RAM, macOS 27.2.1, local SSD.
- **StrangeQ:** built from the commit that added this page, Go 1.27.3.
- **RabbitMQ:** 4.4.0 from Homebrew on Erlang/OTP 29 (Homebrew), no plugins.
- **Client:** StrangeQ's Go load generator, `src/amqp-go/cmd/perftest` (built on
  amqp091-go), for both brokers.
- **One broker at a time.** Each run started a fresh broker with an empty data directory.

#### Publisher confirmation durability

The comparisons pair brokers by whether a publisher confirm waits for a
filesystem sync.

| Topology | StrangeQ | RabbitMQ | Before the confirm |
|---|---|---|---|
| Single node | Raft journal, `storage.durability: process` | Classic queues | Publisher confirms can arrive before a filesystem sync. Classic can also confirm after a consumer acknowledges a message that has yet to be written. |
| 3-node cluster | Raft journal, `storage.durability: barrier` | Quorum queues | Both write to a majority of nodes and issue `F_BARRIERFSYNC` there. |

[RabbitMQ publisher confirmation behavior](https://www.rabbitmq.com/blog/2025/01/17/how-are-the-messages-stored#what-about-fsync).

RabbitMQ syncs its quorum queue log with Erlang's `file:datasync`. On macOS, Erlang/OTP
implements that call with `F_BARRIERFSYNC` (we checked the Erlang/OTP source), which is
the same call StrangeQ's `barrier` mode makes. That's why the 3-node rows compare
`barrier` with quorum queues.

The dead-lettering workload used `x-dead-letter-strategy=at-least-once` on both brokers.

#### RabbitMQ settings

`src/amqp-go/scripts/local_rabbitmq.sh` started RabbitMQ with these changes from its
defaults:

- `queue_leader_locator = balanced` on every node.
- One node: `default_queue_type = classic`.
- Three nodes: `quorum_queue.initial_cluster_size = 3` and
  `quorum_queue.commands_soft_limit = 32`.
- Listeners on `127.0.0.1` only, and no plugins.
- For the non-durable queue workload only:
  `deprecated_features.permit.transient_nonexcl_queues = true` (see
  [below](#rabbitmq)).

#### Common settings

Every run used these perftest flags:

```
-confirm -outstanding 1000 -prefetch 100 -body random -drain-timeout 180s
```

That means publisher confirms with up to 1,000 unconfirmed messages per producer,
manual acks with prefetch 100, and a unique random body for every message. Runs last
30 s unless noted. Durable runs add `-durable` (durable queues, persistent messages;
perftest's default since RabbitMQ 4.3+ and StrangeQ refuse non-durable, non-exclusive
queues unless permitted).
StrangeQ used 32 shards and the default 8 GiB journal quota.

**What's measured.** Throughput is the delivered rate: the median of perftest's
per-second consumer receive rate from second 6 to the end of the run. Peak RSS is the
highest resident memory of the broker process, summed over all three processes for a
cluster. `~` marks an approximate reading. [Read the results](#read-the-results) shows
how to get the throughput number from perftest's output.

**Run counts.** The StrangeQ runs column says how many runs each StrangeQ number comes
from. A single value is the median of those runs. A range is the lowest and highest
result across them. Every RabbitMQ number comes from 1 run. "n.m." means RabbitMQ's RSS
wasn't measured for that workload.

### Single node

StrangeQ `process` durability vs RabbitMQ classic queues.

| Workload | StrangeQ msgs/s | RabbitMQ msgs/s | Ratio | Peak RSS StrangeQ / RabbitMQ (MiB) | StrangeQ runs |
|---|---:|---:|---:|---:|---|
| 1 KiB persistent messages, 1 producer / 1 consumer, 1 durable queue | 124-127k | 94k | 1.32-1.35x | 72 / 257 | 3, range |
| 64 KiB persistent messages, 10 producers / 10 consumers, 10 durable queues | 27.9k | 24.9k | 1.12x | ~850 / 1,497 | 2, median |
| 1 KiB transient messages, 1 producer / 1 consumer, 1 durable queue | 127.6k | 34.2k | 3.73x | 72 / n.m. | 1 |
| 1 KiB transient messages, 1 producer / 1 consumer, 1 non-durable queue | 127-131k | 34.3k | 3.70-3.82x | 70-73 / n.m. | 6, range |
| Fanout exchange, 1 KiB, 4 producers / 4 consumers, 4 queues (deliveries/s) | 223.6k | 123.7k | 1.81x | 183 / 378 | 1 |
| 100 queues, 100 producers / 100 consumers, 256 B, capped at 50 msgs/s per producer | 5,000 | 5,000 | 1.00x | 182-192 / 213 | 2, range |
| 60 s saturation, 1 KiB, 4 producers / 4 consumers, 4 queues | 178-180k | 121.4k | 1.47-1.48x | 161 / 325 | 2, range |
| Scaling, 1 KiB, 4 producers / 4 consumers, 4 queues | 179.5k | 121.3k | 1.48x | 157 / n.m. | 1 |
| Scaling, 1 KiB, 16 producers / 16 consumers, 16 queues | 221.6k | 105.5k | 2.10x | 399 / 486 | 1 |

The 100-queue workload is rate-capped, so both brokers deliver the full 5,000 msgs/s.
It compares memory, not speed. In the fanout workload each publish goes to 4 queues, so
deliveries are 4x the publish rate.

RabbitMQ delivered transient messages more slowly than persistent ones on this machine
(about 34k vs 94k msgs/s). We saw the same on both transient workloads and haven't
looked into why.

### 3-node cluster

StrangeQ `barrier` durability vs RabbitMQ quorum queues. The client connected to the
first node.

| Workload | StrangeQ msgs/s | RabbitMQ msgs/s | Ratio | Peak RSS StrangeQ / RabbitMQ, 3 nodes (MiB) | StrangeQ runs |
|---|---:|---:|---:|---:|---|
| 1 KiB persistent messages, 1 producer / 1 consumer, 1 queue | 60.6k | 42.3k | 1.43x | ~320 / 10,109 | 3, median |
| 64 KiB persistent messages, 10 producers / 10 consumers, 10 queues | 8.28k | 4.0k | 2.07x | 1,567 / 3,839 | 1 |
| Dead-lettering, 64 KiB, 10 producers / 10 consumers, 10 source queues into 10 dead-letter queues: confirms/s | 7.2-7.5k | 6.23k | 1.16-1.20x | 2,564-2,652 / 4,167 | 3, range |
| Same run: dead-letter queue deliveries/s | 7.0-7.4k | 4.8k | 1.46-1.54x | | 3, range |

On the 1 KiB cluster workload RabbitMQ accepts publishes faster than it delivers them.
The extra publishes pile up as a backlog of about 10 GiB, which is where its 10 GiB of
RSS goes. Judge that row on the delivered rate.

In the dead-lettering workload, source consumers reject every message without requeue,
the queue dead-letters it to its own dead-letter queue, and dead-letter consumers ack
it. perftest checks that every confirmed message reached a dead-letter queue exactly
once.

### Run it yourself

Build the broker and the client from `src/amqp-go`:

```sh
go build -o amqp-server ./cmd/amqp-server
go build -o perftest ./cmd/perftest
```

#### StrangeQ, single node

Save this as `local.yaml`. Use an empty data directory for every run.

```yaml
network:
  address: "127.0.0.1:5672"
storage:
  path: "./sq-data"
  durability: process
cluster:
  local: true
  shards: 32
```

```sh
./amqp-server --config local.yaml
```

#### StrangeQ, 3-node cluster on one machine

Create a peer token, then write one config per node. This is node 1. For nodes 2 and 3
change `network.address` to ports 5673 and 5674, `storage.path`, `node_id`, and
`peer_address` to ports 7662 and 7663. Keep `seeds` the same on all three.

```sh
umask 077
openssl rand -base64 32 | tr -- '+/' '-_' | tr -d '=\n' > peer.token
```

```yaml
network:
  address: "127.0.0.1:5672"
storage:
  path: "./node-1-data"
cluster:
  id: "bench"
  node_id: 1
  peer_address: "127.0.0.1:7661"
  seeds: ["1@127.0.0.1:7661", "2@127.0.0.1:7662", "3@127.0.0.1:7663"]
  token_file: "./peer.token"
  allow_loopback_plaintext: true
```

`barrier` is the default durability, so the configs don't set it. Initialize each node
once, then start all three:

```sh
for i in 1 2 3; do ./amqp-server --config node-$i.yaml --initialize-cluster; done
for i in 1 2 3; do ./amqp-server --config node-$i.yaml & done
```

#### RabbitMQ

`src/amqp-go/scripts/local_rabbitmq.sh` runs a Homebrew RabbitMQ without touching its
services. `start1` starts one node with classic queues as the default. `start3` starts
a 3-node cluster with quorum queues of 3 replicas. Set `RMQ_SBIN` if RabbitMQ's `sbin`
directory isn't at `/opt/homebrew/opt/rabbitmq/sbin`.

```sh
scripts/local_rabbitmq.sh start1 ./rmq-data   # or start3
scripts/local_rabbitmq.sh stop ./rmq-data
```

Two RabbitMQ details matter:

- RabbitMQ 4.4 refuses non-durable, non-exclusive queues by default, and so does
  StrangeQ. For the non-durable queue workload, give StrangeQ
  `deprecated_features: {permit: {transient_nonexcl_queues: true}}` in its config, and put
  `deprecated_features.permit.transient_nonexcl_queues = true`
  in a `.conf` file under `./rmq-data/node-1/conf.d/` before you start it. RabbitMQ
  only reads files there that end in `.conf`.
- On a fresh cluster, run a short warm-up with the same flags before the measured run.
  Declaring several new quorum queues at once can fail with a 541 error.

#### Workloads

Start from the common flags and add the workload's flags. For RabbitMQ 3-node runs add
`-queue-type quorum`. StrangeQ stores every queue type the same way, but `-dlx`
sets `x-dead-letter-strategy=at-least-once` only with `-queue-type quorum`, on both
brokers.

```sh
COMMON="-confirm -outstanding 1000 -prefetch 100 -body random -drain-timeout 180s"
```

| Workload | Flags after `$COMMON` |
|---|---|
| 1 KiB, 1 producer / 1 consumer | `-durable` |
| 64 KiB, 10 producers / 10 consumers, 10 queues | `-durable -size 65536 -producers 10 -consumers 10 -queues 10` |
| Transient messages, durable queue | `-durable -persistent=false` |
| Transient messages, non-durable queue | `-durable=false` (needs the permit on both brokers) |
| Fanout, 4 producers / 4 consumers, 4 queues | `-durable -fanout -producers 4 -consumers 4 -queues 4` |
| 100 queues at 50 msgs/s per producer | `-durable -size 256 -producers 100 -consumers 100 -queues 100 -rate 50` |
| 60 s saturation | `-durable -producers 4 -consumers 4 -queues 4 -duration 60s` |
| Scaling, 4 or 16 pairs | `-durable -producers N -consumers N -queues N` |
| Dead-lettering (3-node) | `-durable -dlx -size 65536 -producers 10 -consumers 10 -queues 10` |

For example:

```sh
./perftest -url amqp://guest:guest@localhost:5672/ $COMMON -durable -size 65536 \
  -producers 10 -consumers 10 -queues 10
```

perftest prints a per-second series and a summary with published, confirmed, delivered
and lost counts. A run fails if any publish is never confirmed. With `-dlx` it also
reconciles confirmed messages against dead-letter queue deliveries. See the
[perftest guide](../src/amqp-go/benchmark/README.md) for every flag.

#### Read the results

perftest's summary prints averages over the whole run. The published throughput is the
median of the per-second lines from `[6s]` on, which skips connection setup and warm-up.
Save the output, then take the median of the `recv:` values:

```sh
./perftest ... | tee run.txt
awk -v f=recv: '/^\[[0-9]+s\]/ && substr($1, 2) + 0 >= 6 { for (i = 1; i < NF; i++) if ($i == f) v[++n] = $(i + 1) + 0 }
  END { for (i = 2; i <= n; i++) for (j = i; j > 1 && v[j - 1] > v[j]; j--) { t = v[j]; v[j] = v[j - 1]; v[j - 1] = t }
        print (n % 2 ? v[(n + 1) / 2] : (v[n / 2] + v[n / 2 + 1]) / 2) }' run.txt
```

With `-dlx` the per-second lines have no `recv:` field. Use `-v f=confirmed:` for the
confirms/s row and `-v f=dlq:` for the dead-letter queue deliveries row.

For peak RSS, sample the broker process once a second during the run, for example with
`ps -o rss= -p PID`.

### AMQP barrier follow-up on Linux ARM64

These runs used Linux ARM64 containers on the same Apple Silicon host, one
producer and consumer, one durable queue, and unique random 1 KiB persistent
messages. Each run used a 30-second window, publisher confirms, 1,000 outstanding
publishes, prefetch 100, and individual consumer acknowledgments. StrangeQ
used `barrier` with 32 shards. RabbitMQ 4.4.0 used classic queues for the single
broker and a verified three-member quorum queue for the replicated run.

| Workload | StrangeQ average deliveries/s | RabbitMQ average deliveries/s | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|
| Single broker, unrestricted offer | 32,849 | 57,269 | 71 / 288 |
| Three voters, offered 18,000/s | 17,993 | 16,909 | 173–216 / 1,079 |

Both three-voter configurations confirmed and drained about 540,000 messages,
and their queues were empty after the run. StrangeQ repeated the delivery
rate in a second run. RabbitMQ accumulated a backlog during the measurement
window and drained it after publishing stopped.
The rate is the average over the full measurement window. RSS is the peak
of one-second samples, summed across voters for the three-voter comparison.
All replicas ran on one host.

Use the common perftest flags above with `-size 1024 -durable -multiack 1`.
Add `-rate 18000` to reproduce the paced three-voter workload, and select
`-queue-type quorum` when running it against RabbitMQ. Inspect the queue after
the client exits to verify that deliveries and acknowledgments finished.

The historical v0.15.0 single-broker barrier build reached 82,266 deliveries/s
when rerun on the same host with the same client settings. It used the storage
engine from that release.


#### Local append overlap and publish admission

A follow-up used the same durable 1 KiB AMQP workload with 20-second windows
and four pinned CPUs per broker. The StrangeQ data shard had one voter.
The local journal can start the next write while Raft applies the preceding
durable batch. Tests hold each write's barrier independently and verify that
a failed application leaves a restartable commit prefix.

A labeled two-second trace attributed 1,920 of 2,397 hot-shard append jobs to
settlement or claims without publishes. Of those jobs, 1,468 occurred while
the producer reader was parked. The ordered publisher now waits only when
its complete batch cannot reserve room against the queue depth estimate. A
consumer drain or reservation release wakes that wait directly.

| Broker or mode | Deliveries/s by run | Peak RSS MiB | Published messages per sync | Producer parked seconds |
|---|---:|---:|---:|---:|
| Local append overlap with half-depth reader gate | 28,339 / 23,421 | 69–70 | 32.39 / 32.93 | 11.62 / 11.71 |
| Local append overlap with event-driven admission | 25,351 / 29,841 | 73–75 | 31.68 / 31.48 | 10.77 / 9.86 |
| RabbitMQ Classic | 48,610 | 258 | | |

All runs confirmed and drained without loss. Physical sync times varied
between runs. The shorter producer parks did not yield a repeatable
throughput gain or increase the number of publishes per sync. A second
two-second trace with event-driven admission counted 1,356 settlement or
claim jobs without publishes among 2,012 hot-shard append jobs.
At the start of 647 of those writes, the producer's frame processor was
waiting for input and its reader was blocked on the socket. The trace
recorded 23.8 ms of cumulative blocking in ordered proposal routing and
admission, including 2.9 ms in Raft proposal admission. The sample gives
little evidence that a different admission lock would fill the
settlement-only writes.

[Local append overlap samples](benchmarks/amqp-local-append-2026-11-30.jsonl) ·
[Event-driven admission samples](benchmarks/amqp-depth-admission-2026-11-30.jsonl).

### MQTT 5 head-to-head

StrangeQ and RabbitMQ 4.4.0 ran on the same Apple Silicon host in isolated ARM64
Linux containers, with four CPUs and a 2 GiB memory limit per broker. Each
profile ran once per broker using eMQTT-Bench 0.6.4, with 1 KiB messages, one
subscriber, 2 seconds of warmup, and an 8-second sample. StrangeQ used its
default `barrier` durability. RabbitMQ used its default classic MQTT queues
and an absolute memory alarm of 1228 MiB. Classic queues acknowledge without
an fsync. The MQTT bridge and TLS were disabled for these measurements.
[RabbitMQ classic-queue confirmation behavior](https://www.rabbitmq.com/blog/2025/01/17/how-are-the-messages-stored#what-about-fsync).

| Delivery profile | Offered msg/s | StrangeQ received msg/s | RabbitMQ received msg/s | Peak sampled RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|---:|
| TCP, clean QoS 0 | 32,000 | 32,051 | 32,001 | 73 / 235 |
| WebSocket, clean QoS 0 | 32,000 | 31,889 | 32,009 | 71 / 273 |
| TCP, clean QoS 1 | 32,000 | 32,004 | 14,330 | 73 / 315 |
| WebSocket, clean QoS 1 | 32,000 | 31,871 | 13,436 | 71 / 308 |
| TCP, persistent QoS 1 | 4,000 | 1,488 | 3,998 | 72 / 202 |
| WebSocket, persistent QoS 1 | 4,000 | 1,786 | 4,001 | 85 / 200 |

Clean sessions used 32 publishers and zero session expiry. Persistent runs
used four publishers and a 60-second subscriber session expiry. Each
publisher offered one message per millisecond. The QoS 0 rows show delivery
at the offered rate. The persistent QoS 1 p99 histogram bucket ended at
50 ms for StrangeQ on both transports, versus 1 ms over TCP and 5 ms over
WebSockets for RabbitMQ. RSS came from the broker process's `VmRSS` at one-second
intervals.

In two forced-process-stop probes, both brokers recovered all 100
publisher-acknowledged messages sent while the subscriber was offline and
all eight sent to an online subscriber that withheld acknowledgments. Each
broker replayed every expected payload once in these probes.

[Benchmark guide](../src/amqp-go/benchmark/MQTT.md#rabbitmq-head-to-head) ·
[Clean-session samples](benchmarks/mqtt-2026-11-30/live.jsonl) ·
[Persistent-session samples](benchmarks/mqtt-2026-11-30/persistent.jsonl) ·
[Crash and retained-message samples](benchmarks/mqtt-2026-11-30/recovery.jsonl)

#### Persistent QoS 1 follow-up

The follow-up used the same host and workload, with four and eight publishers
over TCP and WebSocket. StrangeQ ran as one broker with one Raft voter per
shard. It used barrier durability and waited for the durable publish before
sending PUBACK. RabbitMQ
4.4.0 ran with classic MQTT queues and, in a separate configuration, with
single-member quorum MQTT queues. Each cell shows received messages per second
and peak sampled RSS in MiB.
[RabbitMQ MQTT quorum queue configuration](https://www.rabbitmq.com/docs/mqtt#using-quorum-queues).

| Delivery profile | Offered msg/s | StrangeQ barrier | RabbitMQ classic | RabbitMQ quorum (one member) |
|---|---:|---:|---:|---:|
| TCP, four publishers | 4,000 | 3,055 / 48 | 4,001 / 202 | 3,288 / 217 |
| WebSocket, four publishers | 4,000 | 2,790 / 50 | 4,000 / 202 | 3,392 / 216 |
| TCP, eight publishers | 8,000 | 3,777 / 55 | 8,000 / 207 | 5,526 / 237 |
| WebSocket, eight publishers | 8,000 | 3,665 / 52 | 7,999 / 211 | 5,869 / 224 |

StrangeQ used less memory in all four profiles and received fewer messages
per second. In a separate profiled run, `fdatasync` accounted for 95.5% of
sampled syscall wait. The journal issued 32,847 syncs for 32,847 frames.

In a process-kill probe, StrangeQ and RabbitMQ classic each recovered all 100
accepted offline payloads and all eight online payloads awaiting subscriber
acknowledgment. StrangeQ replayed all eight online deliveries with their
original packet identifiers and `DUP=1`. RabbitMQ classic set `DUP=1` on
all eight and assigned different identifiers.

[Four-publisher samples](benchmarks/mqtt-2026-11-30/persistent-follow-up-4.jsonl) ·
[Eight-publisher samples](benchmarks/mqtt-2026-11-30/persistent-follow-up-8.jsonl)

#### Persistent QoS 1 with registered queue assignments

The same workload was rerun with the default StrangeQ queue mode and
`cluster.experimental_assignments: true` on separate journals. Each was a
single broker with one Raft voter per shard and `storage.durability: barrier`.
RabbitMQ used separate classic and single-member
quorum configurations. Each cell shows received msg/s and peak sampled RSS in MiB.

| Delivery profile | StrangeQ default | StrangeQ assignments | RabbitMQ classic | RabbitMQ quorum (one member) |
|---|---:|---:|---:|---:|
| TCP, four publishers | 2,699 / 37 | 3,330 / 36 | 4,000 / 202 | 3,186 / 218 |
| WebSocket, four publishers | 1,245 / 33 | 2,635 / 32 | 4,000 / 202 | 3,006 / 220 |
| TCP, eight publishers | 2,882 / 37 | 4,901 / 37 | 8,000 / 205 | 6,216 / 232 |
| WebSocket, eight publishers | 3,402 / 37 | 4,529 / 30 | 7,999 / 202 | 5,374 / 230 |

The assignment mode recorded zero replicated claim batches across the four
profiles. The default mode recorded 15,571. The shard created reservations
within the durable publish and settlement operations. The isolated queue
benchmark measured about two syncs per batch with assignments and three
with manual claims. These are single throughput samples
with variable disk-sync latency. The four-publisher TCP sample exceeded quorum
throughput. Quorum led on the other three profiles and classic led on all four.

After a process kill, StrangeQ with assignments recovered 100 of 100 accepted
offline payloads. It also replayed all eight unacknowledged online payloads
with their original packet identifiers and `DUP=1`.

[Throughput and RSS samples](benchmarks/mqtt-2026-11-30/persistent-assignments.jsonl) ·
[Process-crash samples](benchmarks/mqtt-2026-11-30/persistent-assignments-recovery.jsonl)

##### One durable subscriber at higher load

One local broker per run, TCP, 1 KiB messages, a single persistent subscriber,
and a 10-second sample. StrangeQ used registered assignments and barrier
durability. Both brokers built backlog under some profiles. The publish and
receive rates show the gap inside the measurement window.

| Publishers | StrangeQ PUBACK msg/s | StrangeQ received msg/s | RabbitMQ classic PUBACK msg/s | RabbitMQ classic received msg/s |
|---|---:|---:|---:|---:|
| 16 | 7,437 | 5,374 | 15,999 | 15,999 |
| 32 | 12,731 | 4,866 | 27,587 | 16,259 |
| 64 | 15,693 | 4,013 | 32,544 | 9,317 |

[Higher-load raw samples](benchmarks/mqtt-2026-11-30/persistent-classic-capacity.jsonl)

With a distinct durable topic per publisher/subscriber pair, 32 pairs delivered
8,467 msg/s for StrangeQ and 16,493 msg/s for RabbitMQ Classic. Both rates tracked
publisher completions during the sample. Peak RSS was 115 MiB and 236 MiB,
respectively. [Distinct-topic raw samples](benchmarks/mqtt-2026-11-30/persistent-classic-distinct-topics.jsonl)

##### Pipelined publishers

`mqtt-window-bench` used a window of 32 outstanding MQTT 5 QoS 1 publishes
per client, a single persistent subscriber, and 1 KiB messages over TCP.
The Linux ARM64 broker containers each had four CPUs and a 2 GiB memory
limit. StrangeQ used barrier durability with registered queue assignments.
Each run used two seconds of warmup and a 12-second measurement window.

| Profile | StrangeQ deliveries/s | RabbitMQ classic deliveries/s | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|
| Four publishers, offered 18,000/s | 18,003 | 18,000 | 65 / 245 |
| One publisher, unrestricted offer | 15,352 | 19,356 | 55 / 274 |

Every run drained all acknowledged message IDs with zero duplicates or
ordering gaps. Including warmup and drain, the unrestricted run averaged
15,448 msg/s for StrangeQ and 19,887 msg/s for RabbitMQ. StrangeQ's p99
delivery latency in that run was 8.8 ms, compared with 1,069 ms for RabbitMQ.
[Pipelined samples](benchmarks/mqtt-2026-11-30/persistent-pipelined.jsonl).

After reducing the size of the MQTT queue records and removing packet copies
and reader handoffs from the publish path, a follow-up used the same broker
settings with a 15-second measurement window.

| Profile | StrangeQ deliveries/s | RabbitMQ classic deliveries/s | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|
| Four publishers, offered 24,000/s | 23,966 | 23,085 | 52 / 271 |
| One publisher, unrestricted offer | 17,551 | 20,947 | 41 / 281 |

Both brokers drained every message ID without duplicates or ordering gaps.
With four publishers, including warmup and drain, StrangeQ averaged 23,978
msg/s and RabbitMQ averaged 23,480 msg/s. The p99 delivery latency was 86 ms
and 616 ms, respectively.
[Follow-up samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-compact.jsonl).

A 30-second repeat of the four-publisher profile delivered 20,135 msg/s at
110 MiB peak RSS for StrangeQ and 24,000 msg/s at 272 MiB for RabbitMQ.
Both drained every ID with zero loss. StrangeQ built a backlog during this
repeat. Including warmup and drain, it averaged 21,408 msg/s.
[30-second repeat](benchmarks/mqtt-2026-11-30/persistent-pipelined-compact-repeat.jsonl).

Staging the next publish batch while the current batch commits improved both
profiles in a 20-second comparison against the compact-record build.

| Profile | Compact-record deliveries/s | Staged-batch deliveries/s | Peak RSS compact / staged (MiB) |
|---|---:|---:|---:|
| Four publishers, offered 24,000/s | 21,028 | 23,644 | 74 / 72 |
| One publisher, unrestricted offer | 13,046 | 18,171 | 39 / 41 |

The brokers used the same barrier and registered-assignment settings.
Every run drained all message IDs without duplicates or ordering gaps.
After a process kill, the staged build recovered 100 acknowledged offline
messages and all eight unacknowledged online deliveries with their original
packet IDs and `DUP=1`.
[Staged-batch samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-staged.jsonl) ·
[Staged-batch recovery samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-staged-recovery.jsonl).

A 25-second head-to-head compared the staged build with RabbitMQ Classic.

| Profile | StrangeQ deliveries/s | RabbitMQ classic deliveries/s | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|
| Four publishers, offered 24,000/s | 23,854 | 24,000 | 59 / 223 |
| One publisher, unrestricted offer | 18,785 | 21,752 | 59 / 277 |

All runs drained without loss, duplicates, or reordering.
[Staged-build head-to-head samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-staged-classic.jsonl).

##### Verified random payloads

This historical build used the optimized JSON offline-message codec.
In the following comparison, each broker used the same four pinned CPUs
and 2 GiB memory limit. StrangeQ used barrier durability and registered
assignments. Each publisher used a window of 32 and the subscriber verified
the 1 KiB pseudorandom payloads, along with message identity and ordering.
The runs used two seconds of warmup and 22 seconds of measurement.

| Profile | StrangeQ deliveries/s | RabbitMQ Classic deliveries/s | Peak RSS StrangeQ / RabbitMQ (MiB) |
|---|---:|---:|---:|
| Four publishers, offered 28,000/s | 28,016 | 24,833 | 83 / 277 |
| One publisher, unrestricted offer | 18,153 | 21,152 | 51 / 285 |

The four-publisher rates including warmup and drain were 27,996 msg/s
for StrangeQ and 25,814 msg/s for RabbitMQ. Both validated every payload
and drained without loss, duplicates, or reordering. The p99 delivery
latencies were 681 ms and 2,609 ms, respectively.
[Random-payload head-to-head samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-random-classic.jsonl).

An eMQTT-Bench repeat used four synchronous publishers offering 4,000
messages/s. StrangeQ delivered 3,316/s over TCP and 3,470/s over WebSocket.
RabbitMQ classic delivered about 4,000/s over each transport.
[Synchronous samples](benchmarks/mqtt-2026-11-30/persistent-synchronous-repeat.jsonl).

The staged build reached the 4,000 msg/s offered rate over TCP and delivered
3,949 msg/s over WebSocket in 10-second samples. RabbitMQ Classic reached
4,000 msg/s on both transports. The measurement window can cause the observed
rate to differ slightly from the configured offer.
[Staged-build synchronous samples](benchmarks/mqtt-2026-11-30/persistent-synchronous-staged.jsonl).

With the JSON codec change, the four synchronous publishers delivered
3,958 msg/s over TCP and 3,539 msg/s over WebSocket in a separate
10-second comparison. RabbitMQ Classic delivered 4,000 msg/s over both.
[JSON codec synchronous samples](benchmarks/mqtt-2026-11-30/persistent-json-codec-synchronous.jsonl).

A repeat process-kill probe recovered 100 accepted offline payloads and
eight online payloads awaiting subscriber acknowledgments on both brokers.
StrangeQ replayed the eight online messages with their original packet IDs
and `DUP=1`. RabbitMQ replayed them with `DUP=1` and different packet IDs.
The compact-record build also recovered all 100 offline messages and all
eight unacknowledged online messages with their original packet IDs.
[Process-kill samples](benchmarks/mqtt-2026-11-30/recovery-repeat.jsonl) ·
[Compact-record recovery samples](benchmarks/mqtt-2026-11-30/persistent-pipelined-compact-recovery.jsonl).
The JSON codec build repeated the same recovery result with all eight
original packet IDs and `DUP=1`.
[JSON codec recovery samples](benchmarks/mqtt-2026-11-30/persistent-json-codec-recovery.jsonl).

##### MessagePack queue records

The single-voter StrangeQ node used barrier durability and registered queue
assignments. Each broker used the same four pinned CPUs and 2 GiB memory limit.
TCP publishers used a window of 32 with verified random 1 KiB payloads, two
seconds of warmup, and 12 seconds of measurement. Every run drained without
missing, duplicate, or reordered messages.

| Profile | Deliveries/s StrangeQ / RabbitMQ Classic | End-to-end msg/s StrangeQ / RabbitMQ Classic | Peak RSS MiB StrangeQ / RabbitMQ Classic |
|---|---:|---:|---:|
| One publisher, unrestricted offer | 21,832 / 21,058 | 21,700 / 22,143 | 37 / 267 |
| One publisher, reverse-order repeat | 21,371 / 21,138 | 21,410 / 22,048 | 39 / 281 |
| Four publishers, offered 28,000/s | 28,004 / 25,041 | 27,999 / 26,156 | 45 / 289 |

End-to-end rates include warmup and drain. In the first one-publisher
MessagePack run, the journal spent 9.28 of its 9.54 busy seconds syncing,
with 16,437 syncs for 16,437 frames. The four-publisher JSON control delivered
28,002 msg/s at 67 MiB peak RSS and 236 ms p99 latency. MessagePack reduced
that p99 to 24 ms.

[Verified payload samples with journal counters](benchmarks/mqtt-2026-11-30/persistent-pipelined-msgp-classic.jsonl).

An io8c-to-io8d upgrade replayed 16 JSON records and 16 MessagePack records
in order, and the io8c broker refused to reopen the upgraded directory.
A process-kill probe recovered all 100 accepted offline messages and all
eight unacknowledged online messages. The eight online replays retained their
original packet IDs and had `DUP=1`.
[Upgrade sample](benchmarks/mqtt-2026-11-30/persistent-msgp-upgrade.jsonl) ·
[Process-kill samples](benchmarks/mqtt-2026-11-30/persistent-msgp-recovery.jsonl).

With local append overlap enabled, the unrestricted one-publisher follow-up
reached 19,375 end-to-end msg/s at 38 MiB peak RSS. RabbitMQ Classic reached
22,168 msg/s at 289 MiB. Both drained without missing, duplicate, or
reordered messages. The new StrangeQ build recovered all 100 offline
messages and replayed all eight unacknowledged messages with their original
packet IDs and `DUP=1` after a process kill.
[Head-to-head sample](benchmarks/mqtt-2026-11-30/persistent-local-append-classic.jsonl) ·
[Process-kill samples](benchmarks/mqtt-2026-11-30/persistent-local-append-recovery.jsonl).

##### Three-voter StrangeQ check

Three native macOS processes shared one host and its CPU budget. All 35 Raft
groups reported three active voters. Each StrangeQ broker used barrier
durability and registered assignments. Four TCP publishers connected to node
1 and one durable subscriber to node 3. The sample delivered 1,635 msg/s at
141 MiB combined peak RSS. The sample has no matched three-voter RabbitMQ run.

In a separate probe, node 3 was killed while it held eight unacknowledged
deliveries. The subscriber resumed on node 2 and replayed all eight with their
original packet IDs and `DUP=1` after about 33 seconds. No new publication
was required to trigger the replay.

[Three-voter throughput sample](benchmarks/mqtt-2026-11-30/persistent-three-voter.jsonl) ·
[Gateway crash replay sample](benchmarks/mqtt-2026-11-30/persistent-three-voter-handoff.jsonl)
