# Benchmarks

## RabbitMQ 4.4 head-to-head (December 2026)

These are the current results. StrangeQ v0.16.0 and RabbitMQ 4.4.1 ran the same six
workloads on the same Mac, with their data on the same RAM disk, driven by RabbitMQ's own
load generators with identical flags.

**Summary.** StrangeQ wins every throughput and memory cell, and every confirm-latency
median.

- **Throughput at maximum rate:** 1.66x RabbitMQ with 64 KiB messages on one node, and
  1.75x and 1.26x on a 3-node cluster against quorum queues (1 and 4 producers). Across
  the five AMQP workloads the range is 1.26x to 3.06x.
- **Memory:** peak memory per node is 1.48x to 13.6x lower in the AMQP workloads at
  maximum rate.
- **Confirm latency at the same load:** StrangeQ's median publisher confirm arrives
  1.31x to 3.88x sooner in the 64 KiB workloads, and 14x to 108x sooner in the 1 KiB
  workloads. In the 1 KiB workloads most of RabbitMQ's latency is time queued in the
  client's confirm window, because RabbitMQ is at its limit at that rate; see
  [Method](#method).
- **p99:** lower in the 3-node AMQP workloads and the single-node 1 KiB workload. Two
  p99s are level, within run-to-run variation: the single-node 64 KiB confirm p99
  (1.480 against 1.492 ms) and the MQTT PUBACK p99 (0.642 against 0.673 ms). In the
  release-candidate run StrangeQ was behind on both.
- **Behind:** the single-node 64 KiB end-to-end p99, by 5.8% (1.575 against 1.488 ms).

Contents:

- [Durability pairing](#durability-pairing)
- [Where each number comes from](#where-each-number-comes-from)
- [Method](#method)
- [Latency at the same load](#latency-at-the-same-load)
- [Throughput and memory at maximum rate](#throughput-and-memory-at-maximum-rate)
- [Latency at maximum rate](#latency-at-maximum-rate)
- [Run-to-run comparison](#run-to-run-comparison)
- [Limits of these results](#limits-of-these-results)
- [Run it yourself](#run-it-yourself)
- [Earlier results](#earlier-results)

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
for classic queue confirms, the [durability modes](CLUSTERING.md#durability), and
[the Erlang/OTP source check](benchmarks/history.md#publisher-confirmation-durability).

### Where each number comes from

Every StrangeQ figure comes from a single run. The tables mark each row with its run.

| Run | StrangeQ code | Date | Rows |
|---|---|---|---|
| **A**, release check | v0.16.0 release code, commit `ff699dc3`. Later commits up to the v0.16.0 tag change only documentation. Binary `f5e0159dedab`. | 2026-12-05 | 1 node 64 KiB, maximum rate and same load. 3 nodes 64 KiB 1 producer / 1 consumer, maximum rate and same load. 3 nodes 64 KiB 4 producers / 4 consumers, same load. 3 nodes MQTT, same load. |
| **B**, release-candidate score | Release candidate, commit `d155ebb2`, whose Go code is identical to `455fb2cb`. Binary `1a1b33a3ced4`, Go 1.27.4. | 2026-12-05 | 1 node 1 KiB, maximum rate and same load. 3 nodes 1 KiB, maximum rate and same load. 3 nodes 64 KiB 4 producers / 4 consumers, maximum rate. 3 nodes MQTT, maximum rate. |
| RabbitMQ baseline | RabbitMQ 4.4.1, Erlang/OTP 29 | Recorded earlier, not rerun | Two runs per workload. Each comparison uses RabbitMQ's better run, figure by figure. |

Run A repeated six of run B's rows on the release code. Rows that only run B measured
were not repeated on the release code. Twelve commits separate the two builds, so the
[run-to-run comparison](#run-to-run-comparison) mixes code changes with run-to-run
variation.

Runs are checked for other load on the host. A row is void if processes outside the
benchmark used 0.5 cores or more during it. Every StrangeQ row here used under 0.5: at
most 0.48 (run B's single-node 1 KiB maximum-rate row), and 0.05 or less in run A. A
first attempt at run A was voided and discarded: during its six rows a browser used 1.07
to 1.71 cores, and other processes 1.59 to 2.31 cores in total. Eleven of the fourteen
RabbitMQ runs behind these tables, counting the two MQTT maximum-rate runs, saw 0.51 to
1.31 cores of other load. (The 0.51 is one 3-node 1 KiB run after removing a cfprefsd
sampling artifact that read as 23,767 cores.) They are kept and scored as they are,
RabbitMQ's best against StrangeQ's. That extra load may have slowed RabbitMQ.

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
64 KiB rows RabbitMQ is not held by the window and the gaps are smaller. Two rows differ
from the rule:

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
Bold marks a lower value outside run-to-run variation.

| Workload | Rate, msg/s | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 | Ratio p50 / p99 |
|---|---:|:-:|---:|---:|---:|
| 1 node, AMQP, 64 KiB, 1 producer / 1 consumer | 24,711 | A | 0.270 / 1.492 | **0.104** / 1.480 | 2.59 / level |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | 10,731 | A | 2.070 / 6.131 | **1.574 / 3.436** | 1.31 / 1.78 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | 14,314 | A | 12.182 / 36.400 | **3.138 / 6.767** | 3.88 / 5.37 |
| 1 node, AMQP, 1 KiB, 1 producer / 1 consumer ¹ | 85,512 | B | 9.000 / 12.340 | **0.083 / 0.290** | 108 / 42.5 |
| 3 nodes, AMQP, 1 KiB, 1 producer / 1 consumer ¹ | 47,464 | B | 16.415 / 32.813 | **1.169 / 1.846** | 14.0 / 17.7 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, PUBACK | 1,000 | A | 0.427 / 0.673 | **0.403** / 0.642 | 1.06 / level |

¹ RabbitMQ is at its limit at this rate and keeps about 800 of its 1,000 allowed
confirms outstanding, so most of its latency in this row is time queued in the client's
confirm window rather than broker work.

Two p99s are marked level. The single-node 64 KiB confirm p99s are 0.8% apart (1.480
against 1.492 ms); run B measured StrangeQ at 1.497 ms there, 0.3% behind. The MQTT
PUBACK p99s are 4.6% apart (0.642 against 0.673 ms); run B measured StrangeQ at 0.742 ms,
10% behind, and StrangeQ's own MQTT PUBACK p99 moved 15.6% between the runs.

**End-to-end latency** is the time from publish until the consumer receives the
message, from the same runs. For MQTT it is omq's end-to-end latency.

| Workload | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 | Ratio p50 / p99 |
|---|:-:|---:|---:|---:|
| 1 node, AMQP, 64 KiB | A | 0.233 / **1.488** | **0.132** / 1.575 | 1.76 / 0.94 |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 2.317 / 6.752 | **1.730 / 3.691** | 1.33 / 1.82 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | A | 14.480 / 47.785 | **3.432 / 7.242** | 4.21 / 6.59 |
| 1 node, AMQP, 1 KiB ¹ | B | 3.628 / 7.115 | **0.109 / 0.384** | 33.2 / 18.5 |
| 3 nodes, AMQP, 1 KiB | B | 15,169 / 15,303 (backlog) | **1.271 / 1.916** | not comparable |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB | A | 0.453 / 0.722 | **0.422** / 0.667 | 1.07 / level |

StrangeQ's end-to-end p99 is behind in one row: single node, 64 KiB, 1.575 against
1.488 ms, 5.8% higher. RabbitMQ's other run in that workload had 1.553 ms, which also
beats it. The MQTT end-to-end p99 is marked level for the same reason as its PUBACK p99:
run B measured StrangeQ at 0.764 ms, 6% behind. On one node RabbitMQ's classic queue
delivers a 1 KiB message before it confirms it (end-to-end p50 3.6 ms against confirm p50
9.0 ms), so the end-to-end gap there is 33 times, not 108.

Peak memory per node in the same-load runs, in MiB: 1 node 64 KiB 348; 3 nodes 64 KiB
1 producer / 1 consumer 318-383; 4 producers / 4 consumers 394-445; 1 node 1 KiB 146;
3 nodes 1 KiB 138-151; MQTT 186-192, against RabbitMQ's 234-246 at the same
1,000 msg/s (1.22x lower).

### Throughput and memory at maximum rate

Throughput is messages delivered per second over the 60 s window. Memory is the peak
resident memory of one broker process. A range covers RabbitMQ's two runs and, for a
cluster, the nodes. Each ratio compares StrangeQ with RabbitMQ's better result: its
higher rate, and its lowest node's memory against StrangeQ's highest node.

| Workload | Run | StrangeQ msg/s | RabbitMQ msg/s | Ratio | StrangeQ peak RSS (MiB) | RabbitMQ peak RSS (MiB) | RSS ratio |
|---|:-:|---:|---:|---:|---:|---:|---:|
| 1 node, AMQP, 64 KiB, 1 producer / 1 consumer | A | 42,775 | 23,754-25,667 | 1.66x | 359 | 1,598-1,621 | 4.45x lower |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 18,861 | 10,716-10,747 | 1.75x | 340-394 | 885-961 | 2.24x lower |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | B | 18,183 | 14,209-14,419 | 1.26x | 424-514 | 1,116-1,243 | 2.17x lower |
| 1 node, AMQP, 1 KiB, 1 producer / 1 consumer | B | 265,604 | 84,236-86,788 | 3.06x | 151 | 224-225 | 1.48x lower |
| 3 nodes, AMQP, 1 KiB, 1 producer / 1 consumer | B | 91,202 | 28,664-30,778 delivered, 46,568-48,360 confirmed | 1.88x confirmed, 2.96x delivered | 163-174 | 2,376-3,431 | 13.6x lower |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, 1 publisher / 1 subscriber | B | 6,867 | 2,477-2,847, mean of 5 s inside warm-up, then backlog overflow | 2.41x, indicative | not compared | not compared | |

In the 3-node 1 KiB row RabbitMQ confirmed publishes faster than it delivered them, so
its queue grew by about a million messages during the minute and its end-to-end latency
reached 15 s. Its memory in that row includes the backlog. StrangeQ delivered all
91,202 msg/s with no backlog growth. The 1.88x ratio is against the rate RabbitMQ
confirmed; against the rate it delivered it is 2.96x.

**The MQTT throughput cell is weak and only indicative.** Both of RabbitMQ's runs were
stopped about 6 s into the 15 s warm-up, when its backlog filled the shared 8 GiB RAM
disk, so there is no measured window for RabbitMQ. Its figures are the mean of omq's
per-second reports over those seconds, leaving out the first, partial report: 2,477 and
2,847 msg/s consumed, while it accepted 8,415 and 9,353 publishes/s. The 2.41x ratio is
against the better of the two (2.77x against the other). RabbitMQ's quorum session queue
delivered more slowly than it accepted publishes, and the three nodes' copies of 64 KiB
bodies filled the RAM disk within seconds. StrangeQ paces the publisher to its
subscriber's queue, so its backlog stays bounded. Memory isn't compared at maximum rate
for MQTT because RabbitMQ's runs stopped early; see the same-load memory above.

### Latency at maximum rate

For the record, here is the confirm latency of the maximum-rate runs. These are not a
like-for-like latency comparison: StrangeQ is carrying 1.26x to 3.06x RabbitMQ's load in
them. Milliseconds.

| Workload | Run | RabbitMQ p50 / p99 | StrangeQ p50 / p99 |
|---|:-:|---:|---:|
| 1 node, AMQP, 64 KiB | A | 0.270 / 1.492 | 0.229 / 1.651 |
| 3 nodes, AMQP, 64 KiB, 1 producer / 1 consumer | A | 2.070 / 6.131 | 3.458 / 6.928 |
| 3 nodes, AMQP, 64 KiB, 4 producers / 4 consumers | B | 12.182 / 36.400 | 15.829 / 65.846 |
| 1 node, AMQP, 1 KiB | B | 9.000 / 12.340 | 2.814 / 11.716 |
| 3 nodes, AMQP, 1 KiB | B | 16.415 / 32.813 | 7.665 / 10.553 |
| 3 nodes, MQTT 3.1.1 QoS 1, 64 KiB, PUBACK | B | overflowed, no figures | 4.360 / 6.576 |

At maximum rate StrangeQ's latency is higher than RabbitMQ's in three rows: the
single-node 64 KiB p99, and both percentiles in the two 3-node 64 KiB rows, where it
moves 1.75x and 1.26x as many messages.

### Run-to-run comparison

The six rows of run A were also measured in run B. Both are shown so you can see how
much single runs move. Latencies are p50 / p99 in milliseconds.

| Row | Run B (`d155ebb2`) | Run A (v0.16.0, `ff699dc3`) | Change |
|---|---:|---:|---:|
| 1 node, 64 KiB, maximum rate, msg/s | 33,059 | 42,775 | +29% |
| 3 nodes, 64 KiB, 1 producer / 1 consumer, maximum rate, msg/s | 17,269 | 18,861 | +9% |
| 1 node, 64 KiB, same load, confirm | 0.107 / 1.497 | 0.104 / 1.480 | |
| 3 nodes, 64 KiB, 1 producer / 1 consumer, same load, confirm | 1.650 / 3.370 | 1.574 / 3.436 | |
| 3 nodes, 64 KiB, 4 producers / 4 consumers, same load, confirm | 3.234 / 6.994 | 3.138 / 6.767 | |
| 3 nodes, MQTT, 1,000 msg/s, PUBACK | 0.404 / 0.742 | 0.403 / 0.642 | |
| 1 node, 64 KiB, same load, end-to-end | 0.135 / 1.623 | 0.132 / 1.575 | |
| 3 nodes, MQTT, 1,000 msg/s, end-to-end | 0.423 / 0.764 | 0.422 / 0.667 | |

The single-node 64 KiB maximum rate rose 29% between the builds. It likely comes from
commit `58bceeac`, which lets a shard evict its idle cached bodies for new ones when the
node's budget is full, but that is not confirmed. The headline 1.66x is that single run
on the release code; run B's 33,059 msg/s was 1.28x.

In run B StrangeQ was behind RabbitMQ on four latency figures: the MQTT PUBACK p99 by
10% (0.742 against 0.673 ms), the single-node 64 KiB end-to-end p99 by 9%, the MQTT
end-to-end p99 by 6%, and the single-node 64 KiB confirm p99 by 0.3%. In run A only the
single-node 64 KiB end-to-end p99 is behind, by 5.8%. Medians moved by under 5% between
the runs. StrangeQ's MQTT p99s moved by 15.6% (PUBACK, 0.742 against 0.642 ms) and 14.5%
(end-to-end), so treat MQTT p99 differences of that size as noise.

### Limits of these results

- Everything ran on one machine over loopback, and each 3-node cluster is three
  processes on that machine sharing one RAM disk. Network cost between hosts isn't
  counted, and peer traffic was plaintext rather than TLS.
- The data was on a RAM disk, where a disk sync costs almost nothing for either broker.
  The 3-node rows don't include the cost of syncing to a real SSD.
- Results on SSDs and separate server hosts may differ and have not been measured.
- Each StrangeQ row is a single run, and RabbitMQ's figures are the better of two.
- The workloads use one queue, so they measure one shard leader. They do not show how
  throughput spreads across nodes with many queues; that hasn't been benchmarked yet.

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

## Earlier results

Before December 2026, StrangeQ was compared with RabbitMQ 4.4.0 using StrangeQ's own Go
load generator and eMQTT-Bench, on an SSD or in Linux containers, with development
builds. Those runs are superseded by the results above, and many aren't comparable with
them. They are kept, with their setups, raw samples, and the dead-lettering and MQTT 5
results, in the [benchmark history](benchmarks/history.md).
