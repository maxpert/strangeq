# Java PerfTest comparison runner

`scripts/cluster_compare.py` runs RabbitMQ's own Java PerfTest 2.25.0 against StrangeQ
and RabbitMQ 4.4.0, alternating which broker goes first, and saves the raw logs and a
summary. Use it when you want RabbitMQ's client instead of StrangeQ's Go
[perftest](README.md).

The current published numbers in [Benchmarks](../../../docs/BENCHMARKS.md) come from
`native.py` with PerfTest and omq, not from this runner.

## Topologies

| `--topology` | StrangeQ | RabbitMQ |
| --- | --- | --- |
| `quorum3` (default) | 3-node cluster | 3 nodes, quorum queues |
| `singleton` | One node on the Raft journal (`cluster.local: true`) | One node, durable classic queues |

All broker processes run on one host and share one scratch volume.

## Workloads

| `--case` | Payload | Producers | Consumers | Queues |
| --- | --- | ---: | ---: | ---: |
| `1024-1x1-1q` | 1 KiB | 1 | 1 | 1 |
| `1024-10x10-10q` | 1 KiB | 10 | 10 | 10 |
| `65536-10x10-10q` | 64 KiB | 10 | 10 | 10 |

The client publishes persistent, mandatory messages to a direct exchange with a confirm
window of 64 per producer (`--window`), and consumes with manual acks and prefetch 100
(`--prefetch`). For RabbitMQ quorum queues the command window is 32 (`--rabbit-window`).
`--rate-per-producer` caps the offered rate so you can compare memory at the same load.

`--payload-profile perftest` (the default) uses PerfTest's built-in bodies, which are
mostly zeros and compress well. `--payload-profile high-entropy` passes one random
fixture per case to both brokers. It's the same body for every message, not a unique
body per message.

## Prerequisites

Python 3.11 or later, Java, an `amqp-server` binary, and local copies of:

- [RabbitMQ 4.4.0 generic UNIX archive](https://github.com/rabbitmq/rabbitmq-server/releases/tag/v4.4.0)
- [Erlang/OTP 28.5.0.8](https://github.com/erlang/otp/releases/tag/OTP-28.5.0.8)
- [RabbitMQ PerfTest 2.25.0 shaded JAR](https://github.com/rabbitmq/rabbitmq-perf-test/releases/tag/v2.25.0)

The script checks the versions it finds. It doesn't download anything.

It's built for Linux, where both brokers sync with `fdatasync`. On macOS it refuses to
start unless you pass `--darwin-diagnostic`. With that flag it inspects the Erlang
binary and records in `environment.json` which call Erlang's `file:datasync` makes
(`F_BARRIERFSYNC` or `F_FULLFSYNC`), so you can check that RabbitMQ issues the same
call as StrangeQ's default `barrier` mode. It doesn't stop if it can't tell, and
`environment.json` marks macOS runs as diagnostic. The published
[Benchmarks](../../../docs/BENCHMARKS.md#durability-pairing) explain why `F_BARRIERFSYNC` on both sides is
a like-for-like comparison.

## Run

From `src/amqp-go`:

```sh
python3 scripts/cluster_compare.py \
  --strangeq-bin /path/to/amqp-server \
  --rabbitmq-home /path/to/rabbitmq_server-4.4.0 \
  --erlang-bin /path/to/otp-28.5.0.8/bin \
  --perftest-jar /path/to/perf-test-2.25.0.jar \
  --scratch /path/on/test-volume \
  --output /path/to/results
```

By default it runs all three cases, 3 times each, for 16 s with a 2 s warm-up
(`--case`, `--repeats`, `--duration`, `--warmup`). Every trial uses fresh data
directories and loopback listeners. The script stops its own processes and removes
trial data on exit. Logs and measurements stay under `--output`.

Check prerequisites and topology without publishing:

```sh
python3 scripts/cluster_compare.py ... --validate-only --case 1024-1x1-1q --repeats 1
```

### StrangeQ options

- `--strangeq-durability barrier|flush|process` sets `storage.durability`. Default
  `barrier`. `process` needs `--topology singleton`.
- `--strangeq-shards N` sets the shard count (1 to 1024).
- The experimental journal options are off unless you ask for them:
  `--strangeq-range-sync`, `--strangeq-dual-stream`, `--strangeq-ack-and-claim`,
  `--strangeq-assignments`, `--strangeq-replica-bodies`,
  `--strangeq-journal-body-compression`, `--strangeq-journal-small-body-compression`.
  They map to the `cluster.experimental_*` keys and carry the same dependencies (see
  [Clustering](../../../docs/CLUSTERING.md#experimental-options)).

Keep topologies, payload profiles and durability modes in separate result sets.
`process` doesn't sync before the confirm, so compare it with RabbitMQ classic queues,
not with quorum queues.

## Results

`summary.json` has the median and range per case for sent, confirmed and delivered
msgs/s, peak broker RSS (summed over all broker processes, without the client), and
p99 latencies. Throughput averages full one-second samples after the warm-up.
`environment.json` records versions, binary hashes, payload digests and every option.
Each trial keeps its PerfTest log, RSS samples and before/after topology checks. On
Linux each trial also records block-device writes and host dirty/writeback page counts.

A run is accepted only if every interval after warm-up is present, confirms and
deliveries are positive, and there are no nacks, returns or client errors. PerfTest
measures rates over a time window. It doesn't reconcile every message, so use the Go
perftest or functional tests for loss and duplicate checks.

Run the runner's own tests with:

```sh
python3 -B -m unittest discover -s scripts -p test_cluster_compare.py
```
