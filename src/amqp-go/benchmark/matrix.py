#!/usr/bin/env python3
"""Head-to-head benchmark matrix: StrangeQ vs RabbitMQ 4.4, in tiers.

  python3 benchmark/matrix.py list [--cells REGEX]
  python3 benchmark/matrix.py screen   --out DIR [--cells REGEX] [--target R]
  python3 benchmark/matrix.py confirm  --out DIR --cells REGEX [--confidence 95] [--target R] [--budget 20m]
  python3 benchmark/matrix.py certify  --out DIR [--target 1.10] [--budget 45m] [--deep-backlog]
  python3 benchmark/matrix.py calibrate --out DIR [--exp E1,E2,E3,E4,E5,E6]
  python3 benchmark/matrix.py summarize --out DIR

A segment is one client run on a fresh queue against a running broker (1 s warm-up, 4 s
measured). A block is four segments, SQ RMQ RMQ SQ (odd blocks) or RMQ SQ SQ RMQ (even
blocks), which gives two adjacent SQ/RMQ pairs; a cluster block is SQ SQ | RMQ RMQ with a fresh
cluster per half, mirrored on even blocks. SCREEN runs one block per cell on brokers reused
across a group and ranks with pooled noise. CONFIRM runs blocks on a fresh pair per cell and
looks after 2, 4 and 8 blocks (benchstats.py). CERTIFY is CONFIRM on every cell plus the A/A
control (also in a full SCREEN) and noise.json. See benchmark/README.md ("Benchmark matrix").
"""

import argparse
import atexit
import base64
from dataclasses import dataclass, asdict, replace
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from urllib.request import urlopen

import benchstats as bs

IMAGE = "rabbitmq:4.4.0"
PREFIX = "bm-"
MIB = 1024 * 1024
BENCH_USER, BENCH_PASS = "bench", "benchpw"
MQTT_TOPIC_ACL = "strangeq-bench/#"
MEM_LIMIT = "2g"
WATERMARK = 0.6  # both brokers: 0.6 x the 2 GiB container limit
RMQ_WATERMARK = "1228MiB"  # 0.6 x 2048 MiB, RabbitMQ's absolute form
WARMUP_S, WINDOW_S = 1, 4
STALL_S = 10  # client -stall-timeout: no published, confirmed or consumed progress this long
DRIVER_STALL_S = STALL_S + 5  # driver watchdog (sent and recv both zero): after the client's own, so the
# client reports the stall in BENCH_JSON first; the watchdog is the backstop for a client that cannot
DRAIN_CAP_S = 15
# Sustained synced writes slow the bench host's disk (fair-1, a write+fdatasync probe with no broker):
# three writers of 1.3 MB per sync on the VM disk complete 540-600 syncs/s, then 460-480 after 7-12 GB
# without a pause, and are back after 5 s idle; natively on macOS the same pattern falls from 3.2 GB/s
# to 0.64 GB/s after 5 s. So a segment is followed by 1.5 s per GiB it put on the VM disk: the bytes
# the probe measured (a 3-node cluster writes every message three times, RabbitMQ quorum twice per
# node), or the confirmed payload when there is no probe.
COOL_S_PER_GIB = 1.5
COOL_MIN_GIB = 0.5  # smaller segments (1 KiB cells) never slow the disk: no gap
COOL_CAP_S = 30
# sync-latency?: the VM disk's flush latency above FLUSH_FRAC of the side's median with msg/s below RATE_FRAC
# of it. Cluster 64 KiB cells run at the disk's flush rate on both brokers (msg/s follows flushes/s), and
# that latency moves 0.9-2.1 ms between segments in either direction: a note, never a verdict.
FLUSH_FRAC, RATE_FRAC = 1.25, 0.9
# host-noise: macOS processes other than the VM and the bench using at least this many cores in a segment
HOST_NOISE_CORES = 0.5
HOST_OWN = ("OrbStack", "kernel_task", "top", "perftest", "mqtt-window-benc", "docker", "com.docker", "python", "Python",
            "iostat")
RATE_METRICS = ("e2e_rate", "publish_rate", "consume_rate")
SSE_16SUB_LOSSLESS = 8000  # publish/s, 16 QoS 0 subscribers: RabbitMQ lossless and stationary (8,500 is its knee, p99 86 ms; 10,000 falls behind)
PREFILL_PAUSE_S = 4  # full-backlog pause in which the driver scrapes broker memory
# Client placement. "container": the Linux client binary in a container of the broker's image, inside
# the broker's network namespace (loopback, no port forward), on its own cpuset. "host": the macOS
# binary through the VM's port forward (calibration E5: it caps both brokers at 64 KiB).
# A cluster with a container client gives each node 3 cores and the client the other 3 of the 12-core
# VM, the same for both brokers; with the host client the nodes keep 4 each (the client then runs on
# host cores the VM's vCPUs also need, unaccounted).
SINGLE_CPUSET = "0-3"
CLIENT_CPUSET = {"single": "4-7", "cluster": "9-11"}
CLUSTER_CPUSETS = {"container": ["0-2", "3-5", "6-8"], "host": ["0-3", "4-7", "8-11"]}
# the ports a client inside the broker's network namespace dials (node 1)
INNER_PORTS = {"sq": {"amqp": 5672, "mqtt": 1883, "ws": 8083, "mgmt": 15672},
               "rmq": {"amqp": 5672, "mqtt": 1883, "ws": 15675, "mgmt": 15672}}
AMQP_BASE = ["-confirm", "-outstanding", "1000", "-prefetch", "100", "-body", "random", "-durable",
             "-multiack", "1", "-queues", "1"]
MQTT_BASE = ["-window", "32", "-random-body"]


def sq_mqtt_window(tree):
    """StrangeQ's effective outbound QoS1 window. The driver never sets mqtt.prefetch, so it is the
    tree's default (config/config.go DefaultConfig MQTT.Prefetch). A tree without that key has the
    window hardcoded as mqtt/offline_replay.go offlineReplayBatch."""
    cfg = (tree / "config" / "config.go").read_text()
    m = re.search(r"MQTT: interfaces\.MQTTConfig\{[^}]*?\bPrefetch:\s*(\d+)", cfg, re.S)
    if m:
        return f"mqtt.prefetch {m.group(1)}"
    m = re.search(r"^const offlineReplayBatch = (\d+)", (tree / "mqtt" / "offline_replay.go").read_text(), re.M)
    return f"{m.group(1)} (no mqtt.prefetch key in this tree: offlineReplayBatch)" if m else "unknown"


def settings_note(sq_window):
    return (f"MQTT outbound QoS1 window: both brokers at their defaults (StrangeQ min({sq_window}, client "
            "receive-max); RabbitMQ mqtt.prefetch 10). AMQP prefetch 100 on both.")
RSS_NOISE_VAR = 0.06 ** 2  # per-instance variance of ln(RSS) when noise.json has none

# metric -> higher is better
HIGHER = {"e2e_rate": True, "publish_rate": True, "consume_rate": True, "p50_ms": False, "p99_ms": False,
          "p50_actual_ms": False, "p99_actual_ms": False, "rss_mib": False}
# kind -> (paired scored metrics, pooled-percentile scored metrics, reported only)
KIND_METRICS = {
    "sustained": (["e2e_rate"], [], ["publish_rate", "p50_ms", "p99_ms"]),
    "latency": (["p50_ms"], ["p99_ms"], ["e2e_rate", "p50_actual_ms", "p99_actual_ms"]),
    "backlog": (["publish_rate", "consume_rate"], [], []),
    "accumulate": ([], [], ["publish_rate"]),
}


@dataclass(frozen=True)
class Cell:
    name: str
    topology: str  # single | cluster
    proto: str  # amqp | mqtt | http | sse
    kind: str  # sustained | latency | backlog | accumulate
    size: int = 1024
    clients: int = 1  # AMQP consumers, MQTT/HTTP publishers
    rate: int = 0  # aggregate offered rate (0 = uncapped)
    n_screen: int = 0  # backlog N (SCREEN / CONFIRM+CERTIFY)
    n_certify: int = 0
    transport: str = "tcp"  # MQTT: tcp | ws
    subscribers: int = 1
    seconds: int = 0  # accumulate: publish duration
    scored: bool = True
    label: str = ""
    placement: str = ""  # cluster AMQP: "" or "local" = leader on the client's node 1 (both brokers), "remote" = node 3
    aa: str = ""  # A/A control: both sides run this broker kind
    producers: int = 1  # AMQP publishers (after the fields the catalogue passes positionally)
    procs: int = 1  # AMQP: K client processes, each on its own queue with its own lag bound (merge_bench_json)
    # SSE uncapped (main ruling 2026-12-02): QoS 0 loss the broker's own drop counter accounts for is RabbitMQ's
    # mailbox_soft_limit rule, which is spec: reported, not forfeited; any other loss still forfeits (gate)
    drop_rule: bool = False

    @property
    def lag_bound(self):
        """Calibration E4 (bench-v2-cal): a cluster AMQP queue is stationary inside the 4 s window
        only at 5,000 (at 20,000 and 80,000 RabbitMQ quorum's lag still grows 20-38% in the window
        and both brokers' rates fall with L). MQTT needs 20,000: 5,000 throttles StrangeQ 4pub by 14%."""
        if self.size > 1024:
            return 2000
        if self.topology == "cluster":
            # MQTT: at 3-5k/s a 20,000 bound is 4-7 s of backlog and never binds in the window
            # (bench-v2-screen1 lag growth 38-48%); 2,000 is about half a second, like 5,000 for AMQP.
            return 5000 if self.proto == "amqp" else 2000
        return 20000

    @property
    def group(self):
        """Single-node broker configuration a SCREEN group shares; cluster cells never share."""
        if self.topology == "cluster" or self.kind in ("backlog", "accumulate") or self.aa:
            return None
        return {"amqp": "amqp", "mqtt": "mqtt", "sse": "mqtt", "http": "http"}[self.proto]

    @property
    def features(self):
        return {"amqp": (), "mqtt": ("mqtt",), "sse": ("mqtt",), "http": ("mqtt", "http")}[self.proto]

    def kinds(self):
        """Broker kind of side a and side b."""
        return (self.aa, self.aa) if self.aa else ("sq", "rmq")

    def metrics(self):
        paired, pooled, reported = KIND_METRICS[self.kind]
        return paired, pooled, reported


def _t(size):
    return f"{size // 1024}k"


def build_cells():
    cells = []
    for topology, sizes in (("single", (1024, 65536)), ("cluster", (1024,))):
        for size in sizes:
            t = _t(size)
            for c in (1, 2, 4):
                cells.append(Cell(f"{topology}-amqp-1p{c}c-{t}", topology, "amqp", "sustained", size, c))
            if (topology, size) == ("single", 65536):
                # one 64 KiB publisher may be the client's ceiling (rca-single.md): broker-bound variants
                for p in (2, 4):
                    cells.append(Cell(f"single-amqp-{p}p{p}c-{t}", topology, "amqp", "sustained", size, p, producers=p))
            if topology == "single":
                # one perftest process tops out near 2 cores (bench-v2-screen1: 1p1c and the in-process
                # multi-publisher cells were client-bound?): K processes, one queue each
                cells.append(Cell(f"single-amqp-4x1p1c-{t}", topology, "amqp", "sustained", size, 1, procs=4))
            caps = {("single", 1024): (20000, 40000), ("single", 65536): (2000,), ("cluster", 1024): (5000,)}
            for rate in caps[(topology, size)]:
                cells.append(Cell(f"{topology}-amqp-1p1c-{t}-at{rate}", topology, "amqp", "latency", size, 1, rate))
            n = {("single", 1024): (300_000, 1_000_000), ("single", 65536): (30_000, 60_000),
                 ("cluster", 1024): (200_000, 200_000)}[(topology, size)]
            cells.append(Cell(f"{topology}-amqp-backlog-{t}", topology, "amqp", "backlog", size, 1,
                              n_screen=n[0], n_certify=n[1]))
    cells.append(Cell("single-amqp-accumulate-1k-at20000", "single", "amqp", "accumulate", 1024, 0, 20000,
                      seconds=60, label="publish-only at 20k/s for 60 s, no consumer; RSS at the end"))
    for transport in ("tcp", "ws"):
        tp = "" if transport == "tcp" else "-ws"
        for size in (1024, 65536):
            t = _t(size)
            caps = {1024: {1: 5000, 4: 10000}, 65536: {1: 500, 4: 1000}}[size]
            for pubs in (1, 4):
                cells.append(Cell(f"single-mqtt{tp}-{pubs}pub-{t}", "single", "mqtt", "sustained", size, pubs,
                                  transport=transport))
                cells.append(Cell(f"single-mqtt{tp}-{pubs}pub-{t}-at{caps[pubs]}", "single", "mqtt", "latency",
                                  size, pubs, caps[pubs], transport=transport))
    for where in ("local", "remote"):
        cells.append(Cell(f"cluster-amqp-1p1c-1k-leader-{where}", "cluster", "amqp", "sustained", 1024, 1,
                          placement=where, label=f"queue leader on the client's node {'1' if where == 'local' else '3 (client on node 1)'}"))
    cells.append(Cell("cluster-mqtt-1pub-1k", "cluster", "mqtt", "sustained", 1024, 1))
    cells.append(Cell("cluster-mqtt-4pub-1k", "cluster", "mqtt", "sustained", 1024, 4))
    # 64 KiB twins of the single-node 64k shapes: barrier versus quorum at large payloads
    for p in (1, 2, 4):
        cells.append(Cell(f"cluster-amqp-{p}p{p}c-64k", "cluster", "amqp", "sustained", 65536, p, producers=p))
    cells.append(Cell("cluster-mqtt-1pub-64k", "cluster", "mqtt", "sustained", 65536, 1))
    # cap = half the slower broker's capacity (bench-v2-screen1: StrangeQ 3.0k/s, RabbitMQ 4.8k/s)
    cells.append(Cell("cluster-mqtt-1pub-1k-at1500", "cluster", "mqtt", "latency", 1024, 1, 1500))
    http_label = "RabbitMQ comparator: management API POST /api/exchanges/%2F/amq.topic/publish"
    cells.append(Cell("single-http-32conn-1k", "single", "http", "sustained", 1024, 1, label=http_label))
    cells.append(Cell("single-http-1k-at2000", "single", "http", "latency", 1024, 1, 2000, label=http_label))
    sse_label = "RabbitMQ reference: Web-MQTT QoS0 subscribe (closest browser push); loss fails the cell"
    cells.append(Cell("single-sse-16sub-1k", "single", "sse", "sustained", 1024, 1, subscribers=16, drop_rule=True,
                      label="RabbitMQ reference: Web-MQTT QoS0 subscribe; scored on delivered goodput; loss the QoS 0 "
                            "drop counter accounts for (RabbitMQ's mailbox_soft_limit rule) is reported, other loss fails"))
    cells.append(Cell(f"single-sse-16sub-1k-at{SSE_16SUB_LOSSLESS}", "single", "sse", "latency", 1024, 1,
                      SSE_16SUB_LOSSLESS, subscribers=16, label=sse_label + "; capped at RabbitMQ's lossless maximum"))
    cells.append(Cell("single-sse-1sub-1k-at2000", "single", "sse", "latency", 1024, 1, 2000, label=sse_label))
    return cells


AA_CELL = Cell("aa-single-amqp-1p1c-1k", "single", "amqp", "sustained", 1024, 1, scored=False, aa="sq",
               label="A/A control: StrangeQ vs StrangeQ; must not be WIN or LOSS")


DEEP_BACKLOG = Cell("single-amqp-deep-backlog-4m", "single", "amqp", "backlog", 1024, 1, n_screen=4_000_000,
                    n_certify=4_000_000, scored=False, label="gate: 4M x 1 KiB, no consumer, then drain")


def select_cells(pattern):
    rx = re.compile(pattern)
    return [c for c in build_cells() if rx.search(c.name)]


def tier_cells(cmd, pattern):
    """The cells a tier runs. CERTIFY and a full SCREEN (no --cells) add the A/A control, so every
    full-matrix run can be voided by an order or idle bias. A SCREEN split into several runs into
    one --out selects it with a pattern that matches its whole name (e.g. '^aa-.*')."""
    cells = select_cells(pattern)
    if cmd == "certify" or (cmd == "screen" and (pattern == "." or re.fullmatch(pattern, AA_CELL.name))):
        cells = cells + [AA_CELL]
    return cells


# ---------------------------------------------------------------- client commands

def perftest_args(cell, url, queue, n=0, warmup=WARMUP_S, window=WINDOW_S, lag=None):
    args = ["-url", url, *AMQP_BASE, "-producers", str(cell.producers), "-size", str(cell.size), "-queue", queue,
            "-delete-queues",
            "-stall-timeout", f"{STALL_S}s"]
    if cell.topology == "cluster":
        args += ["-queue-type", "quorum"]
    if cell.kind == "backlog":
        cap = backlog_cap_s(n)
        return args + ["-consumers", str(cell.clients), "-prefill", str(n), "-prefill-pause", f"{PREFILL_PAUSE_S}s",
                       "-duration", f"{cap}s"]
    if cell.kind == "accumulate":
        return args + ["-role", "producer", "-rate", str(cell.rate), "-warmup", "0s", "-duration", f"{cell.seconds}s"]
    args += ["-consumers", str(cell.clients), "-warmup", f"{warmup}s", "-duration", f"{window}s",
             "-drain-timeout", f"{DRAIN_CAP_S}s", "-max-lag", str(cell.lag_bound if lag is None else lag)]
    if cell.rate:
        args += ["-rate", str(cell.rate)]  # one producer: per-producer rate == aggregate
    return args


def mqtt_args(cell, kind, ports, warmup=WARMUP_S, window=WINDOW_S, lag=None):
    """ports: the ports the client dials on 127.0.0.1 (mqtt, ws, mgmt): the broker's forwarded host
    ports, or INNER_PORTS for a client in its network namespace. Every flag is the same for both brokers
    except where the protocol under test has no equivalent (HTTP API, SSE vs Web-MQTT QoS0)."""
    host = "127.0.0.1"
    args = [*MQTT_BASE, "-warmup", f"{warmup}s", "-duration", f"{window}s", "-size", str(cell.size),
            "-publishers", str(cell.clients), "-rate", str(cell.rate), "-max-lag",
            str(cell.lag_bound if lag is None else lag), "-stall-timeout", f"{STALL_S}s",
            "-drain-timeout", f"{DRAIN_CAP_S}s", "-subscribers", str(cell.subscribers)]
    mqtt_ep, ws_ep = f"{host}:{ports['mqtt']}", f"{host}:{ports['ws']}"
    if cell.proto == "mqtt":
        if cell.transport == "ws":
            return args + ["-endpoint", ws_ep, "-transport", "ws", "-ws-path", "/mqtt"]
        return args + ["-endpoint", mqtt_ep]
    if cell.proto == "http":
        http_ep = ws_ep if kind == "sq" else f"{host}:{ports['mgmt']}"
        api = "strangeq" if kind == "sq" else "rabbitmq-mgmt"
        return args + ["-endpoint", mqtt_ep, "-pub-transport", "http", "-pub-endpoint", http_ep, "-http-api", api]
    if cell.proto == "sse":
        if kind == "sq":
            return args + ["-endpoint", mqtt_ep, "-sub-transport", "sse", "-sub-endpoint", ws_ep]
        return args + ["-endpoint", mqtt_ep, "-sub-transport", "ws", "-sub-endpoint", ws_ep, "-ws-path", "/mqtt",
                       "-sub-qos", "0"]
    raise ValueError(cell.proto)


# StrangeQ hashes a queue name to one of 32 shards; rca-cluster.md section 3 ranks these two on the
# 3-node bench cluster: "perf-test" -> shard 21, leader node 3; "perf-test-l1" -> shard 11, leader node 1.
QUEUE_LEADER_REMOTE, QUEUE_LEADER_LOCAL = "perf-test", "perf-test-l1"


def segment_queue(cell, seq):
    """A fresh queue per segment on a single node. Cluster AMQP cells use fixed names whose StrangeQ
    leader is known, so placement does not change between segments (the segment deletes it). Every
    cluster AMQP cell but leader-remote is leader-local on both brokers: RabbitMQ's client-local
    default (the client and the predeclare go through node 1) and StrangeQ's node-1-led name."""
    if cell.topology == "cluster" and cell.proto == "amqp":
        return QUEUE_LEADER_REMOTE if cell.placement == "remote" else QUEUE_LEADER_LOCAL
    return f"bm-{re.sub(r'[^a-z0-9-]', '', cell.name)}-{seq}"


def client_queues(cell, queue):
    """One queue per client process: the segment's queue, or queue-1..queue-K for a K-process cell."""
    return [queue] if cell.procs == 1 else [f"{queue}-{i}" for i in range(1, cell.procs + 1)]


def backlog_cap_s(n):
    return 60 + n // 5000


def hard_timeout_s(cell, n=0, warmup=WARMUP_S, window=WINDOW_S):
    if cell.kind == "backlog":
        return 2 * backlog_cap_s(n) + PREFILL_PAUSE_S + 30
    if cell.kind == "accumulate":
        return cell.seconds + DRAIN_CAP_S + 30
    return warmup + window + DRAIN_CAP_S + 30


# ---------------------------------------------------------------- client output

_PROGRESS = re.compile(r"^\[(\d+)s\]\s+sent: (\d+)/s\s+recv: (\d+)/s")


def parse_bench_json(text):
    for line in reversed(text.splitlines()):
        if line.startswith("BENCH_JSON "):
            return json.loads(line[len("BENCH_JSON "):])
    return None


def _sum_series(lists):
    out = [0] * max((len(x) for x in lists), default=0)
    for x in lists:
        for i, v in enumerate(x):
            out[i] += v
    return out


def merge_bench_json(jsons):
    """One BENCH_JSON from the K processes of a multi-process segment (Cell.procs), or None if any
    process printed none. Counts, series, histograms and client CPU are summed; the window is the
    shortest measured one; lag.max is the worst process (each has its own bound) while the lag at the
    window edges is summed, like the confirmed count lag growth divides it by; stalled if any process
    stalled, drained if every one did; fail reasons keep their process index."""
    if len(jsons) == 1:
        return jsons[0]
    if any(j is None for j in jsons):
        return None
    first = jsons[0]
    out = {k: first[k] for k in ("schema", "tool", "mode", "warmup_ns", "window_ns") if k in first}
    out["measured_ns"] = min(j["measured_ns"] for j in jsons)
    for part in ("window", "total"):
        keys = {k for j in jsons for k in (j.get(part) or {})}
        out[part] = {k: sum((j.get(part) or {}).get(k, 0) for j in jsons) for k in keys}
    keys = {k for j in jsons for k in (j.get("series") or {})}
    out["series"] = {k: _sum_series([(j.get("series") or {}).get(k) or [] for j in jsons]) for k in keys}
    lags = [j.get("lag") or {} for j in jsons]
    out["lag"] = {"bound": max(x.get("bound", 0) for x in lags), "max": max(x.get("max", 0) for x in lags),
                  "at_window_start": sum(x.get("at_window_start", 0) for x in lags),
                  "at_window_end": sum(x.get("at_window_end", 0) for x in lags)}
    for k in ("lat_sched_us", "lat_actual_us"):
        out[k] = bs.merge_hist([j.get(k) or [] for j in jsons])
    out["drained"] = all(j.get("drained") for j in jsons)
    out["drain_ns"] = max(j.get("drain_ns", 0) for j in jsons)
    out["client_cpu_s"] = sum(j.get("client_cpu_s", 0) for j in jsons)
    out["stalled"] = any(j.get("stalled") for j in jsons)
    out["fail"] = [f"proc {i}: {r}" for i, j in enumerate(jsons, 1) for r in j.get("fail") or []]
    return out


def hist_ms(hist, pct):
    v = bs.percentile(bs.merge_hist([hist or []]), pct)
    return v / 1000 if v is not None else None


def segment_metrics(cell, js):
    """Scored and reported values of one segment from the client's BENCH_JSON."""
    if cell.kind == "backlog":
        b, n = js["backlog"], js["backlog"]["n"]
        return {"publish_rate": 0.9 * n / (b["publish_ns"] / 1e9) if b["publish_ns"] else None,
                "consume_rate": 0.9 * n / (b["consume_ns"] / 1e9) if b["consume_ns"] else None}
    secs = js["measured_ns"] / 1e9
    w = js["window"]
    out = {"publish_rate": w["confirmed"] / secs if secs else None}
    if cell.kind == "accumulate":
        return out
    out["e2e_rate"] = w["consumed"] / secs if secs else None
    sched, actual = js.get("lat_sched_us"), js.get("lat_actual_us")
    out["p50_ms"], out["p99_ms"] = hist_ms(sched, 50), hist_ms(sched, 99)
    out["p50_actual_ms"], out["p99_actual_ms"] = hist_ms(actual, 50), hist_ms(actual, 99)
    return out


def gate(cell, exit_code, js, killed=None, dropped=None):
    """(reasons, decisive). A reason fails the segment: its block is rerun once on fresh brokers.
    A decisive reason is a property of the broker on this workload (cannot keep up, lost
    at-most-once messages, wedged on a backlog): no rerun, the broker forfeits the cell.
    dropped: on a drop_rule cell, the broker's QoS 0 drop counter over the segment; loss it
    accounts for in full is the spec's drop rule and does not forfeit (drop_rule_loss)."""
    reasons, decisive = [], []
    if killed:
        (decisive if cell.kind in ("backlog", "accumulate") else reasons).append(f"driver killed client: {killed}")
    if js is None:  # a killed wedge on a backlog is decided: the broker forfeits, no rerun
        return (reasons if decisive else reasons + [f"exit {exit_code}, no BENCH_JSON"]), decisive
    if js.get("stalled"):
        target = decisive if cell.kind in ("backlog", "accumulate") else reasons
        target.append("stalled (wedged)" if cell.kind in ("backlog", "accumulate") else "stalled")
    for r in js.get("fail") or []:
        if r not in reasons and not js.get("stalled"):
            reasons.append(r)
    if exit_code not in (0, None) and not reasons and not decisive:
        reasons.append(f"exit {exit_code}")
    loss = (js.get("loss") or {}).get("fraction")
    if loss and drop_rule_loss(cell, js, dropped) is None:
        decisive.append(f"loss {loss:.4%}" + (f" ({lost_count(js)} lost, QoS 0 drop counter +{dropped})"
                                              if cell.drop_rule else ""))
    if cell.rate and cell.kind in ("latency", "accumulate") and not js.get("stalled"):
        if not bs.keeps_up(js["window"]["confirmed"], js["measured_ns"], cell.rate):
            decisive.append(f"below 99% of offered {cell.rate}/s")
    return reasons, decisive


def lost_count(js):
    loss = js.get("loss") or {}
    return (loss.get("expected") or 0) - (loss.get("received_unique") or 0)


def drop_delta(before, after):
    """QoS 0 drops over a segment from the counter scraped before and after it; None if either is missing."""
    return None if before is None or after is None else round(after - before)


def drop_rule_loss(cell, js, dropped):
    """{lost, dropped, fraction} when every lost message is one the broker counted as a QoS 0 drop
    (RabbitMQ: messages_dead_lettered maxlen of rabbit_mqtt_qos0_queue; StrangeQ: mqtt_live_dropped):
    the at-most-once drop rule both brokers implement. None otherwise: no loss, not a drop_rule cell,
    no counter, or loss the counter does not explain (that loss forfeits)."""
    lost = lost_count(js) if js else 0
    if not cell.drop_rule or lost <= 0 or dropped is None or lost > dropped:
        return None
    return {"lost": lost, "dropped": dropped, "fraction": js["loss"]["fraction"]}


def segment_bytes(cell, js):
    """Bytes the segment wrote to the broker: confirmed messages (backlog: N) times the body size."""
    if not js:
        return 0
    if cell.kind == "backlog":
        n = (js.get("backlog") or {}).get("n")
    else:
        n = (js.get("total") or js.get("window") or {}).get("confirmed")
    return (n or 0) * cell.size


def cooldown_s(nbytes, per_gib=COOL_S_PER_GIB):
    """Idle gap after a segment that wrote nbytes, so the host's write throttle recovers."""
    gib = nbytes / 2 ** 30
    return 0.0 if gib < COOL_MIN_GIB else min(COOL_CAP_S, gib * per_gib)


def parse_iostat(text):
    """MB/s samples of `iostat -d -w 1` output, without the first line (an average since boot)."""
    rows = re.findall(r"^\s*[\d.]+\s+\d+\s+([\d.]+)\s*$", text, re.M)
    return [float(x) for x in rows[1:]]


class DiskSampler:
    """Host disk write MB/s while a segment runs: one `iostat -d -w 1` child, stopped by its own handle."""

    def __init__(self):
        self.out = []
        try:
            self.proc = subprocess.Popen(["iostat", "-d", "-w", "1"], stdout=subprocess.PIPE, text=True)
        except OSError:
            self.proc = None
            return
        self.thread = threading.Thread(target=lambda: self.out.extend(self.proc.stdout), daemon=True)
        self.thread.start()

    def stop(self):
        """Mean MB/s over the samples, None when iostat is missing or gave none."""
        if self.proc is None:
            return None
        self.proc.terminate()
        self.proc.wait()
        self.thread.join(2)
        samples = parse_iostat("".join(self.out))
        return round(sum(samples) / len(samples), 1) if samples else None


def flush_ms(row):
    """Flush latency (ms) of the VM disk that took the most writes in a segment; None without the probe."""
    disks = ((row.get("vm") or {}).get("disks") or {}).values()
    best = max(disks, key=lambda d: d["w_mbps"], default=None)
    return best["flush_await_ms"] if best else None


def device_bytes(row):
    """Bytes a segment put on the VM's disks (probe), or None."""
    vm = row.get("vm") or {}
    if not vm.get("disks"):
        return None
    return sum(d["w_mbps"] for d in vm["disks"].values()) * MIB * vm["secs"]


def sync_slow(rows):
    """{seq: note} of valid segments whose VM-disk flush latency was above FLUSH_FRAC of the side's median
    while their msg/s was below RATE_FRAC of the side's median: the disk's sync latency moved, measured."""
    out = {}
    for side in ("a", "b"):
        segs = [r for r in rows if r.get("row") == "segment" and r["valid"] and r["side"] == side and flush_ms(r)]
        metric = next((m for m in RATE_METRICS if segs and segs[0]["metrics"].get(m)), None)
        if len(segs) < 3 or metric is None:
            continue
        med = lambda v: sorted(v)[len(v) // 2]
        f0, r0 = med([flush_ms(r) for r in segs]), med([r["metrics"].get(metric) or 0 for r in segs])
        for r in segs:
            if flush_ms(r) > FLUSH_FRAC * f0 and (r["metrics"].get(metric) or 0) < RATE_FRAC * r0:
                out[r["seq"]] = f"{flush_ms(r):.2f} ms vs median {f0:.2f}"
    return out


def host_noise(rows):
    """{seq: {command: cores}} of segments in which foreign macOS processes used HOST_NOISE_CORES or more."""
    out = {}
    for r in rows:
        top = (r.get("host_cpu") or {}).get("top") or {}
        foreign = {k: v for k, v in top.items() if not k.startswith(HOST_OWN)}
        if r.get("row") == "segment" and sum(foreign.values()) >= HOST_NOISE_CORES:
            out[r["seq"]] = {k: v for k, v in foreign.items() if v >= 0.1}
    return out


PROBE_SCRIPT = r"""while :; do
echo "T $(date +%s.%N)"
cat /proc/diskstats
grep -E '^(Dirty|Writeback|MemFree|Cached):' /proc/meminfo
grep -E '^cpu' /proc/stat
for f in io cpu memory; do sed "s/^/P $f /" /proc/pressure/$f 2>/dev/null; done
for d in /sys/fs/cgroup/docker/*/; do
  echo "C $d"; grep -E '^(usage_usec|user_usec|system_usec|nr_throttled|throttled_usec) ' $d/cpu.stat; sed 's/^/IO /' $d/io.stat
done
sleep 0.5
done"""
DISK_FIELDS = ("r_ios", "r_merges", "r_sectors", "r_ms", "w_ios", "w_merges", "w_sectors", "w_ms", "in_flight",
               "io_ms", "weighted_ms", "d_ios", "d_merges", "d_sectors", "d_ms", "f_ios", "f_ms")
CPU_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")


def parse_probe_sample(lines):
    """One sample of PROBE_SCRIPT: {disks: {dev: {field: n}}, mem: {name: kB}, cpu: {cpuN|cpu: {field: ticks}},
    psi: {resource: some total usec}, cg: {container id: {usage_usec.., wbytes, wios}}}."""
    out = {"disks": {}, "mem": {}, "cpu": {}, "psi": {}, "cg": {}}
    cg = None
    for line in lines:
        f = line.split()
        if not f:
            continue
        if f[0] == "T":
            out["t_vm"] = float(f[1])
        elif f[0] == "C":
            cg = out["cg"].setdefault(f[1].rstrip("/").rsplit("/", 1)[-1], {"wbytes": 0, "wios": 0})
        elif f[0] == "IO" and cg is not None:
            kv = dict(x.split("=", 1) for x in f[2:] if "=" in x)
            cg["wbytes"] += int(kv.get("wbytes", 0))
            cg["wios"] += int(kv.get("wios", 0))
        elif f[0] == "P" and f[2] == "some":
            out["psi"][f[1]] = int(f[-1].split("=")[1])
        elif f[0].endswith(":") and len(f) >= 2 and f[1].isdigit():
            out["mem"][f[0][:-1]] = int(f[1])
        elif f[0].startswith("cpu") and len(f) > 8:
            out["cpu"][f[0]] = dict(zip(CPU_FIELDS, map(int, f[1:9])))
        elif f[0].endswith("_usec") or f[0] == "nr_throttled":
            if cg is not None:
                cg[f[0]] = int(f[1])
        elif len(f) >= 14 and f[0].isdigit() and f[1].isdigit() and re.fullmatch(r"(vd|sd|nvme\dn\d|xvd)[a-z]*", f[2]):
            vals = list(map(int, f[3:3 + len(DISK_FIELDS)]))
            out["disks"][f[2]] = dict(zip(DISK_FIELDS, vals + [0] * (len(DISK_FIELDS) - len(vals))))
    return out


def probe_window(samples, names=None):
    """What the VM did between the first and the last of `samples` ([(host time, parsed sample)]):
    per whole-disk write MB/s (mean and the 0.5 s peak), write and flush counts and their mean
    latency, queue depth (aveq) and utilisation; Dirty/Writeback pages; VM CPU split with steal and
    the busiest and idlest vCPU; pressure stall time; per-container cores and written MB.
    names: {container id: name}."""
    if len(samples) < 2:
        return None
    (t0, a), (t1, b) = samples[0], samples[-1]
    dt = t1 - t0
    out = {"secs": round(dt, 2), "disks": {}}
    for dev, y in b["disks"].items():
        x = a["disks"].get(dev)
        if not x:
            continue
        d = {k: y[k] - x[k] for k in DISK_FIELDS if k != "in_flight"}
        if not d["w_sectors"] and not d["f_ios"]:
            continue
        peaks = [(s2["disks"][dev]["w_sectors"] - s1["disks"][dev]["w_sectors"]) * 512 / MIB / (u2 - u1)
                 for (u1, s1), (u2, s2) in zip(samples, samples[1:]) if dev in s1["disks"] and dev in s2["disks"] and u2 > u1]
        out["disks"][dev] = {
            "w_mbps": round(d["w_sectors"] * 512 / MIB / dt, 1), "w_mbps_peak": round(max(peaks), 1) if peaks else None,
            "w_iops": round(d["w_ios"] / dt), "w_kib_per_io": round(d["w_sectors"] / 2 / d["w_ios"], 1) if d["w_ios"] else None,
            "w_await_ms": round(d["w_ms"] / d["w_ios"], 3) if d["w_ios"] else None,
            "flush_per_s": round(d["f_ios"] / dt), "flush_await_ms": round(d["f_ms"] / d["f_ios"], 3) if d["f_ios"] else None,
            "aveq": round(d["weighted_ms"] / (dt * 1000), 2), "util": round(d["io_ms"] / (dt * 1000), 3),
            "r_mbps": round(d["r_sectors"] * 512 / MIB / dt, 1)}
    for k in ("Dirty", "Writeback"):
        v = [s["mem"].get(k, 0) / 1024 for _, s in samples]
        out[f"{k.lower()}_mib"] = {"start": round(v[0], 1), "max": round(max(v), 1), "end": round(v[-1], 1)}
    out["cached_mib"] = {"start": round(a["mem"].get("Cached", 0) / 1024), "end": round(b["mem"].get("Cached", 0) / 1024)}
    out["memfree_mib"] = {"start": round(a["mem"].get("MemFree", 0) / 1024), "end": round(b["mem"].get("MemFree", 0) / 1024)}
    per_cpu = {}
    for name, y in b["cpu"].items():
        x = a["cpu"].get(name)
        if not x:
            continue
        d = {k: y[k] - x[k] for k in CPU_FIELDS}
        total = sum(d.values()) or 1
        share = {k: round(d[k] / total, 3) for k in ("user", "system", "iowait", "steal", "idle")}
        if name == "cpu":
            out["vm_cpu"] = dict(share, cores_busy=round((total - d["idle"] - d["iowait"]) / 100 / dt, 2))
        else:
            per_cpu[name] = share
    if per_cpu:
        out["vcpu_busy"] = [round(1 - per_cpu[f"cpu{i}"]["idle"] - per_cpu[f"cpu{i}"]["iowait"], 2)
                            for i in range(len(per_cpu)) if f"cpu{i}" in per_cpu]
        out["vcpu_steal_max"] = max(v["steal"] for v in per_cpu.values())
    out["psi_some_ms_per_s"] = {k: round((b["psi"][k] - a["psi"].get(k, 0)) / 1000 / dt, 1) for k in b["psi"]}
    out["containers"] = {}
    for cid in {c for _, smp in samples for c in smp["cg"]}:
        if names is not None and cid not in names:
            continue
        # a client container lives only inside the window: its own first and last sample
        seen = [(u, smp["cg"][cid]) for u, smp in samples if "usage_usec" in smp["cg"].get(cid, {})]
        if len(seen) < 2:
            continue
        (u0, x), (u1, y) = seen[0], seen[-1]
        out["containers"][(names or {}).get(cid, cid[:12])] = {
            "cores": round((y["usage_usec"] - x["usage_usec"]) / 1e6 / (u1 - u0), 2),
            "sys_cores": round((y.get("system_usec", 0) - x.get("system_usec", 0)) / 1e6 / (u1 - u0), 2),
            "throttled_ms": round((y.get("throttled_usec", 0) - x.get("throttled_usec", 0)) / 1000),
            "w_mib": round((y["wbytes"] - x["wbytes"]) / MIB, 1), "w_ios": y["wios"] - x["wios"]}
    return out


class VmProbe:
    """A sidecar container that prints the VM's /proc/diskstats, /proc/meminfo, /proc/stat, pressure
    stall files and every Docker container's cgroup cpu.stat and io.stat twice a second. The brokers'
    volumes live on a VM disk the macOS host's iostat does not attribute, and the VM's writeback, flush
    latency and vCPU steal are invisible from the host: this is where a "slow disk" would show."""

    def __init__(self, work):
        self.name = f"{PREFIX}probe"
        self.samples, self.lock = [], threading.Lock()
        script = work / "probe.sh"
        script.write_text(PROBE_SCRIPT)
        self.proc = subprocess.Popen(
            ["docker", "run", "--rm", "--name", self.name, "--platform", "linux/arm64", "--cgroupns", "host",
             "--network", "none", "--memory", "64m", "--cpuset-cpus", "11", "-v", "/sys/fs/cgroup:/sys/fs/cgroup:ro",
             "-v", f"{script}:/probe.sh:ro", "--entrypoint", "sh", IMAGE, "/probe.sh"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        cur = []
        for line in self.proc.stdout:
            if line.startswith("T ") and cur:
                with self.lock:
                    self.samples.append((time.time(), parse_probe_sample(cur)))
                    del self.samples[:-2400]  # 20 min
                cur = []
            cur.append(line)

    def window(self, t0, t1, names=None):
        with self.lock:
            picked = [x for x in self.samples if t0 - 0.3 <= x[0] <= t1 + 0.3]
        return probe_window(picked, names)

    def stop(self):
        sh("docker", "rm", "-f", self.name)
        self.proc.wait()


def parse_top(text):
    """Samples of macOS `top -l 0`: [{user, sys, idle (percent of all cores), procs: [(command, %cpu)]}]."""
    out = []
    for block in re.split(r"(?m)^Processes: ", text)[1:]:
        m = re.search(r"CPU usage: ([\d.]+)% user, ([\d.]+)% sys, ([\d.]+)% idle", block)
        if not m:
            continue
        procs = []
        for line in block.split("COMMAND", 1)[-1].splitlines()[1:]:
            pm = re.match(r"^(.*?)\s+([\d.]+)\s*$", line)
            if pm:
                procs.append((pm.group(1).strip(), float(pm.group(2))))
        out.append({"user": float(m.group(1)), "sys": float(m.group(2)), "idle": float(m.group(3)), "procs": procs})
    return out


class HostSampler:
    """macOS host CPU while a segment runs: `top -l 0 -s 1`. The VM's 12 vCPUs are host threads on 6
    performance and 6 efficiency cores, shared with everything else the host runs."""

    def __init__(self):
        self.out = []
        try:
            self.proc = subprocess.Popen(["top", "-l", "0", "-s", "1", "-n", "6", "-o", "cpu", "-stats", "command,cpu"],
                                         stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        except OSError:
            self.proc = None
            return
        self.thread = threading.Thread(target=lambda: self.out.extend(self.proc.stdout), daemon=True)
        self.thread.start()

    def stop(self, ncpu):
        """{busy_cores, top: {command: cores}} over the samples after the first (top's first has no CPU deltas)."""
        if self.proc is None:
            return None
        self.proc.terminate()
        self.proc.wait()
        self.thread.join(2)
        samples = parse_top("".join(self.out))[1:]
        if not samples:
            return None
        procs = {}
        for s in samples:
            for name, pct in s["procs"]:
                procs[name] = procs.get(name, 0) + pct / 100 / len(samples)
        top = dict(sorted(((k, round(v, 2)) for k, v in procs.items()), key=lambda kv: -kv[1])[:6])
        return {"busy_cores": round(sum(100 - s["idle"] for s in samples) / len(samples) / 100 * ncpu, 2),
                "sys_cores": round(sum(s["sys"] for s in samples) / len(samples) / 100 * ncpu, 2), "top": top}


def segment_flags(cell, js, warmup=WARMUP_S, window=WINDOW_S):
    """Validity warnings that do not fail a segment: backlog growth and warm-up bias."""
    if not js or cell.kind not in ("sustained", "latency"):
        return {}
    lag, w = js.get("lag") or {}, js["window"]
    growth = bs.lag_growth(lag.get("at_window_start", 0), lag.get("at_window_end", 0), w.get("confirmed"))
    gap = bs.warmup_gap((js.get("series") or {}).get("recv") or [], warmup, window)
    return {"lag_growth": growth, "warmup_gap": gap}


# ---------------------------------------------------------------- docker plumbing

def sh(*args, check=False, timeout=300, **kw):
    r = subprocess.run([str(a) for a in args], capture_output=True, text=True, timeout=timeout, **kw)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(map(str, args))}: exit {r.returncode}: {r.stderr.strip()[-500:]}")
    return r


def container_args(cpuset, volume, mount, ports=(), netns=None):
    args = ["--platform", "linux/arm64", "--cpuset-cpus", cpuset, "--memory", MEM_LIMIT, "--memory-swap", MEM_LIMIT,
            "-v", f"{volume}:{mount}"]
    if netns:
        args += ["--network", f"container:{netns}"]
    for host, inner in ports:
        args += ["-p", f"127.0.0.1:{host}:{inner}"]
    return args


def cpuset_cores(cpusets):
    """Number of CPUs in a list of docker cpuset strings ("0-2", "4,6")."""
    n = 0
    for part in ",".join(cpusets).split(","):
        lo, _, hi = part.partition("-")
        n += int(hi or lo) - int(lo) + 1
    return n


def wait_for(predicate, timeout, what):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except OSError:
            pass
        time.sleep(0.25)
    raise RuntimeError(f"timed out waiting for {what}")


def http_get(port, path, timeout=2):
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=timeout) as r:
        return r.status, r.read().decode(errors="replace")


def tcp_open(port):
    with socket.create_connection(("127.0.0.1", port), timeout=1):
        return True


PROC_MEM = ("for d in /proc/[0-9]*; do case \"$(cat $d/comm 2>/dev/null)\" in amqp-server|beam.smp) "
            "grep -E '^(VmRSS|VmHWM):' $d/status;; esac; done; grep usage_usec /sys/fs/cgroup/cpu.stat")


def parse_proc_mem(text):
    """VmRSS, VmHWM (KiB, summed over the broker processes) and cgroup usage_usec."""
    rss = sum(int(k) for k in re.findall(r"^VmRSS:\s+(\d+) kB", text, re.M))
    hwm = sum(int(k) for k in re.findall(r"^VmHWM:\s+(\d+) kB", text, re.M))
    cpu = re.search(r"^usage_usec (\d+)", text, re.M)
    return {"rss_kib": rss or None, "hwm_kib": hwm or None, "usage_usec": int(cpu.group(1)) if cpu else None}


def parse_sq_metrics(text):
    """heap-in-use, RSS and ready count from StrangeQ /metrics. amqp_memory_heap_bytes and the queue
    gauges are refreshed by a 60 s ticker (server/system_metrics.go), so heap prefers the live Go
    collector gauge and ready is informational only."""
    def one(name):
        m = re.search(rf"^{name}(?:{{[^}}]*}})? (\S+)$", text, re.M)
        return float(m.group(1)) if m else None
    ready = [float(v) for v in re.findall(r"^amqp_queue_messages_ready\{[^}]*\} (\S+)$", text, re.M)]
    alarms = re.findall(r'^amqp_resource_alarm_active\{resource="(\w+)"\} 1', text, re.M)
    heap = one("go_memstats_heap_inuse_bytes")
    return {"groups_led": one("amqp_cluster_raft_groups_led"), "heap_inuse_bytes": heap if heap is not None else one("amqp_memory_heap_bytes"), "rss_bytes": one("process_resident_memory_bytes"),
            "ready": sum(ready) if ready else 0, "alarms": alarms, "qos0_dropped": one("amqp_mqtt_live_dropped_total")}


def parse_rmq_metrics(text):
    """RSS, Erlang allocated memory, ready count and alarms from rabbitmq_prometheus (aggregated)."""
    def one(name):
        m = re.search(rf"^{name}(?:{{[^}}]*}})? (\S+)$", text, re.M)
        return float(m.group(1)) if m else None
    ready = [float(v) for v in re.findall(r"^rabbitmq_queue_messages_ready(?:\{[^}]*\})? (\S+)$", text, re.M)]
    alarms = [n for n in ("memory_used_watermark", "free_disk_space_watermark", "file_descriptor_limit")
              if one(f"rabbitmq_alarms_{n}") == 1]
    # rabbit_mqtt_qos0_queue counts each message it drops as dead-lettered (maxlen, strategy disabled)
    dropped = [float(v) for v in re.findall(r'^rabbitmq_global_messages_dead_lettered_maxlen_total\{[^}]*'
                                            r'queue_type="rabbit_mqtt_qos0_queue"[^}]*\} (\S+)$', text, re.M)]
    return {"rss_bytes": one("rabbitmq_process_resident_memory_bytes"),
            "erlang_total_bytes": one("erlang_vm_memory_bytes_total"), "ready": sum(ready) if ready else 0,
            "alarms": alarms, "qos0_dropped": sum(dropped) if dropped else None}


def sum_known(values):
    """Sum of the values that are not None; None when every one is (the broker does not export it)."""
    known = [v for v in values if v is not None]
    return sum(known) if known else None


def rabbitmqctl(name, *args, tool="rabbitmqctl"):
    """Runs a RabbitMQ CLI as the rabbitmq user: as root it would create a root-owned
    ~/.erlang.cookie in /var/lib/rabbitmq before the broker does, and the broker then
    fails with eacces reading it."""
    return ["docker", "exec", "-u", "rabbitmq", name, tool, *args]


def rmq_nodes():
    return [f"rabbit{i}@localhost" for i in (1, 2, 3)]


# ---------------------------------------------------------------- broker configs

def sq_config(durability, amqp_port, telemetry_port, cluster, mqtt=False, node=1):
    cfg = {"network": {"address": f"0.0.0.0:{amqp_port}"},
           "storage": {"path": "/data", "durability": durability},
           "telemetry": {"enabled": True, "address": "0.0.0.0", "port": telemetry_port},
           "resourcealarms": {"enabled": True, "memoryhighwatermark": WATERMARK, "hysteresis": 0,
                              "checkintervalms": 1000},
           "cluster": cluster}
    if mqtt:
        cfg["security"] = {"authenticationenabled": True, "authenticationfilepath": "/auth.json"}
        cfg["mqtt"] = {"enabled": True, "address": f"0.0.0.0:{1882 + node}", "wsenabled": True,
                       "wsaddress": f"0.0.0.0:{8082 + node}"}
        cfg["management"] = {"enabled": True, "address": "0.0.0.0", "port": 15671 + node}
    return json.dumps(cfg, indent=2)  # YAML is a JSON superset


def sq_cluster_section(node, nodes=3):
    return {"id": "bm", "node_id": node, "peer_address": f"127.0.0.1:{7000 + node}",
            "seeds": [f"{i}@127.0.0.1:{7000 + i}" for i in range(1, nodes + 1)],
            "token_file": "/token", "allow_loopback_plaintext": True}


def rmq_config(amqp_port, mqtt=False, cluster_nodes=(), node=1, http=False):
    lines = [f"listeners.tcp.default = {amqp_port}", f"vm_memory_high_watermark.absolute = {RMQ_WATERMARK}",
             f"prometheus.tcp.port = {15691 + node}"]
    if mqtt:
        lines += [f"mqtt.listeners.tcp.default = {1882 + node}", "mqtt.allow_anonymous = false",
                  f"web_mqtt.tcp.port = {15674 + node}", "web_mqtt.ws_path = /mqtt",
                  "load_definitions = /etc/rabbitmq/bm-definitions.json"]
        if cluster_nodes:
            lines.append("mqtt.durable_queue_type = quorum")
    if http:
        lines.append(f"management.tcp.port = {15671 + node}")
    if cluster_nodes:
        lines.append("cluster_formation.peer_discovery_backend = classic_config")
        lines += [f"cluster_formation.classic_config.nodes.{i} = {n}" for i, n in enumerate(cluster_nodes, 1)]
    return "\n".join(lines) + "\n"


RMQ_HASHING = "rabbit_password_hashing_sha256"


def password_hash(password, salt=None):
    """RabbitMQ's default stored form: base64(4-byte salt ++ SHA-256(salt ++ password)). One hash,
    used for the bench user on both brokers."""
    salt = os.urandom(4) if salt is None else salt
    return base64.b64encode(salt + hashlib.sha256(salt + password.encode()).digest()).decode()


def rmq_definitions(hashed):
    """The bench user for RabbitMQ, loaded at boot (load_definitions) with the shared hash."""
    return json.dumps({
        "users": [{"name": BENCH_USER, "password_hash": hashed, "hashing_algorithm": RMQ_HASHING,
                   "tags": ["administrator"]}],
        "vhosts": [{"name": "/"}],
        "permissions": [{"user": BENCH_USER, "vhost": "/", "configure": ".*", "write": ".*", "read": ".*"}]})


def sq_auth_file(hashed, sq_verifies_sha256, bcrypt_hash=None):
    """StrangeQ's auth file. With the RabbitMQ form it carries the same hash as RabbitMQ; a tree
    that cannot verify it yet falls back to bcrypt (the HTTP cells are then marked pending)."""
    user = {"username": BENCH_USER, "tags": ["administrator"],
            "vhost_permissions": [{"vhost": "/", "permission": {"configure": ".*", "write": ".*", "read": ".*"}}]}
    if sq_verifies_sha256:
        user.update(password_hash=hashed, hashing_algorithm=RMQ_HASHING)
    else:
        user["password_hash"] = bcrypt_hash
    return json.dumps({"users": [user]})


def sq_verifies_sha256(tree):
    """True when the StrangeQ source under test knows RabbitMQ's SHA-256 password hashing."""
    return any(RMQ_HASHING in p.read_text(errors="ignore") for p in (Path(tree) / "auth").glob("*.go")
               if not p.name.endswith("_test.go"))


def rmq_plugins(features):
    plugins = ["rabbitmq_prometheus"]  # the counterpart of StrangeQ's always-on telemetry endpoint
    if "mqtt" in features:
        plugins += ["rabbitmq_mqtt", "rabbitmq_web_mqtt"]
    if "http" in features:
        plugins.append("rabbitmq_management")
    return f"[{','.join(plugins)}].\n"


ACL_SCRIPT = r"""use IO::Socket::INET;
my $b='{"tags":["administrator"],"permissions":{"/":{"configure":".*","write":".*","read":".*"}},"topic_acls":[{"action":"all","permission":"allow","topic":"%TOPIC%"}]}';
my $a='%BASIC%';
my $s=IO::Socket::INET->new(PeerAddr=>'127.0.0.1:15672') or die "connect: $!";
print $s "PUT /api/strangeq/auth/users/%USER% HTTP/1.0\r\nHost: x\r\nAuthorization: Basic $a\r\nContent-Type: application/json\r\nContent-Length: ".length($b)."\r\n\r\n$b";
my $r=join('',<$s>); print $r; exit($r =~ m{^HTTP/1\.\d 2\d\d} ? 0 : 1);
"""


def acl_script():
    """The image's perl has no MIME::Base64, so the Basic credential is encoded here."""
    basic = base64.b64encode(f"{BENCH_USER}:{BENCH_PASS}".encode()).decode()
    return ACL_SCRIPT.replace("%TOPIC%", MQTT_TOPIC_ACL).replace("%USER%", BENCH_USER).replace("%BASIC%", basic)


def slot_ports(port_base, slot):
    base = port_base + 100 * slot
    return {"amqp": base, "mqtt": base + 1, "ws": base + 2, "mgmt": base + 3, "amqp3": base + 4,
            "telemetry": [base + 10, base + 11, base + 12]}


# ---------------------------------------------------------------- broker instances

class Instance:
    """One broker (single node or a 3-node cluster) in one port slot; owns its containers."""

    seq = 0

    def __init__(self, runner, kind, topology, features, slot, cell):
        Instance.seq += 1
        self.r, self.kind, self.topology, self.features, self.slot = runner, kind, topology, tuple(features), slot
        self.tag = f"{kind}{slot}-{Instance.seq}"
        self.id = f"{self.tag}-{int(time.time())}"
        self.ports = slot_ports(runner.args.port_base, slot)
        self.containers, self.volumes = [], []
        self.ids = {}  # container id -> name, for the VM probe's cgroup rows
        self.idle = None
        self.placement_recorded = False

    # -- lifecycle
    def start(self):
        t0 = time.monotonic()
        try:
            if self.topology == "single":
                self._sq_single() if self.kind == "sq" else self._rmq_single()
            else:
                self._sq_cluster() if self.kind == "sq" else self._rmq_cluster()
        except BaseException:
            self.stop()
            raise
        self.start_s = time.monotonic() - t0
        self.idle = self.proc_mem()
        return self

    def stop(self):
        for name in reversed(self.containers):
            sh("docker", "rm", "-fv", name)
        for vol in reversed(self.volumes):
            sh("docker", "volume", "rm", "-f", vol)
        self.containers, self.volumes = [], []

    def _volume(self, name):
        sh("docker", "volume", "create", name, check=True)
        self.volumes.append(name)
        return name

    def _run(self, name, args):
        self.containers.append(name)
        self.ids[sh("docker", "run", "-d", "--name", name, *args, check=True).stdout.strip()] = name

    def _sq_single(self):
        mqtt = "mqtt" in self.features
        name, w = f"{PREFIX}{self.tag}", self.r.work
        vol = self._volume(f"{name}-vol")
        conf = self.r.write(f"{name}.yaml", sq_config("process", 5672, 9419, {"local": True, "shards": 32},
                                                       mqtt=mqtt))
        ports = [(self.ports["amqp"], 5672), (self.ports["telemetry"][0], 9419)]
        if mqtt:
            ports += [(self.ports["mqtt"], 1883), (self.ports["ws"], 8083)]
        args = container_args(SINGLE_CPUSET, vol, "/data", ports)
        args += ["-v", f"{w / 'amqp-server-linux'}:/amqp-server:ro", "-v", f"{conf}:/sq.yaml:ro"]
        if mqtt:
            args += ["-v", f"{w / 'auth.json'}:/auth.json:ro", "-v", f"{w / 'acl.pl'}:/acl.pl:ro"]
        self._run(name, args + ["--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml"])
        wait_for(lambda: http_get(self.ports["telemetry"][0], "/health")[0] == 200, 120, f"{name} /health")
        if mqtt:
            self._sq_acl(name)

    def _sq_acl(self, name):
        r = sh("docker", "exec", name, "perl", "/acl.pl")
        if r.returncode:
            raise RuntimeError(f"topic ACL provisioning failed: {r.stdout[-300:]} {r.stderr[-300:]}")
        wait_for(lambda: tcp_open(self.ports["mqtt"]), 60, f"{name} mqtt listener")

    def _rmq_ready(self, name, node=None):
        def ready():
            r = sh(*rabbitmqctl(name, *(["-n", node] if node else []), "await_startup", "--timeout", "2"), timeout=30)
            if r.returncode:
                if sh("docker", "inspect", "-f", "{{.State.Running}}", name).stdout.strip() != "true":
                    raise RuntimeError(f"{name} exited: {sh('docker', 'logs', '--tail', '40', name).stdout}")
                return False
            return True
        wait_for(ready, 180, f"{name} await_startup")

    def _rmq_files(self, name, node, cluster_nodes=()):
        mqtt, http = "mqtt" in self.features, "http" in self.features
        conf = self.r.write(f"{name}.conf", rmq_config(5671 + node, mqtt=mqtt, cluster_nodes=cluster_nodes, node=node,
                                                       http=http))
        plugins = self.r.write(f"{name}.plugins", rmq_plugins(self.features))
        mounts = ["-v", f"{conf}:/etc/rabbitmq/conf.d/90-bm.conf:ro", "-v", f"{plugins}:/etc/rabbitmq/enabled_plugins:ro"]
        if mqtt:
            mounts += ["-v", f"{self.r.work / 'rmq-definitions.json'}:/etc/rabbitmq/bm-definitions.json:ro"]
        return mounts

    def _rmq_single(self):
        name = f"{PREFIX}{self.tag}"
        vol = self._volume(f"{name}-vol")
        ports = [(self.ports["amqp"], 5672), (self.ports["telemetry"][0], 15692)]
        if "mqtt" in self.features:
            ports += [(self.ports["mqtt"], 1883), (self.ports["ws"], 15675)]
        if "http" in self.features:
            ports += [(self.ports["mgmt"], 15672)]
        args = container_args(SINGLE_CPUSET, vol, "/var/lib/rabbitmq", ports) + self._rmq_files(name, 1)
        self._run(name, args + [IMAGE])
        self._rmq_ready(name)
        if "mqtt" in self.features:
            wait_for(lambda: tcp_open(self.ports["mqtt"]), 60, f"{name} mqtt listener")
        if "http" in self.features:
            wait_for(lambda: http_get(self.ports["mgmt"], "/")[0] == 200, 60, f"{name} management")

    def _sq_cluster(self):
        mqtt = "mqtt" in self.features
        w = self.r.work
        names = [f"{PREFIX}{self.tag}-n{i}" for i in (1, 2, 3)]
        tports = self.ports["telemetry"]
        mounts = ["-v", f"{w / 'amqp-server-linux'}:/amqp-server:ro", "-v", f"{w / 'token'}:/token:ro"]
        if mqtt:
            mounts += ["-v", f"{w / 'auth.json'}:/auth.json:ro", "-v", f"{w / 'acl.pl'}:/acl.pl:ro"]
        for i, name in enumerate(names, 1):
            vol = self._volume(f"{name}-vol")
            conf = self.r.write(f"{name}.yaml", sq_config("barrier", 5671 + i, 9418 + i, sq_cluster_section(i),
                                                          mqtt=mqtt, node=i))
            m = mounts + ["-v", f"{conf}:/sq.yaml:ro"]
            sh("docker", "run", "--rm", "--platform", "linux/arm64", "--network", "none", "-v", f"{vol}:/data", *m,
               "--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml", "--initialize-cluster",
               check=True, timeout=120)
            ports = []
            if i == 1:
                ports = [(self.ports["amqp"], 5672), (self.ports["amqp3"], 5674)] + \
                    [(p, 9419 + k) for k, p in enumerate(tports)]
                if mqtt:
                    ports += [(self.ports["mqtt"], 1883), (self.ports["ws"], 8083)]
            args = container_args(self.r.args.cluster_cpusets[i - 1], vol, "/data", ports,
                                  netns=None if i == 1 else names[0])
            self._run(name, args + m + ["--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml"])
        for port in tports:
            wait_for(lambda p=port: http_get(p, "/health")[0] == 200, 180, f"StrangeQ cluster /health on {port}")
        if mqtt:
            self._sq_acl(names[0])

    def _rmq_cluster(self):
        names, nodes = [f"{PREFIX}{self.tag}-n{i}" for i in (1, 2, 3)], rmq_nodes()
        cookie = secrets.token_hex(20)
        for i, name in enumerate(names, 1):
            vol = self._volume(f"{name}-vol")
            sh("docker", "run", "--rm", "--platform", "linux/arm64", "--network", "none", "-v",
               f"{vol}:/var/lib/rabbitmq", "--entrypoint", "sh", IMAGE, "-c",
               f"umask 077; printf %s {cookie} > /var/lib/rabbitmq/.erlang.cookie && "
               "chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie", check=True, timeout=120)
            ports = []
            if i == 1:
                ports = [(self.ports["amqp"], 5672), (self.ports["amqp3"], 5674)] + \
                    [(p, 15692 + k) for k, p in enumerate(self.ports["telemetry"])]
                if "mqtt" in self.features:
                    ports += [(self.ports["mqtt"], 1883), (self.ports["ws"], 15675)]
            args = container_args(self.r.args.cluster_cpusets[i - 1], vol, "/var/lib/rabbitmq", ports,
                                  netns=None if i == 1 else names[0])
            args += ["-e", f"RABBITMQ_NODENAME={nodes[i - 1]}", "-e", f"RABBITMQ_DIST_PORT={25671 + i}"]
            self._run(name, args + self._rmq_files(name, i, nodes) + [IMAGE])
        for name, node in zip(names, nodes):
            self._rmq_ready(name, node)

        def formed():
            r = sh(*rabbitmqctl(names[0], "-n", nodes[0], "cluster_status", "--formatter", "json"))
            return r.returncode == 0 and len(json.loads(r.stdout).get("running_nodes", [])) == 3
        wait_for(formed, 120, "RabbitMQ 3-node cluster formation")
        if "mqtt" in self.features:
            wait_for(lambda: tcp_open(self.ports["mqtt"]), 60, f"{names[0]} mqtt listener")

    # -- observation
    def _node_args(self, i):
        return ["-n", rmq_nodes()[i]] if self.topology == "cluster" else []

    def proc_mem(self):
        """Summed VmRSS/VmHWM (MiB) and cgroup CPU usage (usec) over the broker's containers."""
        out = {"rss_mib": 0.0, "hwm_mib": 0.0, "usage_usec": 0}
        results = [None] * len(self.containers)

        def one(i, c):
            results[i] = parse_proc_mem(sh("docker", "exec", c, "sh", "-c", PROC_MEM, timeout=30).stdout)
        threads = [threading.Thread(target=one, args=(i, c)) for i, c in enumerate(self.containers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for p in results:
            if not p or p["rss_kib"] is None:
                return None
            out["rss_mib"] += p["rss_kib"] / 1024
            out["hwm_mib"] += p["hwm_kib"] / 1024
            out["usage_usec"] += p["usage_usec"] or 0
        return out

    def data_mib(self):
        """Size of each node's data directory (MiB): what a segment leaves behind on the volume."""
        path = "/data" if self.kind == "sq" else "/var/lib/rabbitmq"
        out = []
        for c in self.containers:
            r = sh("docker", "exec", c, "du", "-sk", path, timeout=30)
            out.append(round(int(r.stdout.split()[0]) / 1024, 1) if r.stdout.split() else None)
        return out

    def cpu_usec(self):
        total = 0
        for c in self.containers:
            r = sh("docker", "exec", c, "cat", "/sys/fs/cgroup/cpu.stat", timeout=30)
            m = re.search(r"^usage_usec (\d+)", r.stdout, re.M)
            if not m:
                return None
            total += int(m.group(1))
        return total

    def quiesce(self, limit_s=5.0, poll_s=0.25, share=0.05):
        """Waits until the broker uses under 5% of one core per node for two consecutive polls (cap
        5 s). Returns (seconds waited, last measured cores). Per node: a 3-node cluster's summed
        idle never fell under 5% of one core, so the gate was a fixed 5 s sleep (bench-v2-screen1)."""
        nodes = 3 if self.topology == "cluster" else 1
        t0 = time.monotonic()
        last, last_t, calm, cores = self.cpu_usec(), time.monotonic(), 0, None
        while time.monotonic() - t0 < limit_s:
            time.sleep(poll_s)
            now, now_t = self.cpu_usec(), time.monotonic()
            if now is None or last is None:
                break
            cores = (now - last) / ((now_t - last_t) * 1e6)
            calm = calm + 1 if cores < share * nodes else 0
            if calm >= 2:
                break
            last, last_t = now, now_t
        return round(time.monotonic() - t0, 2), None if cores is None else round(cores, 3)

    def scrape(self, heavy=False):
        """Broker memory view, cheap and on every segment: StrangeQ /metrics and RabbitMQ
        rabbitmq_prometheus. heavy adds RabbitMQ memory_breakdown and a CLI ready count (a CLI call
        costs about a second), used on backlog and accumulate cells."""
        nodes = self.ports["telemetry"][: 3 if self.topology == "cluster" else 1]
        if self.kind == "rmq":
            out = {}
            try:
                views = [parse_rmq_metrics(http_get(p, "/metrics", timeout=5)[1]) for p in nodes]
                out = {"rss_bytes": sum(v["rss_bytes"] or 0 for v in views),
                       "erlang_total_bytes": sum(v["erlang_total_bytes"] or 0 for v in views),
                       "ready": max(v["ready"] for v in views), "alarms": sorted({a for v in views for a in v["alarms"]}),
                       "qos0_dropped": sum_known(v["qos0_dropped"] for v in views)}
            except OSError as e:
                out = {"error": str(e)}
            if heavy:
                out.update(self._rmq_heavy())
            return out
        if self.kind == "sq":
            views = []
            for p in nodes:
                try:
                    views.append(parse_sq_metrics(http_get(p, "/metrics", timeout=5)[1]))
                except OSError as e:
                    return {"error": str(e)}
            return {"groups_led_per_node": [v["groups_led"] for v in views],
                    "heap_inuse_bytes": sum(v["heap_inuse_bytes"] or 0 for v in views),
                    "rss_bytes": sum(v["rss_bytes"] or 0 for v in views),
                    "ready": max(v["ready"] for v in views), "alarms": sorted({a for v in views for a in v["alarms"]}),
                    "qos0_dropped": sum_known(v["qos0_dropped"] for v in views)}

    def _rmq_heavy(self):
        name = self.containers[0]
        mem = sh(*rabbitmqctl(name, *self._node_args(0), "-q", "memory_breakdown", "--unit", "bytes",
                              "--formatter", "json", tool="rabbitmq-diagnostics"), timeout=60)
        q = sh(*rabbitmqctl(name, *self._node_args(0), "-q", "list_queues", "name", "messages_ready",
                            "--formatter", "json"), timeout=60)
        out = {"memory_breakdown": None, "ready_cli": None}
        try:
            out["memory_breakdown"] = json.loads(mem.stdout)
        except ValueError:
            out["memory_breakdown_error"] = (mem.stdout + mem.stderr)[-300:]
        try:
            out["ready_cli"] = sum(int(x.get("messages_ready") or 0) for x in json.loads(q.stdout))
        except (ValueError, AttributeError):
            pass
        return out

    def alarm_state(self):
        if self.kind == "sq":
            s = self.scrape()
            return f"alarms={s.get('alarms')} ready={s.get('ready')} heap={s.get('heap_inuse_bytes')}"
        r = sh(*rabbitmqctl(self.containers[0], *self._node_args(0), "-q", "alarms", tool="rabbitmq-diagnostics"),
               timeout=60)
        return (r.stdout + r.stderr).strip()[-400:]

    def placement(self):
        if self.kind != "rmq" or self.topology != "cluster":
            return None
        return sh(*rabbitmqctl(self.containers[0], "-n", rmq_nodes()[0], "list_queues", "-q", "name", "type",
                               "leader", "members")).stdout.strip()


# ---------------------------------------------------------------- client execution

def run_clients(cmds, env, hard_timeout, stall_s=DRIVER_STALL_S, on_line=None):
    """Starts every command at once and streams each one's stdout. Kills them all when any one has
    printed no progress (sent and recv both zero) for stall_s, or when they outlive hard_timeout.
    Returns (exit: the first non-zero code or 0, stdouts, stderrs, killed reason or None, wall seconds)."""
    t0 = time.monotonic()
    procs = [subprocess.Popen([str(c) for c in cmd], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              env=env) for cmd in cmds]
    outs, errs = [[] for _ in procs], [[] for _ in procs]
    progress = [{"t": t0} for _ in procs]

    def read_out(p, out, prog):
        for line in p.stdout:
            out.append(line)
            m = _PROGRESS.match(line)
            if (m and (int(m.group(2)) or int(m.group(3)))) or line.startswith(("Prefilled", "BENCH_JSON")):
                prog["t"] = time.monotonic()
            if on_line:
                on_line(line, prog)

    def read_err(p, err):
        for line in p.stderr:
            err.append(line)
    threads = [threading.Thread(target=read_out, args=(p, outs[i], progress[i]), daemon=True) for i, p in enumerate(procs)]
    threads += [threading.Thread(target=read_err, args=(p, errs[i]), daemon=True) for i, p in enumerate(procs)]
    for t in threads:
        t.start()
    killed = None
    while any(p.poll() is None for p in procs):
        time.sleep(0.2)
        now = time.monotonic()
        if any(p.poll() is None and now - g["t"] > stall_s for p, g in zip(procs, progress)):
            killed = f"no progress for {stall_s}s"
        elif now - t0 > hard_timeout:
            killed = f"outlived {hard_timeout}s"
        if killed:
            for p in procs:
                if p.poll() is None:
                    p.kill()
            break
    for p in procs:
        p.wait()
    for t in threads:
        t.join(timeout=5)
    code = next((p.returncode for p in procs if p.returncode), 0)
    return code, ["".join(o) for o in outs], ["".join(e) for e in errs], killed, time.monotonic() - t0


# ---------------------------------------------------------------- the runner

class Runner:
    def __init__(self, args, tier):
        self.args, self.tier = args, tier
        self.out = Path(args.out).resolve()
        self.work = self.out / ".work"
        self.raw = self.out / "raw"
        self.tree = Path(__file__).resolve().parent.parent
        self.instances = []
        self.pair_key, self.pair = None, None
        self.segment_seq = 0
        self.last_end = None  # end of the previous segment on any instance: the idle gap the probe reports

    def write(self, name, text):
        path = self.work / name
        path.write_text(text)
        return path

    def emit(self, row):
        row.setdefault("tier", self.tier)
        with open(self.out / "results.jsonl", "a") as f:
            f.write(json.dumps(row) + "\n")

    # -- setup
    def prepare(self):
        stale = sh("docker", "ps", "-a", "--filter", f"name=^{PREFIX}", "--format", "{{.Names}}").stdout.split()
        if stale:
            raise SystemExit(f"refusing to start: {PREFIX}* containers already exist: {stale}")
        self.work.mkdir(parents=True, exist_ok=True)
        self.raw.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ, CGO_ENABLED="0")
        sh("go", "build", "-trimpath", "-ldflags=-s -w", "-o", self.work / "amqp-server-linux", "./cmd/amqp-server",
           cwd=self.tree, env=dict(env, GOOS="linux", GOARCH="arm64"), check=True, timeout=600)
        sh("go", "build", "-o", self.work / "perftest-linux", "./cmd/perftest", cwd=self.tree,
           env=dict(env, GOOS="linux", GOARCH="arm64"), check=True, timeout=600)
        for tool in ("perftest", "mqtt-window-bench"):
            sh("go", "build", "-o", self.work / tool, f"./cmd/{tool}", cwd=self.tree, check=True, timeout=600)
        sh("go", "build", "-o", self.work / "mqtt-window-bench-linux", "./cmd/mqtt-window-bench", cwd=self.tree,
           env=dict(env, GOOS="linux", GOARCH="arm64"), check=True, timeout=600)
        hashed = password_hash(BENCH_PASS)
        self.sq_sha256 = sq_verifies_sha256(self.tree)
        bcrypt = None if self.sq_sha256 else \
            sh("htpasswd", "-nbBC", "10", "x", BENCH_PASS, check=True).stdout.strip().split(":", 1)[1]
        (self.work / "auth.json").write_text(sq_auth_file(hashed, self.sq_sha256, bcrypt))
        (self.work / "rmq-definitions.json").write_text(rmq_definitions(hashed))
        (self.work / "acl.pl").write_text(acl_script())
        (self.work / "token").write_text(secrets.token_urlsafe(32))
        image = json.loads(sh("docker", "image", "inspect", IMAGE, check=True).stdout)[0]
        git = lambda *a: sh("git", *a, cwd=self.tree).stdout.strip()
        meta = {
            "git_sha": git("rev-parse", "HEAD"), "git_dirty": bool(git("status", "--porcelain", "--", ".")),
            "go": sh("go", "version").stdout.strip(), "image": IMAGE, "image_id": image["Id"],
            "sq_sha256": sha256(self.work / "amqp-server-linux"), "perftest_sha256": sha256(self.work / "perftest"),
            "mqtt_bench_sha256": sha256(self.work / "mqtt-window-bench"),
            "host": {"model": sh("sysctl", "-n", "hw.model").stdout.strip(),
                     "hw_ncpu": int(sh("sysctl", "-n", "hw.ncpu", check=True).stdout),
                     "vm_ncpu": int(sh("docker", "info", "--format", "{{.NCPU}}", check=True).stdout)},
            "settings": settings_note(sq_mqtt_window(self.tree)),
            "auth": "bench user: RabbitMQ SHA-256 form on both brokers" if self.sq_sha256 else
                    "bench user: RabbitMQ SHA-256 on RabbitMQ; StrangeQ bcrypt cost 10 (tree cannot verify SHA-256 yet): "
                    "HTTP cells PENDING", "amqp_base": AMQP_BASE, "mqtt_base": MQTT_BASE,
            "warmup_s": WARMUP_S, "window_s": WINDOW_S, "cluster_cpusets": self.args.cluster_cpusets,
            "client": self.args.client, "single_cpuset": SINGLE_CPUSET,
            "client_cpuset": {t: self.client_cpuset(t) for t in ("single", "cluster")} if self.args.client == "container"
            else "macOS host, through the VM's port forward",
            "alarm": {"sq": f"resourcealarms.memoryhighwatermark {WATERMARK} of the cgroup limit {MEM_LIMIT}, "
                            "hysteresis 0, checkintervalms 1000",
                      "rmq": f"vm_memory_high_watermark.absolute {RMQ_WATERMARK}"},
            "configs": {"sq_single": sq_config("process", 5672, 9419, {"local": True, "shards": 32}, mqtt=True),
                        "sq_cluster_node1": sq_config("barrier", 5672, 9419, sq_cluster_section(1), mqtt=True),
                        "rmq_single": rmq_config(5672, mqtt=True, http=True),
                        "rmq_cluster_node1": rmq_config(5672, mqtt=True, cluster_nodes=rmq_nodes())},
        }
        path = self.out / "meta.json"
        prior = json.loads(path.read_text()) if path.exists() else {}
        prior.update({k: v for k, v in meta.items() if k not in prior})
        prior.setdefault("tiers", []).append({"tier": self.tier, "argv": sys.argv[1:], "t_start": time.time()})
        path.write_text(json.dumps(prior, indent=2))
        self.host_ncpu = meta["host"]["hw_ncpu"]
        self.probe = VmProbe(self.work) if self.args.probe else None

    def client_cpuset(self, topology):
        return self.args.client_cpuset or CLIENT_CPUSET[topology]

    def finish_meta(self):
        path = self.out / "meta.json"
        meta = json.loads(path.read_text())
        meta["tiers"][-1]["t_end"] = time.time()
        path.write_text(json.dumps(meta, indent=2))

    # -- instances
    def start(self, kind, topology, features, slot, cell):
        self.last_end = None
        inst = Instance(self, kind, topology, features, slot, cell)
        self.instances.append(inst)
        inst.start()
        self.emit({"row": "instance", "cell": cell.name, "instance": inst.id, "broker": kind, "slot": slot,
                   "start_s": round(inst.start_s, 2), "idle": inst.idle})
        return inst

    def stop(self, inst):
        if inst in self.instances:
            self.instances.remove(inst)
        inst.stop()

    def stop_pair(self):
        for inst in self.pair or ():
            self.stop(inst)
        self.pair_key, self.pair = None, None

    def single_pair(self, cell, fresh):
        """The two single-node instances for a cell: slot 0 = side a, slot 1 = side b. Reused for a
        SCREEN group unless fresh; any other key stops the current pair first."""
        key = (cell.group or cell.name, cell.features, cell.kinds())
        if fresh or key != self.pair_key or self.pair is None:
            self.stop_pair()
            ka, kb = cell.kinds()
            a = self.start(ka, "single", cell.features, 0, cell)
            try:
                b = self.start(kb, "single", cell.features, 1, cell)
            except BaseException:
                self.stop(a)
                raise
            self.pair_key, self.pair = key, (a, b)
        return self.pair

    def cleanup(self):
        if getattr(self, "probe", None):
            self.probe.stop()
        for inst in list(self.instances):
            self.stop(inst)
        shutil.rmtree(self.work, ignore_errors=True)

    # -- one segment
    def run_segment(self, cell, inst, side, block, pos, attempt, n=0, warmup=WARMUP_S, window=WINDOW_S, lag=None,
                    client=None, exp=None):
        client = client or self.args.client
        self.segment_seq += 1
        seq = self.segment_seq
        tag = f"{cell.name}-b{block}-p{pos}-{side}-a{attempt}" + (f"-{exp}" if exp else "")
        queue = segment_queue(cell, seq)
        self.predeclare(cell, inst, queue)
        self.record_placement(cell, inst, queue)
        quiesce_s, quiesce_cores = inst.quiesce()
        row = {"row": "segment", "cell": cell.name, "block": block, "pos": pos, "side": side, "broker": inst.kind,
               "instance": inst.id, "attempt": attempt, "seq": seq, "queue": queue, "warmup_s": warmup,
               "window_s": window, "n": n, "client": client, "exp": exp, "quiesce_s": quiesce_s, "quiesce_cores": quiesce_cores,
               "client_cpuset": self.client_cpuset(cell.topology) if client == "container" else None,
               "broker_cpus": cpuset_cores(self.args.cluster_cpusets if cell.topology == "cluster" else [SINGLE_CPUSET]),
               "gap_vm": self.probe.window(self.last_end, time.time(), inst.ids) if self.probe and self.last_end else None,
               "scrape_start": inst.scrape(), "data_mib_start": inst.data_mib(),
               "load1_start": os.getloadavg()[0], "t_start": time.time()}
        # the idle half of a single-node pair: its CPU during this segment (bench-method 3.7.2; E6)
        neighbour = next((x for x in (self.pair or ()) if x is not inst), None)
        cpu0, ncpu0 = inst.cpu_usec(), neighbour.cpu_usec() if neighbour else None
        pause_scrape = {}
        dropped0 = inst.scrape().get("qos0_dropped") if cell.drop_rule else None
        disk, host = DiskSampler(), HostSampler()
        names = dict(inst.ids)

        def client_ids():  # the client containers exist only while the segment runs
            for line in sh("docker", "ps", "--no-trunc", "--filter", f"name=^{PREFIX}client-", "--format",
                           "{{.ID}} {{.Names}}").stdout.splitlines():
                names[line.split()[0]] = "client"
        if client == "container":
            timer = threading.Timer(2.5, client_ids)
            timer.daemon = True
            timer.start()

        def on_line(line, progress):
            if line.startswith("Prefilled"):
                pause_scrape["scrape"] = inst.scrape(heavy=True)
                pause_scrape["proc"] = inst.proc_mem()
                progress["t"] = time.monotonic()
        queues = client_queues(cell, queue)
        cmds = [self.client_cmd(cell, inst, q, n, warmup, window, lag, client) for q in queues]
        try:
            code, stdouts, stderrs, killed, wall = run_clients([c for c, _ in cmds], cmds[0][1],
                                                                hard_timeout_s(cell, n, warmup, window), on_line=on_line)
        except BaseException:
            disk.stop()
            host.stop(self.host_ncpu)
            raise
        t_client_end = time.time()
        if client == "container":  # a killed `docker run` leaves its container behind
            for q in queues:
                sh("docker", "rm", "-f", f"{PREFIX}client-{q}")
        disk_mbps = disk.stop()
        row["host_cpu"] = host.stop(self.host_ncpu)
        row["vm"] = self.probe.window(row["t_start"], t_client_end, names) if self.probe else None
        row["data_mib_end"] = inst.data_mib()
        cpu1, ncpu1 = inst.cpu_usec(), neighbour.cpu_usec() if neighbour else None
        (self.raw / f"{tag}.txt").write_text("\n".join(
            f"=== {q} ===\n{o}\n--- stderr ---\n{e}" for q, o, e in zip(queues, stdouts, stderrs)))
        try:
            js = merge_bench_json([parse_bench_json(o) for o in stdouts])
        except ValueError:
            js = None
        dropped = drop_delta(dropped0, inst.scrape().get("qos0_dropped") if cell.drop_rule else None)
        reasons, decisive = gate(cell, code, js, killed, dropped)
        if killed or (js and js.get("stalled")):
            reasons_state = inst.alarm_state()
            row["alarm_state"] = reasons_state
        metrics = {}
        if js and not reasons:
            try:
                metrics = segment_metrics(cell, js)
            except (KeyError, TypeError, ZeroDivisionError) as e:
                reasons.append(f"unusable BENCH_JSON: {e}")
        heavy = cell.kind in ("backlog", "accumulate")
        on_disk = device_bytes(row)
        cool = cooldown_s(segment_bytes(cell, js) if on_disk is None else on_disk, self.args.cooldown_s_per_gib)
        row.update(exit=code, killed=killed, wall_s=round(wall, 2), disk_mbps=disk_mbps, cooldown_s=round(cool, 1), reasons=reasons, decisive=decisive,
                   valid=not reasons, metrics=metrics, flags=segment_flags(cell, js, warmup, window),
                   qos0_dropped=dropped, drop_rule_loss=drop_rule_loss(cell, js, dropped),
                   client_json={k: v for k, v in (js or {}).items()},
                   broker_cpu_s=(cpu1 - cpu0) / 1e6 if cpu0 is not None and cpu1 is not None else None,
                   neighbour_cpu_s=(ncpu1 - ncpu0) / 1e6 if ncpu0 is not None and ncpu1 is not None else None,
                   scrape_end=inst.scrape(heavy=heavy), load1_end=os.getloadavg()[0], t_end=time.time())
        if pause_scrape:
            row["scrape_full_backlog"] = pause_scrape
        if heavy:
            row["proc_end"] = inst.proc_mem()
        self.emit(row)
        self.last_end = time.time()
        time.sleep(cool)
        brief = {k: round(v, 2) for k, v in metrics.items() if isinstance(v, (int, float))}
        print(f"  {tag} {inst.kind}: {'ok' if row['valid'] and not decisive else 'FAIL ' + '; '.join(reasons + decisive)}"
              f" {brief} wall={wall:.1f}s", flush=True)
        return row

    def predeclare(self, cell, inst, queue, force=False):
        """Placement cells: declare the queue through node 1 (local) or node 3 (remote) before the
        segment, the same way on both brokers. RabbitMQ's client-local locator puts the quorum
        leader there; StrangeQ's leader follows the name's shard (segment_queue). force: any
        cluster AMQP cell, through node 1 as perftest itself would (for record_placement)."""
        if not (cell.topology == "cluster" and cell.proto == "amqp" and (cell.placement or force)):
            return
        port = inst.ports["amqp3"] if cell.placement == "remote" else inst.ports["amqp"]
        r = sh(self.work / "perftest", "-url", f"amqp://guest:guest@127.0.0.1:{port}/", "-role", "consumer",
               "-consumers", "1", "-duration", "1s", "-queue", queue, "-queue-type", "quorum", timeout=60)
        if r.returncode:
            raise RuntimeError(f"predeclare {queue} via {cell.placement} node: exit {r.returncode} {r.stdout[-300:]}")

    def record_placement(self, cell, inst, queue):
        """Once per fresh cluster, before its first segment: where the queue's leader lives. The
        segment deletes its AMQP queue, so it is declared first (both brokers alike) and RabbitMQ's
        leader read from list_queues; StrangeQ's groups led per node are in every scrape. MQTT's
        session queue outlives the segment and is read after it (_block_attempt)."""
        if cell.topology != "cluster" or cell.proto != "amqp" or inst.placement_recorded:
            return
        inst.placement_recorded = True
        self.predeclare(cell, inst, queue, force=True)
        if inst.kind == "rmq":
            self.emit({"row": "placement", "cell": cell.name, "instance": inst.id, "text": inst.placement()})

    def client_cmd(self, cell, inst, queue, n, warmup, window, lag, client):
        """(argv, env) of one client process. container: the Linux binary in a container of the broker's
        image, in node 1's network namespace, on the client cpuset; host: the macOS binary through the
        forwarded ports."""
        w = self.work
        tool = "perftest" if cell.proto == "amqp" else "mqtt-window-bench"
        env = dict(os.environ, MQTT_BENCH_USERNAME=BENCH_USER, MQTT_BENCH_PASSWORD=BENCH_PASS)
        if client == "container":
            ports = INNER_PORTS[inst.kind]
            cmd = ["docker", "run", "--rm", "--name", f"{PREFIX}client-{queue}", "--platform", "linux/arm64",
                   "--cpuset-cpus", self.client_cpuset(cell.topology), "--network", f"container:{inst.containers[0]}",
                   "-e", "MQTT_BENCH_USERNAME", "-e", "MQTT_BENCH_PASSWORD",
                   "-v", f"{w / (tool + '-linux')}:/{tool}:ro", "--entrypoint", f"/{tool}", IMAGE]
        else:
            ports, cmd = inst.ports, [w / tool]
        if cell.proto == "amqp":
            url = f"amqp://guest:guest@127.0.0.1:{ports['amqp']}/"
            return cmd + perftest_args(cell, url, queue, n, warmup, window, lag), env
        return cmd + mqtt_args(cell, inst.kind, ports, warmup, window, lag), env

    def rss_row(self, cell, inst, side, block, note):
        mem = inst.proc_mem()
        self.emit({"row": "rss", "cell": cell.name, "side": side, "broker": inst.kind, "instance": inst.id,
                   "block": block, "note": note, "idle_rss_mib": (inst.idle or {}).get("rss_mib"),
                   "hwm_mib": (mem or {}).get("hwm_mib"), "rss_mib": (mem or {}).get("rss_mib")})

    # -- one block
    def run_block(self, cell, block, n, fresh_pair, single_each=False):
        """Runs block `block` (1-based) of a cell; returns True when every segment passed (decisive
        gates count as passed: they decide the cell). A failed block is rerun once on fresh
        brokers; a second failure is recorded and the caller fails the cell."""
        for attempt in (1, 2):
            ok = self._block_attempt(cell, block, n, fresh_pair or attempt == 2, attempt, single_each)
            self.emit({"row": "block", "cell": cell.name, "block": block, "attempt": attempt, "ok": ok})
            if ok:
                return True
            self.stop_pair()
        return False

    def _block_attempt(self, cell, block, n, fresh, attempt, single_each):
        first, second = ("a", "b") if block % 2 else ("b", "a")
        try:
            if cell.topology == "cluster":
                self.stop_pair()  # a cluster runs alone: it needs the memory and reuses slot 0's ports
                ok = True
                per = 1 if single_each else self.args.per_side
                for side in (first, second):
                    if self.args.only and cell.kinds()[0 if side == "a" else 1] != self.args.only:
                        continue
                    kind = cell.kinds()[0 if side == "a" else 1]
                    inst = self.start(kind, "cluster", cell.features, 0, cell)
                    try:
                        for k in range(per):
                            pos = (1 if side == first else per + 1) + k
                            row = self.run_segment(cell, inst, side, block, pos, attempt, n)
                            ok = ok and row["valid"]
                        if inst.kind == "rmq" and cell.proto == "mqtt":
                            self.emit({"row": "placement", "cell": cell.name, "instance": inst.id,
                                       "text": inst.placement()})
                        self.rss_row(cell, inst, side, block, "fresh cluster after its segments")
                    finally:
                        self.stop(inst)
                return ok
            a, b = self.single_pair(cell, fresh)
            inst = {"a": a, "b": b}
            order = [first, second] if single_each else [first, second, second, first]
            ok = True
            for pos, side in enumerate(order, 1):
                row = self.run_segment(cell, inst[side], side, block, pos, attempt, n)
                ok = ok and row["valid"]
                if cell.kind in ("backlog", "accumulate"):
                    self.rss_row(cell, inst[side], side, block, "after this segment")
            if cell.kind not in ("backlog", "accumulate") and (block == 1 or self.tier == "screen"):
                note = "fresh pair after block 1" if fresh or self.tier != "screen" else "group-reused (indicative)"
                for side in ("a", "b"):
                    self.rss_row(cell, inst[side], side, block, note)
            return ok
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as e:
            self.emit({"row": "harness", "cell": cell.name, "block": block, "attempt": attempt, "error": str(e)[-800:]})
            print(f"  harness error: {str(e)[-300:]}", flush=True)
            return False

    # -- tiers
    def screen(self, cells):
        for cell in cells:
            print(f"[screen] {cell.name}", flush=True)
            single = cell.kind in ("backlog", "accumulate")
            self.run_block(cell, self.args.block, cell.n_screen, fresh_pair=single, single_each=single)
            if single:
                self.stop_pair()
        self.stop_pair()

    def confirm(self, cells, level, target, budget_s):
        """Cell-outer looks at 2, 4 and 8 blocks on a fresh pair per cell. With a budget, every
        cell gets its 2 mandatory blocks first; then the next look goes to the undecided cell that
        needs the fewest more blocks, until the deadline."""
        t0 = time.monotonic()
        state = {c.name: {"cell": c, "blocks": 0, "done": False, "failed": False} for c in cells}

        def advance(st, to_blocks, fresh_first):
            cell = st["cell"]
            for block in range(st["blocks"] + 1, to_blocks + 1):
                fresh = fresh_first and block == st["blocks"] + 1  # a revisit starts fresh brokers
                # accumulate is scored on the high-water mark, so every block needs fresh brokers
                acc = cell.kind == "accumulate"
                if not self.run_block(cell, block, cell.n_certify, fresh_pair=fresh or acc, single_each=acc):
                    st["failed"] = st["done"] = True
                    break
                st["blocks"] = block
            if not st["done"]:
                st["done"] = cell_decided(cell, self.rows_for(cell.name), level, target, st["blocks"])
            if st["done"] or not bs.next_look(st["blocks"]):
                self.rss_extra(cell, st, target)
            if budget_s is not None or st["done"] or not bs.next_look(st["blocks"]):
                self.stop_pair()

        for st in state.values():
            print(f"[{self.tier}] {st['cell'].name}", flush=True)
            advance(st, bs.LOOKS[0], True)
            while budget_s is None and not st["done"] and bs.next_look(st["blocks"]):
                advance(st, bs.next_look(st["blocks"]), False)
        if budget_s is None:
            return
        per_block = {}
        while True:
            open_ = [st for st in state.values() if not st["done"] and bs.next_look(st["blocks"])]
            if not open_:
                return
            ranked = [{"name": st["cell"].name, "blocks": st["blocks"],
                       "need": blocks_needed(st["cell"], self.rows_for(st["cell"].name), level, target)}
                      for st in open_]
            name = bs.pick_next(ranked)
            st = state[name]
            look = bs.next_look(st["blocks"])
            cost = per_block.get(st["cell"].topology, 30) * (look - st["blocks"])
            if time.monotonic() - t0 + cost > budget_s:
                print(f"[{self.tier}] budget: {name} needs ~{cost:.0f}s, stopping", flush=True)
                return
            t1, b0 = time.monotonic(), st["blocks"]
            advance(st, look, True)
            if st["blocks"] > b0:
                per_block[st["cell"].topology] = (time.monotonic() - t1) / (st["blocks"] - b0)

    def rss_extra(self, cell, st, target):
        """Single-node RSS has one reading per fresh pair; a near-margin RSS cell gets up to three."""
        if cell.topology != "single" or cell.kind in ("backlog", "accumulate") or st["failed"]:
            return
        for extra in (1, 2):
            v = rss_verdict(self.rows_for(cell.name), self.noise, target)
            if v is None or v["verdict"] in bs.DECIDED:
                return
            print(f"  rss near margin: fresh pair {extra + 1}", flush=True)
            a, b = self.single_pair(cell, fresh=True)
            for pos, (side, inst) in enumerate((("a", a), ("b", b), ("b", b), ("a", a)), 1):
                self.run_segment(cell, inst, side, 100 + extra, pos, 1)
            for side, inst in (("a", a), ("b", b)):
                self.rss_row(cell, inst, side, 100 + extra, "extra fresh pair for RSS")
            self.stop_pair()

    def rows_for(self, cell_name):
        path = self.out / "results.jsonl"
        return [r for r in load_rows(path) if r.get("cell") == cell_name and r.get("tier") == self.tier]

    def deep_backlog(self):
        cell = DEEP_BACKLOG
        for side, kind in (("a", "sq"), ("b", "rmq")):
            inst = self.start(kind, "single", (), 0 if side == "a" else 1, cell)
            try:
                self.run_segment(cell, inst, side, 1, 1, 1, n=4_000_000)
            finally:
                self.stop(inst)


def load_rows(path):
    path = Path(path)
    if not path.exists():
        return []
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()]


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


# ---------------------------------------------------------------- analysis (pure)

def good_segments(rows):
    """Segment rows of blocks whose attempt passed, as {side: [rows by seq]} per block."""
    ok = {(r["block"], r["attempt"]) for r in rows if r.get("row") == "block" and r["ok"]}
    blocks = {}
    for r in rows:
        if r.get("row") == "segment" and (r["block"], r["attempt"]) in ok and r["valid"]:
            blocks.setdefault(r["block"], {"a": [], "b": []})[r["side"]].append(r)
    for b in blocks.values():
        for side in b:
            b[side].sort(key=lambda r: r["seq"])
    return blocks


def forfeits(rows):
    """Sides with a decisive gate failure in the cell, with the reasons."""
    out = {}
    for r in rows:
        if r.get("row") == "segment" and r.get("decisive"):
            out.setdefault(r["side"], []).extend(r["decisive"])
    return out


def failed_sides(rows):
    """A block that failed both attempts fails the cell for the side(s) that failed in it."""
    attempts = {}
    for r in rows:
        if r.get("row") == "block":
            attempts.setdefault(r["block"], []).append(r["ok"])
    bad_blocks = {b for b, oks in attempts.items() if len(oks) >= 2 and not any(oks)}
    sides = set()
    for r in rows:
        if r.get("row") == "segment" and r["block"] in bad_blocks and not r["valid"] and r["attempt"] == 2:
            sides.add(r["side"])
    if any(r.get("row") == "harness" and r["attempt"] == 2 and r["block"] in bad_blocks for r in rows) and not sides:
        sides = {"a", "b"}
    return sides


def metric_pairs(blocks, metric):
    pairs = []
    for b in sorted(blocks):
        for sa, sb in zip(blocks[b]["a"], blocks[b]["b"]):
            va, vb = sa["metrics"].get(metric), sb["metrics"].get(metric)
            if va and vb:
                pairs.append((va, vb))
    return pairs


def full_blocks(blocks):
    return sum(1 for b in blocks.values() if b["a"] and b["b"] and len(b["a"]) == len(b["b"]))


def rss_samples(rows):
    out = {"a": [], "b": []}
    for r in rows:
        if r.get("row") == "rss" and r.get("hwm_mib"):
            out[r["side"]].append(r["hwm_mib"])
    return out


def rss_verdict(rows, noise, target):
    s = rss_samples(rows)
    if not s["a"] or not s["b"]:
        return None
    var = (noise or {}).get("rss_mib", {})
    nz = {"sq": var.get("sq", RSS_NOISE_VAR), "rmq": var.get("rmq", RSS_NOISE_VAR)}
    v = bs.screen_verdict(s["a"], s["b"], nz, higher_is_better=False, target=target)
    if v["verdict"] == "UNCLEAR":
        v["verdict"] = None
    return v


def cell_verdicts(cell, rows, level, target, final, mode, noise=None, class_noise=None):
    """{metric: verdict dict} for one cell. mode: 'screen' (pooled noise) or 'paired' (looks)."""
    fails, forf = failed_sides(rows), forfeits(rows)
    blocks = good_segments(rows)
    paired, pooled, reported = cell.metrics()
    out = {}
    if fails or forf:
        word = forfeit_word(fails, forf)
        for m in paired + pooled + ["rss_mib"]:
            out[m] = {"verdict": word, "ratio": None, "ci": None, "n": 0,
                      "why": "; ".join(sorted({*map(str, fails)} | {x for v in forf.values() for x in v}))}
        return out
    for m in paired + pooled + reported:
        scored = cell.scored and m not in reported
        if mode == "screen":
            va = [s["metrics"][m] for b in blocks.values() for s in b["a"] if s["metrics"].get(m)]
            vb = [s["metrics"][m] for b in blocks.values() for s in b["b"] if s["metrics"].get(m)]
            if not va or not vb:
                continue
            nz = (class_noise or {}).get(m) or {"sq": bs.DEFAULT_NOISE_VAR, "rmq": bs.DEFAULT_NOISE_VAR}
            v = bs.screen_verdict(va, vb, nz, HIGHER[m], target)
        elif m in pooled:
            ha = [s["client_json"].get("lat_sched_us") or [] for b in blocks.values() for s in b["a"]]
            hb = [s["client_json"].get("lat_sched_us") or [] for b in blocks.values() for s in b["b"]]
            v = bs.pooled_percentile_verdict(ha, hb, 99, level, target, final or full_blocks(blocks) >= bs.P99_MAX_BLOCKS)
        else:
            pairs = metric_pairs(blocks, m)
            if len(pairs) < 2 or (len(pairs) - 1) not in bs.T_TABLE[level]:
                continue
            v = bs.paired_verdict(pairs, HIGHER[m], level, target, final)
        if v is None:
            continue
        v["scored"] = scored
        if not scored and v["verdict"]:
            v["verdict"] = f"({v['verdict']})"
        out[m] = v
    rv = rss_verdict(rows, noise, target)
    if rv:
        if mode == "screen" and rv["verdict"] is None:
            rv["verdict"] = "UNCLEAR"
        elif rv["verdict"] is None:
            rv["verdict"] = "UNRESOLVED" if final else None
        rv["scored"] = cell.scored
        if not cell.scored and rv["verdict"]:
            rv["verdict"] = f"({rv['verdict']})"
        out["rss_mib"] = rv
    return out


def forfeit_word(fails, forf):
    lost = set(fails) | set(forf)
    if lost == {"a", "b"}:
        return "FAIL both"
    return "LOSS (forfeit)" if "a" in lost else "WIN (forfeit)"


def cell_decided(cell, rows, level, target, blocks_done):
    """Every scored paired metric decided; p99 only up to P99_MAX_BLOCKS blocks."""
    if failed_sides(rows) or forfeits(rows):
        return True
    v = cell_verdicts(cell, rows, level, target, final=False, mode="paired")
    paired, pooled, _ = cell.metrics()
    for m in paired:
        if not v.get(m) or v[m]["verdict"] not in bs.DECIDED:
            return False
    for m in pooled:
        if blocks_done < bs.P99_MAX_BLOCKS and (not v.get(m) or v[m]["verdict"] not in bs.DECIDED):
            return False
    return True


def blocks_needed(cell, rows, level, target):
    blocks = good_segments(rows)
    need = 0
    for m in cell.metrics()[0]:
        pairs = metric_pairs(blocks, m)
        if len(pairs) < 2:
            return None
        k = bs.blocks_to_decide(pairs, HIGHER[m], level, target)
        if k is None:
            return None
        need = max(need, k)
    return need


def noise_class(cell, metric):
    return f"{cell.topology}-{cell.proto}-{cell.kind}:{metric}"


def screen_class_noise(cells, rows_by_cell, stored):
    """Per class and metric: pooled replicate variance of each broker's two segments per cell."""
    reps = {}
    for cell in cells:
        blocks = good_segments(rows_by_cell.get(cell.name, []))
        paired, pooled, reported = cell.metrics()
        for m in paired + pooled + reported:
            key = noise_class(cell, m)
            for side, broker in (("a", "sq"), ("b", "rmq")):
                vals = [s["metrics"].get(m) for b in blocks.values() for s in b[side]]
                vals = [v for v in vals if v]
                if len(vals) == 2:
                    reps.setdefault(key, {"sq": [], "rmq": []})[broker].append(tuple(vals))
    out = {}
    for cell in cells:
        paired, pooled, reported = cell.metrics()
        for m in paired + pooled + reported:
            key = noise_class(cell, m)
            r = reps.get(key, {"sq": [], "rmq": []})
            out.setdefault(cell.name, {})[m] = bs.screen_noise(r["sq"], r["rmq"], (stored or {}).get(key))
    return out


def estimate_noise(cells, rows_by_cell):
    """noise.json from a CERTIFY: per class and metric, each broker's pooled within-cell variance
    of ln(segment value); RSS from instance readings."""
    acc = {}
    for cell in cells:
        rows = rows_by_cell.get(cell.name, [])
        blocks = good_segments(rows)
        paired, pooled, reported = cell.metrics()
        for m in paired + pooled + reported:
            for side, broker in (("a", "sq"), ("b", "rmq")):
                logs = [math.log(s["metrics"][m]) for b in blocks.values() for s in b[side] if s["metrics"].get(m)]
                if len(logs) > 1:
                    mu = sum(logs) / len(logs)
                    a = acc.setdefault(noise_class(cell, m), {}).setdefault(broker, [0.0, 0])
                    a[0] += sum((x - mu) ** 2 for x in logs)
                    a[1] += len(logs) - 1
        rs = rss_samples(rows)
        for side, broker in (("a", "sq"), ("b", "rmq")):
            logs = [math.log(x) for x in rs[side]]
            if len(logs) > 1:
                mu = sum(logs) / len(logs)
                a = acc.setdefault("rss_mib", {}).setdefault(broker, [0.0, 0])
                a[0] += sum((x - mu) ** 2 for x in logs)
                a[1] += len(logs) - 1
    return {k: {b: s / df for b, (s, df) in v.items() if df} for k, v in acc.items()}


# ---------------------------------------------------------------- summary

def summarize(out, level="98.33", target=None, noise=None):
    out = Path(out)
    rows = load_rows(out / "results.jsonl")
    meta = json.loads((out / "meta.json").read_text()) if (out / "meta.json").exists() else {}
    catalogue = {c.name: c for c in build_cells() + [AA_CELL]}
    lines = [f"# StrangeQ vs RabbitMQ matrix", ""]
    lines += [f"- git {meta.get('git_sha')}{' (dirty)' if meta.get('git_dirty') else ''}; image {IMAGE}; "
              f"segments {WARMUP_S}s warm-up + {WINDOW_S}s; alarms: {meta.get('alarm')}",
              f"- {meta.get('settings')}"]
    for t in meta.get("tiers", []):
        if t.get("t_end"):
            lines.append(f"- tier {t['tier']} {' '.join(t['argv'][1:])}: wall {(t['t_end'] - t['t_start']) / 60:.1f} min")
    tally = {}
    for tier in ("screen", "confirm", "certify"):
        trows = [r for r in rows if r.get("tier") == tier]
        if not trows:
            continue
        by_cell = {}
        for r in trows:
            by_cell.setdefault(r.get("cell"), []).append(r)
        cells = [catalogue[n] for n in catalogue if n in by_cell]
        mode = "screen" if tier == "screen" else "paired"
        cn = screen_class_noise(cells, by_cell, noise) if mode == "screen" else None
        t_tally = {"rows": {}, "cells_won": 0, "cells": 0}
        lines += ["", f"## {tier.upper()}" + (f" (target {target})" if target else ""), "",
                  "| cell | metric | SQ | RMQ | SQ/RMQ | CI | verdict | disk MB/s | notes |", "|---|---|---:|---:|---:|---|---|---:|---|"]
        for cell in cells:
            crows = by_cell[cell.name]
            v = cell_verdicts(cell, crows, level, target, final=True, mode=mode, noise=noise,
                              class_noise=(cn or {}).get(cell.name))
            notes = cell_notes(cell, crows)
            pending = cell.proto == "http" and "PENDING" in meta.get("auth", "")
            if pending:
                notes["cell"] = notes.get("cell", "") + " PENDING: StrangeQ bench user is bcrypt (per-request cost), " \
                    "not comparable until the RabbitMQ SHA-256 form lands; excluded from the tally."
            scored_words = []
            dsq, drmq = side_disk(crows)
            for m, x in v.items():
                sq, rmq = side_means(cell, crows, m)
                ci = f"{x['ci'][0]:.2f}-{x['ci'][1]:.2f}" if x.get("ci") else "-"
                ratio = f"{x['ratio']:.2f}" if x.get("ratio") else "-"
                word = x["verdict"] or "UNRESOLVED"
                lines.append(f"| {cell.name} | {m} | {fmt(sq)} | {fmt(rmq)} | {ratio} | {ci} | {word} | {fmt(dsq)}/{fmt(drmq)} | "
                             f"{x.get('why', '') or notes.get(m, '')} |")
                if x.get("scored", True) and cell.scored and not word.startswith("(") and not pending:
                    key = word.split()[0]
                    t_tally["rows"][key] = t_tally["rows"].get(key, 0) + 1
                    scored_words.append(key)
            if cell.label or notes.get("cell"):
                lines.append(f"| {cell.name} | note | | | | | | | {cell.label} {notes.get('cell', '')} |")
            if cell.scored and scored_words and not pending:
                t_tally["cells"] += 1
                t_tally["cells_won"] += all(w == "WIN" for w in scored_words)
        lines.append("")
        lines.append(f"**{tier.upper()} tally: scored rows {dict(sorted(t_tally['rows'].items()))}; "
                     f"cells won outright (every scored metric WIN) {t_tally['cells_won']} of {t_tally['cells']}**")
        tally[tier] = t_tally
        aa = [r for r in trows if r.get("cell") == AA_CELL.name]
        if aa:
            av = cell_verdicts(AA_CELL, aa, level, None, True, mode, class_noise=(cn or {}).get(AA_CELL.name))
            bad = [m for m, x in av.items() if (x["verdict"] or "").strip("()").split()[0] in ("WIN", "LOSS")]
            lines.append(f"**A/A control: {'VOID RUN, A/A decided ' + ', '.join(bad) if bad else 'passed'}**")
    deep = [r for r in rows if r.get("row") == "segment" and r.get("cell") == DEEP_BACKLOG.name]
    if deep:
        lines += ["", "## Deep-backlog gate (4M x 1 KiB, pass/fail)", ""]
        lines += [f"- {r['broker']}: {'PASS' if r['valid'] and not r['decisive'] else 'FAIL ' + '; '.join(r['reasons'] + r['decisive'])}"
                  f" {r.get('alarm_state', '')}" for r in deep]
    # a failed segment (reason) reran its block; a decisive gate is a broker verdict, not a harness fault
    lines += ["", "## Harness failures (segment failed, block rerun)", ""]
    lines += [f"- {r['cell']} b{r['block']} a{r['attempt']}: {r['error'][-300:]}" for r in rows if r.get("row") == "harness"]
    lines += [f"- {r['cell']} b{r['block']} a{r['attempt']} {r['side']} {r['broker']}: {'; '.join(r['reasons'])}"
              for r in rows if r.get("row") == "segment" and r["reasons"]]
    lines += ["", "## Forfeits (decisive gates: the broker loses the cell)", ""]
    lines += [f"- {r['cell']} b{r['block']} a{r['attempt']} {r['side']} {r['broker']}: {'; '.join(r['decisive'])}"
              for r in rows if r.get("row") == "segment" and r["decisive"]]
    text = "\n".join(lines) + "\n"
    (out / "summary.md").write_text(text)
    return text, tally


def side_means(cell, rows, metric):
    if metric == "rss_mib":
        s = rss_samples(rows)
        g = lambda xs: math.exp(sum(map(math.log, xs)) / len(xs)) if xs else None
        return g(s["a"]), g(s["b"])
    blocks = good_segments(rows)
    out = []
    for side in ("a", "b"):
        vals = [s["metrics"][metric] for b in blocks.values() for s in b[side] if s["metrics"].get(metric)]
        out.append(math.exp(sum(map(math.log, vals)) / len(vals)) if vals else None)
    return tuple(out)


def side_disk(rows):
    """Mean host disk write MB/s of each side's valid segments."""
    out = []
    for side in ("a", "b"):
        v = [r["disk_mbps"] for r in rows if r.get("row") == "segment" and r["valid"] and r["side"] == side
             and r.get("disk_mbps") is not None]
        out.append(sum(v) / len(v) if v else None)
    return tuple(out)


def bound_by(broker_cores, client_cores, cpuset_cores):
    """What limits a segment, from CPU accounting (bench-method item 19). broker-bound: the broker
    uses at least 80% of its cpuset. client-bound?: the broker uses under half of its cpuset while
    the client burns at least one full core (a serial publisher's ceiling). Otherwise the limit is
    elsewhere (round trips, the confirm window, fsync)."""
    if broker_cores >= 0.8 * cpuset_cores:
        return "broker-bound"
    if broker_cores < 0.5 * cpuset_cores and client_cores >= 1.0:
        return "client-bound?"
    return "neither (latency/window-bound)"


def cell_notes(cell, rows):
    """Flags: non-stationary segments, warm-up bias, broker CPU, RSS per backlog message."""
    segs = [r for r in rows if r.get("row") == "segment" and r["valid"]]
    notes = {}
    grow = [r["flags"].get("lag_growth") for r in segs if r.get("flags") and r["flags"].get("lag_growth") is not None]
    if grow and max(grow) > 0.05:
        notes["cell"] = f"NON-STATIONARY lag growth up to {max(grow):.0%}."
    gaps = [r["flags"].get("warmup_gap") for r in segs if r.get("flags") and r["flags"].get("warmup_gap") is not None]
    if len(gaps) >= 2 and abs(sum(gaps) / len(gaps)) > 0.03:
        notes["cell"] = notes.get("cell", "") + f" warm-up gap {sum(gaps) / len(gaps):+.0%}."
    dropped = {}
    for r in segs:
        if r.get("drop_rule_loss"):
            dropped.setdefault(r["side"], []).append(r["drop_rule_loss"]["fraction"])
    if dropped:
        notes["cell"] = notes.get("cell", "") + " loss reported, not forfeited (QoS 0 drop rule, drop counter covers " \
            "every lost message): " + " / ".join(f"{s}={sum(v) / len(v):.2%} in {len(v)} segments"
                                                 for s, v in sorted(dropped.items())) + "."
    slow = sync_slow(rows)
    if slow:
        notes["cell"] = notes.get("cell", "") + " sync-latency? VM disk flush latency up and msg/s down at segments " + \
            ", ".join(f"{q} ({t})" for q, t in sorted(slow.items())) + "."
    noisy = host_noise(rows)
    if noisy:
        notes["cell"] = notes.get("cell", "") + " host-noise at segments " + ", ".join(
            f"{q} ({' '.join(f'{k}={v}' for k, v in sorted(p.items(), key=lambda kv: -kv[1]))})"
            for q, p in sorted(noisy.items())) + "."
    cores = {}
    for r in segs:
        client = (r.get("client_json") or {}).get("client_cpu_s")
        if r.get("broker_cpu_s") and r.get("wall_s") and client is not None:
            cores.setdefault(r["side"], []).append((r["broker_cpu_s"] / r["wall_s"], client / r["wall_s"]))
    cpuset = next((r["broker_cpus"] for r in segs if r.get("broker_cpus")), 12 if cell.topology == "cluster" else 4)
    for side, v in sorted(cores.items()):
        b, c = sum(x for x, _ in v) / len(v), sum(y for _, y in v) / len(v)
        # a client process saturates at its own ceiling: the rule takes the cores of one process
        per = f" ({c / cell.procs:.1f} per process)" if cell.procs > 1 else ""
        notes["cell"] = notes.get("cell", "") + f" {side}: broker {b:.1f}/{cpuset} cores, client {c:.1f}{per}, " \
            f"{bound_by(b, c / cell.procs, cpuset)}."
    idle = {}
    for r in segs:
        if r.get("neighbour_cpu_s") is not None and r.get("wall_s"):
            idle.setdefault(r["side"], []).append(r["neighbour_cpu_s"] / r["wall_s"])
    if idle:
        notes["cell"] = notes.get("cell", "") + " idle neighbour while measured " + " / ".join(
            f"{s}={sum(v) / len(v):.2f} cores" for s, v in sorted(idle.items())) + "."
    per_msg = {}
    for r in segs:
        fb = r.get("scrape_full_backlog") or {}
        rid = [x for x in rows if x.get("row") == "instance" and x.get("instance") == r["instance"]]
        idle = (rid[0].get("idle") or {}).get("rss_mib") if rid else None
        # messages held: N at the full-backlog pause, the confirmed count for accumulate
        proc = fb.get("proc") or r.get("proc_end")
        held = (r["client_json"].get("backlog") or {}).get("n") if fb else \
            (r["client_json"].get("total") or {}).get("confirmed")
        if proc and idle and held:
            per_msg.setdefault(r["side"], []).append((proc["rss_mib"] - idle) * MIB / held)
    if per_msg:
        notes["cell"] = notes.get("cell", "") + " RSS per backlog msg " + " / ".join(
            f"{s}={sum(v) / len(v):.0f} B" for s, v in sorted(per_msg.items())) + "."
    return notes


def fmt(v):
    if v is None:
        return "-"
    return f"{v:,.2f}" if v < 100 else f"{v:,.0f}"


# ---------------------------------------------------------------- calibration (bench-method section 8)

def calibrate(runner, exps):
    base = next(c for c in build_cells() if c.name == "single-amqp-1p1c-1k")
    cl = next(c for c in build_cells() if c.name == "cluster-amqp-1p1c-1k")
    if "E1" in exps:  # A/A both ways, 8 blocks
        for kind in ("sq", "rmq"):
            cell = replace(base, name=f"cal-e1-aa-{kind}", aa=kind, scored=False)
            print(f"[E1] {cell.name}", flush=True)
            for block in range(1, 9):
                runner.run_block(cell, block, 0, fresh_pair=block == 1)
            runner.stop_pair()
    if "E2" in exps:  # fresh container per segment vs reused, 8 each per broker
        for cell in (replace(base, name="cal-e2-single"), replace(cl, name="cal-e2-cluster")):
            for kind, side in (("sq", "a"), ("rmq", "b")):
                topo = cell.topology
                print(f"[E2] {cell.name} {kind}", flush=True)
                for i in range(8):
                    inst = runner.start(kind, topo, cell.features, 0, cell)
                    try:
                        runner.run_segment(cell, inst, side, 1, i, 1, exp="fresh")
                    finally:
                        runner.stop(inst)
                inst = runner.start(kind, topo, cell.features, 0, cell)
                try:
                    for i in range(8):
                        runner.run_segment(cell, inst, side, 2, i, 1, exp="reused")
                finally:
                    runner.stop(inst)
    if "E3" in exps:  # 10 s from second 0 on reused brokers
        for cell in (replace(base, name="cal-e3-single"), replace(cl, name="cal-e3-cluster")):
            for kind, side in (("sq", "a"), ("rmq", "b")):
                print(f"[E3] {cell.name} {kind}", flush=True)
                inst = runner.start(kind, cell.topology, cell.features, 0, cell)
                try:
                    runner.run_segment(cell, inst, side, 1, 0, 1, warmup=0, window=10, exp="warm")  # warms the broker
                    for i in range(1, 3):
                        runner.run_segment(cell, inst, side, 1, i, 1, warmup=0, window=10, exp="w0")
                finally:
                    runner.stop(inst)
    if "E4" in exps:  # lag bound sensitivity
        mq = next(c for c in build_cells() if c.name == "single-mqtt-4pub-1k")
        for cell in (replace(cl, name="cal-e4-cluster"), replace(mq, name="cal-e4-mqtt4pub")):
            for kind, side in (("sq", "a"), ("rmq", "b")):
                print(f"[E4] {cell.name} {kind}", flush=True)
                inst = runner.start(kind, cell.topology, cell.features, 0, cell)
                try:
                    for lag in (5000, 20000, 80000, 5000, 20000, 80000):
                        runner.run_segment(cell, inst, side, 1, lag, 1, lag=lag, exp=f"lag{lag}")
                finally:
                    runner.stop(inst)
    if "E5" in exps:  # host client vs a client container in the broker's network namespace
        for name in ("single-amqp-1p1c-1k", "single-amqp-1p1c-1k-at20000"):
            cell = replace(next(c for c in build_cells() if c.name == name), name=f"cal-e5-{name}")
            for kind, side in (("sq", "a"), ("rmq", "b")):
                print(f"[E5] {cell.name} {kind}", flush=True)
                inst = runner.start(kind, "single", (), 0, cell)
                try:
                    for i, client in enumerate(("host", "container", "container", "host")):
                        runner.run_segment(cell, inst, side, 1, i, 1, client=client, exp=client)
                finally:
                    runner.stop(inst)
    if "E6" in exps:  # idle neighbour up vs stopped
        cell = replace(base, name="cal-e6")
        for kind, side, other in (("sq", "a", "rmq"), ("rmq", "b", "sq")):
            print(f"[E6] {kind} with {other} idle / stopped", flush=True)
            inst = runner.start(kind, "single", (), 0, cell)
            try:
                # 4 per state: with 2 (bench-v2-cal) StrangeQ's -6% with RabbitMQ idle was inside the noise
                for i, state in enumerate(("up", "stopped", "stopped", "up") * 2):
                    neighbour = runner.start(other, "single", (), 1, cell) if state == "up" else None
                    try:
                        runner.run_segment(cell, inst, side, 1, i, 1, exp=f"neighbour-{state}")
                    finally:
                        if neighbour:
                            runner.stop(neighbour)
            finally:
                runner.stop(inst)


def calibration_report(out):
    rows = [r for r in load_rows(Path(out) / "results.jsonl") if r.get("tier") == "calibrate"]
    lines = ["# Calibration", ""]
    segs = [r for r in rows if r.get("row") == "segment" and r["valid"]]

    def ln_stats(vals):
        logs = [math.log(v) for v in vals if v]
        if not logs:
            return "-"
        m, s = bs.mean_sd(logs)
        return f"geo {math.exp(m):,.0f} sd(ln) {s:.3f} n={len(logs)}"
    e1 = {}
    for r in rows:
        if r.get("cell", "").startswith("cal-e1"):
            e1.setdefault(r["cell"], []).append(r)
    for name, crows in sorted(e1.items()):
        blocks = good_segments(crows)
        pairs = metric_pairs(blocks, "e2e_rate")
        if len(pairs) >= 2:
            diffs = bs.pair_diffs(pairs)
            m, s = bs.mean_sd(diffs)
            v = bs.paired_verdict(pairs, True, "98.33", None, True) if len(pairs) - 1 in bs.T_TABLE["98.33"] else {}
            lines.append(f"- E1 {name}: pairs {len(pairs)}, mean ln ratio {m:+.3f}, pair sd {s:.3f}, "
                         f"verdict {v.get('verdict')} ci {v.get('ci')}")
    for prefix in ("cal-e2", "cal-e3", "cal-e4", "cal-e5", "cal-e6"):
        groups = {}
        for r in segs:
            if r["cell"].startswith(prefix):
                groups.setdefault((r["cell"], r["broker"], r.get("exp")), []).append(r)
        for (cell, broker, exp), rs in sorted(groups.items(), key=lambda kv: str(kv[0])):
            metric = "e2e_rate" if not cell.endswith("at20000") else "p99_ms"
            extra = ""
            if prefix == "cal-e3":
                series = [r["client_json"]["series"]["recv"] for r in rs]
                extra = " recv/s by second: " + " | ".join(" ".join(f"{x / 1000:.0f}" for x in s[:11]) for s in series)
            if prefix == "cal-e5":
                p50 = [r["metrics"].get("p50_ms") for r in rs]
                extra = f" p50 {p50}"
            lines.append(f"- {cell} {broker} {exp}: {metric} {ln_stats([r['metrics'].get(metric) for r in rs])}{extra}")
    text = "\n".join(lines) + "\n"
    (Path(out) / "calibration.md").write_text(text)
    return text


# ---------------------------------------------------------------- CLI

def default_noise_path():
    return Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "strangeq-bench" / "noise.json"


def parse_budget(text):
    if text is None:
        return None
    m = re.fullmatch(r"(\d+)([smh]?)", text)
    if not m:
        raise argparse.ArgumentTypeError(f"budget like 45m, got {text!r}")
    return int(m.group(1)) * {"": 1, "s": 1, "m": 60, "h": 3600}[m.group(2)]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    lst = sub.add_parser("list", help="print the cells")
    lst.add_argument("--cells", default=".")
    for name in ("screen", "confirm", "certify", "calibrate", "summarize"):
        s = sub.add_parser(name)
        s.add_argument("--out", required=True, help="result directory (raw/, results.jsonl, summary.md, meta.json)")
        s.add_argument("--target", type=float, default=1.10 if name == "certify" else None,
                       help="wide-margin target ratio (latency and RSS use 1/target)")
        s.add_argument("--noise", default=str(default_noise_path()))
        s.add_argument("--confidence", choices=("95", "98.33"), default="95" if name == "confirm" else "98.33")
        if name == "summarize":
            continue
        s.add_argument("--port-base", type=int, default=47672)
        s.add_argument("--client", choices=("container", "host"), default="container",
                       help="container (default): the Linux client in a container inside the broker's network "
                            "namespace on its own cpuset; host: the macOS client through the VM's port forward")
        s.add_argument("--client-cpuset", default=None,
                       help=f"cpuset of the client container (default {CLIENT_CPUSET['single']} single node, "
                            f"{CLIENT_CPUSET['cluster']} cluster)")
        s.add_argument("--cluster-cpusets", nargs=3, default=None,
                       help=f"default {' '.join(CLUSTER_CPUSETS['container'])} with the container client (3 cores a "
                            f"node, the client on the other 3), {' '.join(CLUSTER_CPUSETS['host'])} with the host client")
        s.add_argument("--no-probe", dest="probe", action="store_false",
                       help="do not run the VM probe sidecar (disk, writeback, vCPU and per-container rows per segment)")
        s.add_argument("--per-side", type=int, default=2,
                       help="cluster cells: consecutive segments on each fresh cluster (default 2)")
        s.add_argument("--only", choices=("sq", "rmq"), default=None,
                       help="cluster cells: run only this broker's half of a block (diagnosis; no verdict)")
        if name == "screen":
            s.add_argument("--block", type=int, default=1,
                           help="block number to run (even blocks mirror the order); several runs into one --out add up")
        s.add_argument("--cooldown-s-per-gib", type=float, default=COOL_S_PER_GIB,
                       help=f"idle seconds after a segment per GiB it put on the VM disk (default {COOL_S_PER_GIB}; "
                            f"0 disables, cap {COOL_CAP_S} s)")
        if name != "calibrate":
            s.add_argument("--cells", default="." if name != "confirm" else None, required=name == "confirm")
        if name in ("confirm", "certify"):
            s.add_argument("--budget", type=parse_budget, default=None, help="e.g. 45m")
        if name == "certify":
            s.add_argument("--deep-backlog", action="store_true", help="also run the 4M-message pass/fail gate")
        if name == "calibrate":
            s.add_argument("--exp", default="E1,E2,E3,E4,E5,E6")
    args = p.parse_args(argv)
    if getattr(args, "cluster_cpusets", 0) is None:
        args.cluster_cpusets = CLUSTER_CPUSETS[args.client]

    if args.cmd == "list":
        for c in select_cells(args.cells):
            print(json.dumps(asdict(c)))
        return 0
    noise = json.loads(Path(args.noise).read_text()) if Path(args.noise).exists() else {}
    if args.cmd == "summarize":
        print(summarize(args.out, args.confidence, args.target, noise)[0])
        return 0

    runner = Runner(args, args.cmd)
    runner.noise = noise
    atexit.register(runner.cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    Path(args.out).mkdir(parents=True, exist_ok=True)
    runner.prepare()
    if args.cmd == "calibrate":
        calibrate(runner, set(args.exp.split(",")))
        runner.finish_meta()
        print(calibration_report(args.out))
        return 0
    cells = tier_cells(args.cmd, args.cells)
    if not cells:
        raise SystemExit("no cells match")
    if args.cmd == "screen":
        runner.screen(cells)
    else:
        runner.confirm(cells, args.confidence, args.target, args.budget)
        if args.cmd == "certify":
            if args.deep_backlog:
                runner.deep_backlog()
            rows = load_rows(runner.out / "results.jsonl")
            by_cell = {}
            for r in rows:
                if r.get("tier") == "certify":
                    by_cell.setdefault(r.get("cell"), []).append(r)
            est = estimate_noise(cells, by_cell)
            for path in (Path(args.noise), runner.out / "noise.json"):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(est, indent=2))
    runner.finish_meta()
    print(summarize(args.out, args.confidence, args.target, noise)[0])
    return 0


if __name__ == "__main__":
    sys.exit(main())
