#!/usr/bin/env python3
"""Head-to-head benchmark matrix: StrangeQ vs RabbitMQ 4.4, paired and interleaved.

Every run starts fresh broker containers on fresh named volumes and removes them
afterwards. Runs alternate the broker order per pass (StrangeQ first on odd
passes, RabbitMQ first on even passes). The same Go clients (cmd/perftest,
cmd/mqtt-window-bench) run on the host against both brokers.

  python3 benchmark/matrix.py list
  python3 benchmark/matrix.py run --out DIR [--runs 6] [--cells REGEX]
  python3 benchmark/matrix.py summarize --out DIR

See benchmark/README.md ("Benchmark matrix") for the methodology.
"""

import argparse
import atexit
import base64
from dataclasses import dataclass, asdict
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
from urllib.request import urlopen

IMAGE = "rabbitmq:4.4.0"
PREFIX = "bm-"
MIB = 1024 * 1024
WIN, LOSS = 1.05, 0.95
BENCH_USER, BENCH_PASS = "bench", "benchpw"
MQTT_TOPIC_ACL = "strangeq-bench/#"
AMQP_BASE = ["-confirm", "-outstanding", "1000", "-prefetch", "100", "-body", "random", "-durable",
             "-multiack", "1", "-drain-timeout", "180s", "-queues", "1", "-producers", "1"]
MQTT_BASE = ["-window", "32", "-random-body", "-warmup", "2s"]
PREFILL_CAP = 180  # seconds a consume-only run may take to drain its prefill
SETTINGS_NOTE = (
    "MQTT outbound QoS1 window: StrangeQ min(128, client receive-max); RabbitMQ mqtt.prefetch 10 "
    "(default). Neither is tuned. AMQP prefetch 100 on both (StrangeQ clamps prefetch to 2000).")

# Metrics: name -> (higher is better, unit). Latency is scored only on capped cells.
METRICS = {
    "publish_rate": (True, "msg/s"),
    "consume_rate": (True, "msg/s"),
    "e2e_rate": (True, "msg/s"),
    "p50_ms": (False, "ms"),
    "p99_ms": (False, "ms"),
    "rss_peak_mib": (False, "MiB"),
}
SECONDARY = ("cgroup_peak_mib",)


@dataclass(frozen=True)
class Cell:
    name: str
    topology: str  # single | cluster
    proto: str  # amqp | mqtt
    size: int
    kind: str  # timed | prefill | publish
    clients: int = 1  # AMQP consumers or MQTT publishers
    rate: int = 0  # aggregate offered rate (0 = uncapped)
    prefill: int = 0

    @property
    def capped(self):
        return self.rate > 0

    def metrics(self):
        if self.kind == "publish":
            names = ["publish_rate"]
        elif self.kind == "prefill":
            names = ["consume_rate", "e2e_rate"]
        else:
            names = ["publish_rate", "consume_rate", "e2e_rate", "p50_ms", "p99_ms"]
        return names + ["rss_peak_mib"]


def _size_tag(size):
    return f"{size // 1024}k"


def build_cells():
    cells = []
    for topology, sizes in (("single", (1024, 65536)), ("cluster", (1024,))):
        for size in sizes:
            t = _size_tag(size)
            for c in (1, 2, 4):
                cells.append(Cell(f"{topology}-amqp-1p{c}c-{t}", topology, "amqp", size, "timed", c))
            caps = {("single", 1024): (20000, 40000), ("single", 65536): (2000,),
                    ("cluster", 1024): (5000,)}[(topology, size)]
            for rate in caps:
                cells.append(Cell(f"{topology}-amqp-1p1c-{t}-at{rate}", topology, "amqp", size, "timed", 1, rate))
            prefill = {("single", 1024): 1_000_000, ("single", 65536): 30_000,
                       ("cluster", 1024): 200_000}[(topology, size)]
            cells.append(Cell(f"{topology}-amqp-consume-only-{t}", topology, "amqp", size, "prefill", 1,
                              prefill=prefill))
            cells.append(Cell(f"{topology}-amqp-publish-only-{t}", topology, "amqp", size, "publish", 0))
    for size in (1024, 65536):
        t = _size_tag(size)
        caps = {1024: {1: 5000, 4: 10000}, 65536: {1: 500, 4: 1000}}[size]
        for pubs in (1, 4):
            cells.append(Cell(f"single-mqtt-{pubs}pub-{t}", "single", "mqtt", size, "timed", pubs))
            cells.append(Cell(f"single-mqtt-{pubs}pub-{t}-at{caps[pubs]}", "single", "mqtt", size, "timed",
                              pubs, caps[pubs]))
    return cells


# ---------------------------------------------------------------- client commands

def perftest_args(cell, url, duration, prefill_scale=1.0):
    args = ["-url", url, *AMQP_BASE, "-size", str(cell.size)]
    if cell.topology == "cluster":
        args += ["-queue-type", "quorum"]
    if cell.kind == "publish":
        return args + ["-role", "producer", "-duration", f"{duration}s"]
    args += ["-consumers", str(cell.clients)]
    if cell.kind == "prefill":
        return args + ["-prefill", str(max(1, int(cell.prefill * prefill_scale))), "-duration", f"{PREFILL_CAP}s"]
    if cell.rate:
        args += ["-rate", str(cell.rate)]  # one producer: per-producer rate == aggregate
    return args + ["-duration", f"{duration}s"]


def mqtt_args(cell, endpoint, duration):
    return ["-endpoint", endpoint, *MQTT_BASE, "-duration", f"{duration}s", "-size", str(cell.size),
            "-publishers", str(cell.clients), "-rate", str(cell.rate)]


# ---------------------------------------------------------------- parsing

_SECOND = re.compile(r"^\[(\d+)s\]\s+sent: \d+/s\s+recv: (\d+)/s", re.M)
_LAT = re.compile(r"^Consumer latency\s+p50=(\S+)\s+p75=\S+\s+p95=\S+\s+p99=(\S+)", re.M)


def parse_duration_ms(text):
    for suffix, scale in (("µs", 1e-3), ("us", 1e-3), ("ms", 1.0), ("s", 1000.0)):
        if text.endswith(suffix):
            return float(text[:-len(suffix)]) * scale
    raise ValueError(f"unparseable duration {text!r}")


def _int(pattern, text):
    m = re.search(pattern, text, re.M)
    return int(m.group(1)) if m else None


def _num(pattern, text):
    m = re.search(pattern, text, re.M)
    return float(m.group(1)) if m else None


def parse_perftest(text, skip_s):
    """Parses perftest stdout. consume_rate is the median of per-second recv from [skip_s]."""
    series = [(int(s), int(r)) for s, r in _SECOND.findall(text)]
    steady = [r for s, r in series if s >= skip_s]
    out = {
        "recv_series": [r for _, r in series],
        "published": _int(r"^Published : (\d+) total", text),
        "delivered": _int(r"^Delivered : (\d+) total", text),
        "lost": _int(r"^Lost\s+: (\d+) ", text),
        "confirmed": _int(r"^Confirmed : (\d+) total", text),
        "unconfirmed": _int(r"unconfirmed: (\d+),", text),
        "nacked": _int(r"nacked: (\d+)\)", text),
        "duplicates": _int(r"^Reconcile : .*duplicates (\d+)", text),
        "publish_rate": _num(r"^Confirmed : \d+ total\s+\|\s+(\d+) avg/s", text),
        "consume_rate": statistics.median(steady) if steady else None,
        "e2e_rate": _num(r"^Consumed\s+: \d+ in window\s+\|\s+(\d+) avg/s", text),
        "p50_ms": None,
        "p99_ms": None,
        "fail_lines": re.findall(r"^FAIL: .*$", text, re.M),
    }
    if (m := _LAT.search(text)):
        out["p50_ms"], out["p99_ms"] = parse_duration_ms(m.group(1)), parse_duration_ms(m.group(2))
    if (prefill := _num(r"^Median recv\s+: (\d+)/s", text)) is not None:
        out["consume_rate"] = prefill
        out["e2e_rate"] = _num(r"^Consume-only : \d+ in [\d.]+s \| (\d+)/s", text)
    return out


def parse_mqtt(text):
    data = json.loads(text.strip().splitlines()[-1])
    return {
        "publish_rate": data["confirmed_rate"], "consume_rate": data["delivered_rate"],
        "e2e_rate": data["end_to_end_rate"], "p50_ms": data["p50_ms"], "p99_ms": data["p99_ms"],
        "missing": data["missing"], "duplicates": data["duplicates"], "reordered": data["reordered"],
        "drained": data["drained"], "raw": data,
    }


def parse_mem_block(text):
    """One sampler block: VmRSS lines of the broker process plus cgroup memory.current."""
    rss = [int(k) for k in re.findall(r"^VmRSS:\s+(\d+) kB", text, re.M)]
    cg = re.findall(r"^cgroup (\d+)$", text, re.M)
    return {"rss_kib": sum(rss) if rss else None, "cgroup_bytes": int(cg[0]) if cg else None}


def gate(proto, exit_code, parsed):
    """Returns the reasons a run is invalid (empty when it passes)."""
    reasons = [] if exit_code == 0 else [f"exit {exit_code}"]
    if parsed is None:
        return reasons + ["unparseable output"]
    if proto == "amqp":
        for key in ("lost", "unconfirmed", "nacked", "duplicates"):
            if parsed.get(key):
                reasons.append(f"{key} {parsed[key]}")
        reasons += parsed.get("fail_lines", [])
    else:
        for key in ("missing", "duplicates", "reordered"):
            if parsed.get(key):
                reasons.append(f"{key} {parsed[key]}")
        if not parsed.get("drained"):
            reasons.append("not drained")
    return reasons


# ---------------------------------------------------------------- aggregation

def describe(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    mean = statistics.fmean(values)
    cv = statistics.stdev(values) / mean if len(values) > 1 and mean else 0.0
    return {"n": len(values), "median": statistics.median(values), "min": values[0], "max": values[-1],
            "cv": cv, "values": values}


def aggregate(rows):
    """{cell: {broker: {"ok": n, "failed": [reasons], metric: describe()}}} over valid runs."""
    out = {}
    for row in rows:
        slot = out.setdefault(row["cell"], {}).setdefault(row["broker"], {"ok": 0, "failed": [], "_rows": []})
        if row["valid"]:
            slot["ok"] += 1
            slot["_rows"].append(row["metrics"])
        else:
            slot["failed"].append(f"run {row['run']}: {'; '.join(row['reasons'])}")
    for brokers in out.values():
        for slot in brokers.values():
            rows_ = slot.pop("_rows")
            for metric in (*METRICS, *SECONDARY):
                slot[metric] = describe([r.get(metric) for r in rows_])
    return out


def verdict(metric, sq, rmq, scored):
    higher, _ = METRICS[metric]
    ratio = sq / rmq if rmq else None
    if ratio is None:
        return ratio, "n/a"
    advantage = ratio if higher else (1 / ratio if ratio else float("inf"))
    word = "WIN" if advantage > WIN else "LOSS" if advantage < LOSS else "TIE"
    return ratio, word if scored else f"{word} (sat)"


def compare(cells, agg):
    """One comparison row per cell and metric, plus the win/loss tally of scored rows."""
    rows, tally = [], {"WIN": 0, "LOSS": 0, "TIE": 0, "FAIL": 0}
    for cell in cells:
        brokers = agg.get(cell.name)
        if not brokers:
            continue
        sq, rmq = brokers.get("sq"), brokers.get("rmq")
        failed = [b for b, s in (("sq", sq), ("rmq", rmq)) if s and s["failed"]]
        for metric in cell.metrics():
            a = sq and sq.get(metric)
            b = rmq and rmq.get(metric)
            scored = not metric.endswith("_ms") or cell.capped
            row = {"cell": cell.name, "metric": metric, "sq": a, "rmq": b, "ratio": None,
                   "verdict": "n/a", "overlap": False, "failed": failed}
            if a and b:
                row["ratio"], row["verdict"] = verdict(metric, a["median"], b["median"], scored)
                row["overlap"] = a["min"] <= b["max"] and b["min"] <= a["max"]
            if failed:
                row["verdict"] = "FAIL " + ",".join(failed)
            key = row["verdict"].split()[0]
            if key in tally and (scored or key == "FAIL"):
                tally[key] += 1
            rows.append(row)
    return rows, tally


def _fmt(stat, metric):
    if not stat:
        return "-"
    digits = 2 if metric.endswith("_ms") else 0
    f = lambda v: f"{v:,.{digits}f}"
    return f"{f(stat['median'])} [{f(stat['min'])}-{f(stat['max'])}] cv {stat['cv'] * 100:.0f}% n={stat['n']}"


def render_markdown(meta, rows, tally, agg):
    out = [f"# StrangeQ vs RabbitMQ matrix ({meta.get('started', '?')})", ""]
    out += [f"- git {meta.get('git_sha')}{' (dirty)' if meta.get('git_dirty') else ''}; image {IMAGE} "
            f"{meta.get('image_id', '?')}; StrangeQ binary sha256 {meta.get('sq_sha256', '?')}",
            f"- runs per cell {meta.get('runs')}; broker order alternates per pass; fresh containers and volumes per run",
            f"- RSS: peak VmRSS of the broker process (StrangeQ amqp-server, RabbitMQ beam.smp), sampled each second "
            "with docker exec; cluster cells sum the per-node peaks. cgroup memory.current (includes page cache) is "
            "recorded as a secondary column in the jsonl and is not scored.",
            "- Latency (p50/p99) is publish-to-consume from perftest's nanosecond body stamps or mqtt-window-bench; "
            "it is scored only on rate-capped cells. Uncapped latency is marked (sat): at saturation, not scored.",
            "- Cluster: the 3 containers of each broker share node 1's network namespace (peers over loopback, "
            "plaintext, no TLS; StrangeQ requires numeric loopback for plaintext peers). Cpusets "
            f"{' / '.join(meta.get('cluster_cpusets', []))} for both brokers; the client connects to node 1. "
            f"Host CPUs {meta.get('host', {}).get('hw_ncpu')}, Docker VM CPUs {meta.get('host', {}).get('vm_ncpu')}.",
            f"- {SETTINGS_NOTE}",
            f"- Verdict: SQ/RMQ ratio of medians (inverted for lower-is-better metrics); WIN > {WIN}, LOSS < {LOSS}. "
            "overlap = the two brokers' run ranges intersect.",
            "", f"**Tally (scored rows): {tally['WIN']} WIN, {tally['LOSS']} LOSS, {tally['TIE']} TIE, "
            f"{tally['FAIL']} FAIL**", "",
            "| cell | metric | StrangeQ median [min-max] | RabbitMQ median [min-max] | SQ/RMQ | verdict | overlap |",
            "|---|---|---|---|---:|---|---|"]
    for r in rows:
        ratio = f"{r['ratio']:.2f}" if r["ratio"] is not None else "-"
        out.append(f"| {r['cell']} | {r['metric']} | {_fmt(r['sq'], r['metric'])} | {_fmt(r['rmq'], r['metric'])} "
                   f"| {ratio} | {r['verdict']} | {'yes' if r['overlap'] else ''} |")
    failures = [(c, b, f) for c, bs in agg.items() for b, s in bs.items() for f in s["failed"]]
    if failures:
        out += ["", "## Failed runs (excluded from the statistics)", ""]
        out += [f"- {c} {b}: {f}" for c, b, f in failures]
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------- docker plumbing

def sh(*args, check=False, timeout=300, **kw):
    r = subprocess.run([str(a) for a in args], capture_output=True, text=True, timeout=timeout, **kw)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(map(str, args))}: exit {r.returncode}: {r.stderr.strip()[-500:]}")
    return r


class Docker:
    """Tracks every container and volume it creates so cleanup removes exactly those."""

    def __init__(self):
        self.containers, self.volumes = [], []

    def volume(self, name):
        sh("docker", "volume", "create", name, check=True)
        self.volumes.append(name)
        return name

    def run(self, name, args):
        self.containers.append(name)
        sh("docker", "run", "-d", "--name", name, *args, check=True)

    def oneshot(self, args):
        sh("docker", "run", "--rm", *args, check=True, timeout=120)

    def remove_all(self):
        for name in reversed(self.containers):
            sh("docker", "rm", "-fv", name)
        for vol in reversed(self.volumes):
            sh("docker", "volume", "rm", "-f", vol)
        self.containers, self.volumes = [], []


def container_args(name, cpuset, volume, mount, ports=(), netns=None):
    args = ["--platform", "linux/arm64", "--cpuset-cpus", cpuset, "--memory", "2g", "--memory-swap", "2g",
            "-v", f"{volume}:{mount}"]
    if netns:
        args += ["--network", f"container:{netns}"]
    for host, inner in ports:
        args += ["-p", f"127.0.0.1:{host}:{inner}"]
    return args


SAMPLER = ("while :; do for d in /proc/[0-9]*; do case \"$(cat $d/comm 2>/dev/null)\" in "
           "amqp-server|beam.smp) grep VmRSS $d/status;; esac; done; "
           "echo cgroup $(cat /sys/fs/cgroup/memory.current); echo ---; sleep 1; done")


class MemSampler:
    """Streams one sampler per container; peak RSS is the sum of per-container peaks."""

    def __init__(self, containers):
        self.peaks = {c: {"rss_kib": 0, "cgroup_bytes": 0, "samples": 0} for c in containers}
        self.procs = [(c, subprocess.Popen(["docker", "exec", c, "sh", "-c", SAMPLER], stdout=subprocess.PIPE,
                                           stderr=subprocess.DEVNULL, text=True)) for c in containers]
        self.threads = [threading.Thread(target=self._read, args=pc, daemon=True) for pc in self.procs]
        for t in self.threads:
            t.start()

    def _read(self, container, proc):
        block = []
        for line in proc.stdout:
            if line.strip() != "---":
                block.append(line)
                continue
            sample, block = parse_mem_block("".join(block)), []
            peak = self.peaks[container]
            if sample["rss_kib"]:
                peak["rss_kib"] = max(peak["rss_kib"], sample["rss_kib"])
                peak["samples"] += 1
            if sample["cgroup_bytes"]:
                peak["cgroup_bytes"] = max(peak["cgroup_bytes"], sample["cgroup_bytes"])

    def stop(self):
        for _, proc in self.procs:
            proc.kill()
            proc.wait()
        for t in self.threads:
            t.join(timeout=5)
        if any(p["samples"] == 0 for p in self.peaks.values()):
            return {"rss_peak_mib": None, "cgroup_peak_mib": None, "per_node": self.peaks}
        return {"rss_peak_mib": sum(p["rss_kib"] for p in self.peaks.values()) / 1024,
                "cgroup_peak_mib": sum(p["cgroup_bytes"] for p in self.peaks.values()) / MIB,
                "per_node": self.peaks}


def wait_for(predicate, timeout, what):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"timed out waiting for {what}")


def http_ok(port, path):
    with urlopen(f"http://127.0.0.1:{port}{path}", timeout=2) as r:
        return r.status == 200


def tcp_open(port):
    with socket.create_connection(("127.0.0.1", port), timeout=1):
        return True


# ---------------------------------------------------------------- broker configs

def sq_config(durability, amqp_port, telemetry_port, cluster, mqtt=False):
    cfg = {"network": {"address": f"0.0.0.0:{amqp_port}"},
           "storage": {"path": "/data", "durability": durability},
           "telemetry": {"enabled": True, "address": "0.0.0.0", "port": telemetry_port},
           "cluster": cluster}
    if mqtt:
        cfg["security"] = {"authenticationenabled": True, "authenticationfilepath": "/auth.json"}
        cfg["mqtt"] = {"enabled": True, "address": "0.0.0.0:1883"}
        cfg["management"] = {"enabled": True, "address": "0.0.0.0", "port": 15672}
    return json.dumps(cfg, indent=2)  # YAML is a JSON superset


def sq_cluster_section(node, nodes=3):
    return {"id": "bm", "node_id": node, "peer_address": f"127.0.0.1:{7000 + node}",
            "seeds": [f"{i}@127.0.0.1:{7000 + i}" for i in range(1, nodes + 1)],
            "token_file": "/token", "allow_loopback_plaintext": True}


def rmq_config(amqp_port, mqtt=False, cluster_nodes=()):
    lines = [f"listeners.tcp.default = {amqp_port}", "vm_memory_high_watermark.absolute = 1228MiB"]
    if mqtt:
        lines += ["mqtt.listeners.tcp.default = 1883", "mqtt.allow_anonymous = false", "web_mqtt.tcp.port = 15675",
                  "web_mqtt.ws_path = /mqtt", f"default_user = {BENCH_USER}", f"default_pass = {BENCH_PASS}"]
    if cluster_nodes:
        lines.append("cluster_formation.peer_discovery_backend = classic_config")
        lines += [f"cluster_formation.classic_config.nodes.{i} = {n}" for i, n in enumerate(cluster_nodes, 1)]
    return "\n".join(lines) + "\n"


ACL_SCRIPT = r"""use IO::Socket::INET;
my $b='{"tags":["administrator"],"permissions":{"/":{"configure":".*","write":".*","read":".*"}},"topic_acls":[{"action":"all","permission":"allow","topic":"%TOPIC%"}]}';
my $a='%BASIC%';
my $s=IO::Socket::INET->new(PeerAddr=>'127.0.0.1:15672') or die "connect: $!";
print $s "PUT /api/strangeq/auth/users/%USER% HTTP/1.0\r\nHost: x\r\nAuthorization: Basic $a\r\nContent-Type: application/json\r\nContent-Length: ".length($b)."\r\n\r\n$b";
my $r=join('',<$s>); print $r; exit($r =~ m{^HTTP/1\.\d 2\d\d} ? 0 : 1);
"""


# ---------------------------------------------------------------- the runner

class Runner:
    def __init__(self, args):
        self.args = args
        self.out = Path(args.out).resolve()
        self.work = self.out / ".work"
        self.raw = self.out / "raw"
        self.docker = Docker()
        self.ports = {"amqp": args.port_base, "mqtt": args.port_base + 1, "telemetry": args.port_base + 10}
        self.tree = Path(__file__).resolve().parent.parent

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
        for tool in ("perftest", "mqtt-window-bench"):
            sh("go", "build", "-o", self.work / tool, f"./cmd/{tool}", cwd=self.tree, check=True, timeout=600)
        hashed = htpasswd_hash(BENCH_PASS)
        (self.work / "auth.json").write_text(json.dumps({"users": [{
            "username": BENCH_USER, "password_hash": hashed, "tags": ["administrator"],
            "vhost_permissions": [{"vhost": "/", "permission": {"configure": ".*", "write": ".*", "read": ".*"}}]}]}))
        (self.work / "acl.pl").write_text(acl_script())
        (self.work / "token").write_text(secrets.token_urlsafe(32))
        (self.work / "enabled_plugins_amqp").write_text("[].\n")
        (self.work / "enabled_plugins_mqtt").write_text("[rabbitmq_mqtt,rabbitmq_web_mqtt].\n")
        image = json.loads(sh("docker", "image", "inspect", IMAGE, check=True).stdout)[0]
        rmq_version = next((e.split("=", 1)[1] for e in image["Config"]["Env"] if e.startswith("RABBITMQ_VERSION=")), None)
        git = lambda *a: sh("git", *a, cwd=self.tree).stdout.strip()
        meta = {
            "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "runs": self.args.runs,
            "git_sha": git("rev-parse", "HEAD"), "git_dirty": bool(git("status", "--porcelain", "--", ".")),
            "go": sh("go", "version").stdout.strip(), "image": IMAGE, "image_id": image["Id"],
            "image_digests": image.get("RepoDigests"), "rabbitmq_version": rmq_version,
            "sq_sha256": sha256(self.work / "amqp-server-linux"),
            "perftest_sha256": sha256(self.work / "perftest"),
            "mqtt_bench_sha256": sha256(self.work / "mqtt-window-bench"),
            "host": {"model": sh("sysctl", "-n", "hw.model").stdout.strip(),
                     "hw_ncpu": int(sh("sysctl", "-n", "hw.ncpu", check=True).stdout),
                     "vm_ncpu": int(sh("docker", "info", "--format", "{{.NCPU}}", check=True).stdout),
                     "docker":sh("docker", "info", "--format", "{{.Name}} {{.OperatingSystem}} {{.NCPU}} cpus {{.MemTotal}} bytes").stdout.strip()},
            "settings": SETTINGS_NOTE, "amqp_base": AMQP_BASE, "mqtt_base": MQTT_BASE,
            "cluster_cpusets": self.args.cluster_cpusets, "duration_s": self.args.duration,
            "mqtt_duration_s": self.args.mqtt_duration, "prefill_scale": self.args.prefill_scale,
            "configs": {
                "sq_single_amqp": sq_config("process", 5672, 9419, {"local": True, "shards": 32}),
                "sq_single_mqtt": sq_config("process", 5672, 9419, {"local": True, "shards": 32}, mqtt=True),
                "sq_cluster_node1": sq_config("barrier", 5672, 9419, sq_cluster_section(1)),
                "rmq_single_amqp": rmq_config(5672), "rmq_single_mqtt": rmq_config(5672, mqtt=True),
                "rmq_cluster_node1": rmq_config(5672, cluster_nodes=rmq_nodes()),
            },
        }
        meta_path = self.out / "meta.json"
        if not meta_path.exists():
            meta_path.write_text(json.dumps(meta, indent=2))
        return meta

    # -- brokers
    def start(self, broker, cell, tag):
        """Starts fresh containers for one run and returns their names (node 1 first)."""
        if cell.topology == "single":
            return [self._start_sq_single(tag, cell) if broker == "sq" else self._start_rmq_single(tag, cell)]
        return self._start_sq_cluster(tag) if broker == "sq" else self._start_rmq_cluster(tag)

    def _write(self, name, text):
        path = self.work / name
        path.write_text(text)
        return path

    def _start_sq_single(self, tag, cell):
        mqtt = cell.proto == "mqtt"
        name, vol = f"{PREFIX}{tag}", self.docker.volume(f"{PREFIX}{tag}-vol")
        conf = self._write(f"{tag}.yaml", sq_config("process", 5672, 9419, {"local": True, "shards": 32}, mqtt=mqtt))
        ports = [(self.ports["amqp"], 5672), (self.ports["telemetry"], 9419)] + ([(self.ports["mqtt"], 1883)] if mqtt else [])
        args = container_args(name, "0-3", vol, "/data", ports)
        args += ["-v", f"{self.work / 'amqp-server-linux'}:/amqp-server:ro", "-v", f"{conf}:/sq.yaml:ro"]
        if mqtt:
            args += ["-v", f"{self.work / 'auth.json'}:/auth.json:ro", "-v", f"{self.work / 'acl.pl'}:/acl.pl:ro"]
        self.docker.run(name, args + ["--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml"])
        wait_for(lambda: http_ok(self.ports["telemetry"], "/health"), 120, f"{name} /health")
        if mqtt:
            r = sh("docker", "exec", name, "perl", "/acl.pl")
            if r.returncode:
                raise RuntimeError(f"topic ACL provisioning failed: {r.stdout[-300:]} {r.stderr[-300:]}")
            wait_for(lambda: tcp_open(self.ports["mqtt"]), 60, f"{name} mqtt listener")
        return name

    def _rmq_ready(self, name, node=None):
        def ready():
            r = sh(*rabbitmqctl(name, *(["-n", node] if node else []), "await_startup", "--timeout", "2"),
                   timeout=30)
            if r.returncode:
                if sh("docker", "inspect", "-f", "{{.State.Running}}", name).stdout.strip() != "true":
                    raise RuntimeError(f"{name} exited: {sh('docker', 'logs', '--tail', '40', name).stdout}")
                return False
            return True
        wait_for(ready, 180, f"{name} await_startup")

    def _start_rmq_single(self, tag, cell):
        mqtt = cell.proto == "mqtt"
        name, vol = f"{PREFIX}{tag}", self.docker.volume(f"{PREFIX}{tag}-vol")
        conf = self._write(f"{tag}.conf", rmq_config(5672, mqtt=mqtt))
        plugins = self.work / ("enabled_plugins_mqtt" if mqtt else "enabled_plugins_amqp")
        ports = [(self.ports["amqp"], 5672)] + ([(self.ports["mqtt"], 1883)] if mqtt else [])
        args = container_args(name, "0-3", vol, "/var/lib/rabbitmq", ports)
        args += ["-v", f"{conf}:/etc/rabbitmq/conf.d/90-bm.conf:ro", "-v", f"{plugins}:/etc/rabbitmq/enabled_plugins:ro"]
        self.docker.run(name, args + [IMAGE])
        self._rmq_ready(name)
        if mqtt:
            wait_for(lambda: tcp_open(self.ports["mqtt"]), 60, f"{name} mqtt listener")
        return name

    def _start_sq_cluster(self, tag):
        names = [f"{PREFIX}{tag}-n{i}" for i in (1, 2, 3)]
        tports = [self.ports["telemetry"] + i for i in range(3)]
        bin_mount = ["-v", f"{self.work / 'amqp-server-linux'}:/amqp-server:ro", "-v", f"{self.work / 'token'}:/token:ro"]
        for i, name in enumerate(names, 1):
            vol = self.docker.volume(f"{name}-vol")
            conf = self._write(f"{name}.yaml", sq_config("barrier", 5671 + i, 9418 + i, sq_cluster_section(i)))
            mounts = bin_mount + ["-v", f"{conf}:/sq.yaml:ro"]
            self.docker.oneshot(["--platform", "linux/arm64", "--network", "none", "-v", f"{vol}:/data", *mounts,
                                 "--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml", "--initialize-cluster"])
            ports = ([(self.ports["amqp"], 5672)] + [(p, 9419 + k) for k, p in enumerate(tports)]) if i == 1 else []
            args = container_args(name, self.args.cluster_cpusets[i - 1], vol, "/data", ports,
                                  netns=None if i == 1 else names[0])
            self.docker.run(name, args + mounts + ["--entrypoint", "/amqp-server", IMAGE, "--config", "/sq.yaml"])
        for port in tports:
            wait_for(lambda p=port: http_ok(p, "/health"), 180, f"StrangeQ cluster node /health on {port}")
        return names

    def _start_rmq_cluster(self, tag):
        names = [f"{PREFIX}{tag}-n{i}" for i in (1, 2, 3)]
        nodes = rmq_nodes()
        cookie = secrets.token_hex(20)
        for i, name in enumerate(names, 1):
            vol = self.docker.volume(f"{name}-vol")
            self.docker.oneshot(["--platform", "linux/arm64", "--network", "none", "-v", f"{vol}:/var/lib/rabbitmq",
                                 "--entrypoint", "sh", IMAGE, "-c",
                                 f"umask 077; printf %s {cookie} > /var/lib/rabbitmq/.erlang.cookie && "
                                 "chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie"])
            conf = self._write(f"{name}.conf", rmq_config(5671 + i, cluster_nodes=nodes))
            ports = [(self.ports["amqp"], 5672)] if i == 1 else []
            args = container_args(name, self.args.cluster_cpusets[i - 1], vol, "/var/lib/rabbitmq", ports,
                                  netns=None if i == 1 else names[0])
            args += ["-e", f"RABBITMQ_NODENAME={nodes[i - 1]}", "-e", f"RABBITMQ_DIST_PORT={25671 + i}",
                     "-v", f"{conf}:/etc/rabbitmq/conf.d/90-bm.conf:ro",
                     "-v", f"{self.work / 'enabled_plugins_amqp'}:/etc/rabbitmq/enabled_plugins:ro"]
            self.docker.run(name, args + [IMAGE])
        for name, node in zip(names, nodes):
            self._rmq_ready(name, node)

        def formed():
            r = sh(*rabbitmqctl(names[0], "-n", nodes[0], "cluster_status", "--formatter", "json"))
            return r.returncode == 0 and len(json.loads(r.stdout).get("running_nodes", [])) == 3
        wait_for(formed, 120, "RabbitMQ 3-node cluster formation")
        return names

    def placement(self, broker, names):
        """Queue placement after a cluster run, recorded for the reader."""
        if broker == "rmq":
            return sh(*rabbitmqctl(names[0], "-n", rmq_nodes()[0], "list_queues", "-q",
                                   "name", "type", "leader", "members")).stdout.strip()
        return None

    # -- one run
    def run_once(self, cell, broker, run):
        tag = f"{cell.name}-{broker}-r{run}"
        row = {"cell": cell.name, "broker": broker, "run": run, "load1_start": os.getloadavg()[0],
               "disk_free_start_gib": disk_free_gib(), "t_start": time.time()}
        try:
            names = self.start(broker, cell, tag)
            sampler = MemSampler(names)
            try:
                proc = self._client(cell)
            finally:
                mem = sampler.stop()
            row["placement"] = self.placement(broker, names) if cell.topology == "cluster" else None
            (self.raw / f"{tag}.txt").write_text(proc.stdout + "\n--- stderr ---\n" + proc.stderr)
            parsed = None
            try:
                if cell.proto == "amqp":
                    parsed = parse_perftest(proc.stdout, skip_s=6 if self._duration(cell) >= 12 else 1)
                else:
                    parsed = parse_mqtt(proc.stdout)
            except (ValueError, KeyError, IndexError):
                pass
            row["exit"] = proc.returncode
            row["reasons"] = gate(cell.proto, proc.returncode, parsed)
            if mem["rss_peak_mib"] is None:
                row["reasons"].append("no RSS samples")
            row["metrics"] = {**{k: (parsed or {}).get(k) for k in METRICS if k != "rss_peak_mib"},
                              "rss_peak_mib": mem["rss_peak_mib"], "cgroup_peak_mib": mem["cgroup_peak_mib"]}
            row["mem_per_node"] = mem["per_node"]
            row["parsed"] = {k: v for k, v in (parsed or {}).items() if k != "raw"}
            row["cmdline"] = proc.args
        except (RuntimeError, subprocess.TimeoutExpired) as e:
            row.update(exit=None, reasons=[f"harness: {e}"[:800]], metrics={})
        finally:
            self.docker.remove_all()
        row.update(valid=not row["reasons"], load1_end=os.getloadavg()[0], disk_free_end_gib=disk_free_gib(),
                   t_end=time.time())
        with open(self.out / "results.jsonl", "a") as f:
            f.write(json.dumps(row) + "\n")
        print(f"{tag}: {'ok' if row['valid'] else 'FAIL ' + '; '.join(row['reasons'])} "
              f"{ {k: round(v, 2) for k, v in row['metrics'].items() if isinstance(v, (int, float))} }", flush=True)
        return row

    def _duration(self, cell):
        return self.args.mqtt_duration if cell.proto == "mqtt" else self.args.duration

    def _client(self, cell):
        if cell.proto == "amqp":
            url = f"amqp://guest:guest@127.0.0.1:{self.ports['amqp']}/"
            cmd = [self.work / "perftest", *perftest_args(cell, url, self.args.duration, self.args.prefill_scale)]
            env = os.environ
        else:
            cmd = [self.work / "mqtt-window-bench",
                   *mqtt_args(cell, f"127.0.0.1:{self.ports['mqtt']}", self.args.mqtt_duration)]
            env = dict(os.environ, MQTT_BENCH_USERNAME=BENCH_USER, MQTT_BENCH_PASSWORD=BENCH_PASS)
        return subprocess.run([str(c) for c in cmd], capture_output=True, text=True, env=env,
                              timeout=PREFILL_CAP + self._duration(cell) + 900)

    def cleanup(self):
        self.docker.remove_all()
        shutil.rmtree(self.work, ignore_errors=True)


def acl_script():
    """The image's perl has no MIME::Base64, so the Basic credential is encoded here."""
    basic = base64.b64encode(f"{BENCH_USER}:{BENCH_PASS}".encode()).decode()
    return ACL_SCRIPT.replace("%TOPIC%", MQTT_TOPIC_ACL).replace("%USER%", BENCH_USER).replace("%BASIC%", basic)


def rabbitmqctl(name, *args):
    """Runs rabbitmqctl as the rabbitmq user: as root it would create a root-owned
    ~/.erlang.cookie in /var/lib/rabbitmq before the broker does, and the broker then
    fails with eacces reading it."""
    return ["docker", "exec", "-u", "rabbitmq", name, "rabbitmqctl", *args]


def rmq_nodes():
    return [f"rabbit{i}@localhost" for i in (1, 2, 3)]


def htpasswd_hash(password):
    r = sh("htpasswd", "-nbBC", "10", "x", password, check=True)
    return r.stdout.strip().split(":", 1)[1]


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def disk_free_gib():
    root = "/System/Volumes/Data" if os.path.isdir("/System/Volumes/Data") else "/"
    return round(shutil.disk_usage(root).free / 2**30, 1)


def pass_order(run):
    return ("sq", "rmq") if run % 2 else ("rmq", "sq")


def select_cells(pattern):
    rx = re.compile(pattern)
    return [c for c in build_cells() if rx.search(c.name)]


def summarize(out, cells):
    out = Path(out)
    rows = [json.loads(l) for l in (out / "results.jsonl").read_text().splitlines() if l.strip()]
    meta = json.loads((out / "meta.json").read_text()) if (out / "meta.json").exists() else {}
    names = {r["cell"] for r in rows}
    agg = aggregate(rows)
    cmp_rows, tally = compare([c for c in cells if c.name in names], agg)
    text = render_markdown(meta, cmp_rows, tally, agg)
    (out / "summary.md").write_text(text)
    return text


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    lst = sub.add_parser("list", help="print the cells")
    lst.add_argument("--cells", default=".", help="regex over cell names")
    run = sub.add_parser("run", help="run the matrix")
    run.add_argument("--out", required=True, help="result directory (raw/, results.jsonl, summary.md, meta.json)")
    run.add_argument("--runs", type=int, default=6)
    run.add_argument("--cells", default=".", help="regex over cell names")
    run.add_argument("--duration", type=int, default=20, help="AMQP publish window, seconds")
    run.add_argument("--mqtt-duration", type=int, default=12)
    run.add_argument("--prefill-scale", type=float, default=1.0, help="scale consume-only prefill counts")
    run.add_argument("--port-base", type=int, default=47672)
    run.add_argument("--cluster-cpusets", nargs=3, default=["0-3", "4-7", "8-11"])
    sm = sub.add_parser("summarize", help="re-render summary.md from results.jsonl")
    sm.add_argument("--out", required=True)
    args = p.parse_args(argv)

    if args.cmd == "list":
        for c in select_cells(args.cells):
            print(json.dumps(asdict(c)))
        return 0
    if args.cmd == "summarize":
        print(summarize(args.out, build_cells()))
        return 0

    cells = select_cells(args.cells)
    if not cells:
        raise SystemExit("no cells match")
    runner = Runner(args)
    atexit.register(runner.cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    runner.prepare()
    for run_idx in range(1, args.runs + 1):  # pass-outer: drift spreads over every cell
        for cell in cells:
            for broker in pass_order(run_idx):
                runner.run_once(cell, broker, run_idx)
    print(summarize(args.out, build_cells()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
