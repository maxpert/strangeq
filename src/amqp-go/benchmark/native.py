#!/usr/bin/env python3
"""Native macOS head-to-head: StrangeQ vs a Homebrew RabbitMQ, no VM and no container.

  python3 benchmark/native.py build     --out DIR
  python3 benchmark/native.py block     --out DIR --cell NAME --block N [--deadline-s 280]
  python3 benchmark/native.py summarize --out DIR
  python3 benchmark/native.py cleanup   --out DIR

The cells, client flags, warm-up, window, queue arguments and MQTT settings are matrix.py's; only
the placement differs. Every broker is a plain process on 127.0.0.1 with its own ports and data
directory under DIR/.data (removed when its block ends), so no hypervisor sits between a broker
and the disk. A block is one invocation and fits one 300 s lock hold:

  single node  both brokers up; segments SQ RMQ RMQ SQ (odd blocks) or RMQ SQ SQ RMQ (even);
  cluster      SQ SQ | RMQ RMQ on a fresh 3-node cluster per half, mirrored on even blocks.

macOS cannot pin CPUs, so nothing is pinned: every broker process and the client see all cores.
Each segment instead records the host's CPU (top), every broker process's CPU seconds and RSS
(ps), the bytes the whole disk moved (iostat -I) and the busiest processes that are not part of
the benchmark. A segment in which those used NOISE_CORES or more is flagged host-noise. See
benchmark/README.md ("Native macOS runner").
"""

import argparse
import atexit
import base64
import contextlib
import ctypes
import dataclasses
import json
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
from urllib.request import Request, urlopen

import matrix as mx

RMQ_SBIN = Path(os.environ.get("NATIVE_RMQ_SBIN", "/opt/homebrew/opt/rabbitmq/sbin"))
EPMD_PORT = 46299  # a private epmd: these nodes never meet another agent's Erlang nodes
# node i of a broker listens on base + i; RabbitMQ's distribution port is "dist"
PORTS = {"sq": {"amqp": 46100, "telemetry": 46110, "mqtt": 46120, "ws": 46130, "mgmt": 46140, "peer": 46150},
         "rmq": {"amqp": 46200, "telemetry": 46210, "mqtt": 46220, "ws": 46230, "mgmt": 46240, "dist": 46250}}
# The Mac's SSD takes about 3.2 GB/s for 5 s and then 0.64 GB/s (fair-1, natively): the fast region
# refills at the slow rate, 1.6 s per GiB. A segment is followed by that long per GiB the disk moved.
COOL_S_PER_GIB, COOL_CAP_S = 1.6, 30
NOISE_CORES = mx.HOST_NOISE_CORES
OWN_COMMANDS = ("kernel_task", "top", "perftest", "mqtt-window-benc", "epmd", "erl_child_setup", "inet_gethost",
                "iostat", "ps")
SEGMENTS_PER_HALF = 2


def port(kind, what, node=1):
    return PORTS[kind][what] + node


def node_ports(kind):
    """The ports the client and the driver dial: node 1's, plus every node's telemetry."""
    return {"amqp": port(kind, "amqp"), "mqtt": port(kind, "mqtt"), "ws": port(kind, "ws"),
            "mgmt": port(kind, "mgmt"), "amqp3": port(kind, "amqp", 3),
            "telemetry": [port(kind, "telemetry", i) for i in (1, 2, 3)]}


# ---------------------------------------------------------------- broker configs

def sq_native_config(topology, node, data, work, mqtt, stage_sample=None, std=False):
    """matrix.sq_config with the container's paths and shared-namespace ports replaced by this
    node's own, and the memory alarm in RabbitMQ's absolute form: natively there is no 2 GiB cgroup
    for the relative watermark to scale, so both brokers get the same 1228 MiB. std: each broker's
    own default alarm (both 0.6 of host memory) instead. stage_sample sets the per-message stage
    trace rate (one in N, 0 off); None keeps the broker's default."""
    if topology == "single":
        cluster, durability = {"local": True, "shards": 32}, "process"
    else:
        cluster, durability = mx.sq_cluster_section(node), "barrier"
        cluster["peer_address"] = f"127.0.0.1:{port('sq', 'peer', node)}"
        cluster["seeds"] = [f"{i}@127.0.0.1:{port('sq', 'peer', i)}" for i in (1, 2, 3)]
        cluster["token_file"] = str(work / "token")
    cfg = json.loads(mx.sq_config(durability, port("sq", "amqp", node), port("sq", "telemetry", node), cluster,
                                  mqtt=mqtt, node=node))
    cfg["network"]["address"] = f"127.0.0.1:{port('sq', 'amqp', node)}"
    cfg["storage"]["path"] = str(data)
    cfg["telemetry"]["address"] = "127.0.0.1"
    if stage_sample is not None:
        cfg["telemetry"]["stagesample"] = stage_sample
    if std:
        del cfg["resourcealarms"]
    else:
        del cfg["resourcealarms"]["memoryhighwatermark"]
        cfg["resourcealarms"]["memoryhighwatermarkabsolute"] = mx.RMQ_WATERMARK
    if mqtt:
        cfg["security"]["authenticationfilepath"] = str(work / "auth.json")
        cfg["mqtt"].update(address=f"127.0.0.1:{port('sq', 'mqtt', node)}", wsaddress=f"127.0.0.1:{port('sq', 'ws', node)}")
        cfg["management"].update(address="127.0.0.1", port=port("sq", "mgmt", node))
    return json.dumps(cfg, indent=2)


# std: RabbitMQ's defaults apart from what the cell needs (listener, cluster peers, the MQTT plugin's
# bench user and quorum session queues on the cluster): no absolute watermark, no Prometheus, no Web-MQTT
STD_RMQ_DROP = ("vm_memory_high_watermark.absolute", "prometheus.tcp.port", "web_mqtt.tcp.port", "web_mqtt.ws_path")


def rmq_native_config(topology, node, work, mqtt, std=False):
    """matrix.rmq_config with this node's ports and the definitions file's native path."""
    nodes = mx.rmq_nodes() if topology == "cluster" else ()
    text = mx.rmq_config(port("rmq", "amqp", node), mqtt=mqtt, cluster_nodes=nodes, node=node)
    swaps = {"prometheus.tcp.port": port("rmq", "telemetry", node),
             "mqtt.listeners.tcp.default": port("rmq", "mqtt", node),
             "web_mqtt.tcp.port": port("rmq", "ws", node),
             "load_definitions": work / "rmq-definitions.json"}
    out = []
    for line in text.splitlines():
        key = line.split(" = ")[0]
        if std and key in STD_RMQ_DROP:
            continue
        out.append(f"{key} = {swaps[key]}" if key in swaps else line)
    return "\n".join(out) + "\n"


def rmq_env(node, base, conf, plugins, topology):
    name = mx.rmq_nodes()[node - 1] if topology == "cluster" else "rabbit1@localhost"
    env = dict(os.environ, RABBITMQ_NODENAME=name, RABBITMQ_NODE_PORT=str(port("rmq", "amqp", node)),
               RABBITMQ_DIST_PORT=str(port("rmq", "dist", node)), RABBITMQ_MNESIA_BASE=str(base / "mnesia"),
               RABBITMQ_LOG_BASE=str(base / "log"), RABBITMQ_CONFIG_FILE=str(conf),
               # Homebrew's rabbitmq-env.conf sets LOG_BASE to /opt/homebrew/var/log/rabbitmq over ours
               RABBITMQ_LOGS=str(base / "log" / f"{name.split('@')[0]}.log"),
               RABBITMQ_ENABLED_PLUGINS_FILE=str(plugins), RABBITMQ_PID_FILE=str(base / "pid"),
               ERL_EPMD_PORT=str(EPMD_PORT), ERL_EPMD_ADDRESS="127.0.0.1")
    return name, env


def acl_body():
    return json.dumps({"tags": ["administrator"],
                       "permissions": {"/": {"configure": ".*", "write": ".*", "read": ".*"}},
                       "topic_acls": [{"action": "all", "permission": "allow", "topic": mx.MQTT_TOPIC_ACL}]})


def cooldown_s(nbytes, per_gib=COOL_S_PER_GIB, cap=COOL_CAP_S):
    """matrix.cooldown_s with the native rate and an adjustable cap."""
    gib = nbytes / 2 ** 30
    return 0.0 if gib < mx.COOL_MIN_GIB else min(cap, gib * per_gib)


# ---------------------------------------------------------------- host observation

def parse_cpu_time(text):
    """Seconds of ps `time`: [[DD-]HH:]MM:SS.cc."""
    days, _, rest = text.rpartition("-")
    parts = [float(x) for x in rest.split(":")]
    secs = 0.0
    for p in parts:
        secs = secs * 60 + p
    return secs + 86400 * int(days or 0)


def parse_ps(text):
    """{pid: (rss MiB, cpu seconds)} of `ps -o pid=,rss=,time=`."""
    out = {}
    for line in text.splitlines():
        f = line.split()
        if len(f) == 3:
            out[int(f[0])] = (int(f[1]) / 1024, parse_cpu_time(f[2]))
    return out


def ps(pids):
    if not pids:
        return {}
    return parse_ps(mx.sh("ps", "-o", "pid=,rss=,time=", "-p", ",".join(map(str, pids))).stdout)


class _RusageV2(ctypes.Structure):
    """struct rusage_info_v2 (sys/resource.h): the counters up to the disk I/O bytes."""
    _fields_ = [("uuid", ctypes.c_uint8 * 16)] + [(n, ctypes.c_uint64) for n in (
        "user_time", "system_time", "pkg_idle_wkups", "interrupt_wkups", "pageins", "wired_size", "resident_size",
        "phys_footprint", "proc_start_abstime", "proc_exit_abstime", "child_user_time", "child_system_time",
        "child_pkg_idle_wkups", "child_interrupt_wkups", "child_pageins", "child_elapsed_abstime",
        "diskio_bytesread", "diskio_byteswritten")]


_LIBPROC = ctypes.CDLL("/usr/lib/libproc.dylib") if sys.platform == "darwin" else None


def diskio(pids):
    """{pid: (bytes read, bytes written)} the kernel charged to each process's disk I/O (proc_pid_rusage),
    so a broker's own writes are told apart from whatever else the disk moved."""
    out = {}
    for pid in pids if _LIBPROC else ():
        r = _RusageV2()
        if _LIBPROC.proc_pid_rusage(pid, 2, ctypes.byref(r)) == 0:
            out[pid] = (r.diskio_bytesread, r.diskio_byteswritten)
    return out


def parse_iostat_total(text):
    """MiB every disk has moved since boot (`iostat -Id`, read and written)."""
    rows = [line.split() for line in text.splitlines()[2:3]]
    return sum(float(x) for x in rows[0][2::3]) if rows and rows[0] else None


DISK = os.environ.get("NATIVE_DISK", "disk0")  # the Mac's SSD; a RAM disk is another diskN and is not counted


def disk_total_mib():
    return parse_iostat_total(mx.sh("iostat", "-Id", DISK).stdout)


def parse_top(text):
    """Samples of `top -l 0 -stats pid,command,cpu`: [{idle, sys (percent), procs: [(pid, command, %cpu)]}]."""
    out = []
    for block in re.split(r"(?m)^Processes: ", text)[1:]:
        m = re.search(r"CPU usage: ([\d.]+)% user, ([\d.]+)% sys, ([\d.]+)% idle", block)
        if not m:
            continue
        procs = []
        for line in block.split("COMMAND", 1)[-1].splitlines()[1:]:
            pm = re.match(r"^(\d+)\s+(.*?)\s+([\d.]+)\s*$", line)
            if pm:
                procs.append((int(pm.group(1)), pm.group(2).strip(), float(pm.group(3))))
        out.append({"sys": float(m.group(2)), "idle": float(m.group(3)), "procs": procs})
    return out


def host_summary(samples, ncpu, own_pids):
    """{busy_cores, sys_cores, foreign_cores, foreign: {command: cores}} over top's samples after the
    first (it has no CPU deltas). Foreign: not a broker, not the client, not the driver, not the kernel."""
    samples = samples[1:]
    if not samples:
        return None
    foreign = {}
    for s in samples:
        for pid, name, pct in s["procs"]:
            if pid in own_pids or name.startswith(OWN_COMMANDS):
                continue
            foreign[name] = foreign.get(name, 0) + pct / 100 / len(samples)
    top = dict(sorted(((k, round(v, 2)) for k, v in foreign.items() if v >= 0.05), key=lambda kv: -kv[1])[:6])
    return {"busy_cores": round(sum(100 - s["idle"] for s in samples) / len(samples) / 100 * ncpu, 2),
            "sys_cores": round(sum(s["sys"] for s in samples) / len(samples) / 100 * ncpu, 2),
            "foreign_cores": round(sum(foreign.values()), 2), "foreign": top}


class Sampler:
    """While a segment runs: host CPU per process (one `top` child) and the brokers' peak RSS (ps, 1 Hz)."""

    def __init__(self, pids):
        self.pids, self.out, self.peak, self.done = list(pids), [], {}, threading.Event()
        self.top = subprocess.Popen(["top", "-l", "0", "-s", "1", "-n", "24", "-o", "cpu", "-stats", "pid,command,cpu"],
                                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.threads = [threading.Thread(target=lambda: self.out.extend(self.top.stdout), daemon=True),
                        threading.Thread(target=self._rss, daemon=True)]
        for t in self.threads:
            t.start()

    def _rss(self):
        while not self.done.wait(1.0):
            for pid, (rss, _) in ps(self.pids).items():
                self.peak[pid] = max(self.peak.get(pid, 0), rss)

    def stop(self, ncpu, own_pids):
        self.done.set()
        self.top.terminate()
        self.top.wait()
        for t in self.threads:
            t.join(3)
        return host_summary(parse_top("".join(self.out)), ncpu, set(own_pids) | {os.getpid()}), self.peak


# ---------------------------------------------------------------- broker instances

class Native:
    """One broker natively: a single node or three nodes on localhost. Owns its processes and data."""

    seq = 0

    def __init__(self, runner, kind, topology, features):
        Native.seq += 1
        self.r, self.kind, self.topology, self.features = runner, kind, topology, tuple(features)
        self.id = f"{kind}-{topology}-{Native.seq}-{int(time.time())}"
        self.nodes = (1, 2, 3) if topology == "cluster" else (1,)
        # each node's data, config and log under its own base: its own RAM disk when the segment has one per node
        self.roots = {i: runner.node_data.get(i, runner.data) / self.id for i in self.nodes}
        self.ports = node_ports(kind)
        self.procs, self.pids, self.rmq = [], [], []  # rmq: [(node name, env)]
        self.placement_recorded = False

    def start(self):
        t0 = time.monotonic()
        try:
            self._sq() if self.kind == "sq" else self._rmq()
        except BaseException:
            self.stop()
            raise
        self.start_s = time.monotonic() - t0
        return self

    def _spawn(self, argv, env, log):
        p = subprocess.Popen([str(a) for a in argv], env=env, stdout=open(log, "w"), stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL)
        self.procs.append(p)
        return p

    def _sq(self):
        mqtt, w = "mqtt" in self.features, self.r.work
        confs = []
        for i in self.nodes:
            data = self.roots[i] / f"n{i}"
            data.mkdir(parents=True)
            conf = self.roots[i] / f"n{i}.yaml"
            conf.write_text(sq_native_config(self.topology, i, data, w, mqtt, getattr(self.r, "stage_sample", None),
                                             getattr(self.r, "std", False)))
            confs.append(conf)
            if self.topology == "cluster":
                mx.sh(w / "amqp-server", "--config", conf, "--initialize-cluster", check=True, timeout=120)
        for i, conf in zip(self.nodes, confs):
            self.pids.append(self._spawn([w / "amqp-server", "--config", conf], os.environ,
                                         self.roots[i] / f"n{i}.log").pid)
        for i in self.nodes:
            p = port("sq", "telemetry", i)
            mx.wait_for(lambda p=p: mx.http_get(p, "/health")[0] == 200, 120, f"StrangeQ /health on {p}")
        if mqtt:
            basic = base64.b64encode(f"{mx.BENCH_USER}:{mx.BENCH_PASS}".encode()).decode()
            req = Request(f"http://127.0.0.1:{self.ports['mgmt']}/api/strangeq/auth/users/{mx.BENCH_USER}",
                          data=acl_body().encode(), method="PUT",
                          headers={"Authorization": f"Basic {basic}", "Content-Type": "application/json"})
            with urlopen(req, timeout=10) as resp:
                if resp.status // 100 != 2:
                    raise RuntimeError(f"topic ACL provisioning failed: {resp.status}")
            mx.wait_for(lambda: mx.tcp_open(self.ports["mqtt"]), 60, "StrangeQ mqtt listener")

    def _rmq(self):
        mqtt, w = "mqtt" in self.features, self.r.work
        self.r.ensure_epmd()
        for i in self.nodes:
            base = self.roots[i] / f"n{i}"
            base.mkdir(parents=True)
            conf, plugins = base / "rabbitmq.conf", base / "enabled_plugins"
            conf.write_text(rmq_native_config(self.topology, i, w, mqtt, self.r.std))
            plugins.write_text("[rabbitmq_mqtt].\n" if self.r.std and mqtt else "[].\n" if self.r.std
                               else mx.rmq_plugins(self.features))
            name, env = rmq_env(i, base, conf, plugins, self.topology)
            self.rmq.append((name, env, base / "pid"))
            self._spawn([RMQ_SBIN / "rabbitmq-server"], env, self.roots[i] / f"n{i}.log")
        for (name, env, pidfile), proc, i in zip(self.rmq, self.procs, self.nodes):
            def up(name=name, env=env, proc=proc, i=i):
                if proc.poll() is not None:
                    raise RuntimeError(f"{name} exited: {(self.roots[i] / f'n{i}.log').read_text()[-600:]}")
                return mx.sh(RMQ_SBIN / "rabbitmqctl", "-n", name, "await_startup", "--timeout", "5", env=env,
                             timeout=30).returncode == 0
            mx.wait_for(up, 120, f"{name} await_startup")
            self.pids.append(int(pidfile.read_text().strip()))
        if self.topology == "cluster":
            name, env, _ = self.rmq[0]

            def formed():
                r = mx.sh(RMQ_SBIN / "rabbitmqctl", "-n", name, "cluster_status", "--formatter", "json", env=env)
                return r.returncode == 0 and len(json.loads(r.stdout).get("running_nodes", [])) == 3
            mx.wait_for(formed, 120, "RabbitMQ 3-node cluster formation")
        mx.wait_for(lambda: mx.tcp_open(self.ports["amqp"]), 60, "RabbitMQ amqp listener")
        if mqtt:
            mx.wait_for(lambda: mx.tcp_open(self.ports["mqtt"]), 60, "RabbitMQ mqtt listener")

    def stop(self):
        """Stops this instance's own processes (rabbitmqctl stop, then SIGTERM, then SIGKILL by pid)
        and removes its data."""
        stops = [subprocess.Popen([str(RMQ_SBIN / "rabbitmqctl"), "-n", name, "stop"], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for name, env, _ in self.rmq]
        for s in stops:
            try:
                s.wait(60)
            except subprocess.TimeoutExpired:
                s.kill()
        if self.kind == "sq":
            for p in self.procs:
                p.terminate()
        for p in self.procs:
            try:
                p.wait(30)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        for pid in self.pids:  # a beam that outlived its rabbitmq-server shell
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.procs, self.pids, self.rmq = [], [], []
        if self.r.std:  # keep each node's log tail beside the client output
            for i in self.nodes:
                log = self.roots[i] / f"n{i}.log"
                if log.exists():
                    with open(log, "rb") as f:
                        f.seek(max(0, log.stat().st_size - 200_000))
                        (self.r.raw / f"{self.id}-n{i}.log").write_bytes(f.read())
        for root in set(self.roots.values()):
            shutil.rmtree(root, ignore_errors=True)

    # -- observation
    def data_mib(self):
        out = []
        for i in self.nodes:
            f = mx.sh("du", "-sk", self.roots[i] / f"n{i}").stdout.split()
            out.append(round(int(f[0]) / 1024, 1) if f else None)
        return out

    def quiesce(self, limit_s=5.0, poll_s=0.25, share=0.05):
        """matrix.Instance.quiesce on ps CPU seconds: under 5% of a core per node, twice, cap 5 s."""
        t0 = time.monotonic()
        last, last_t, calm, cores = self.cpu_s(), time.monotonic(), 0, None
        while time.monotonic() - t0 < limit_s:
            time.sleep(poll_s)
            now, now_t = self.cpu_s(), time.monotonic()
            cores = (now - last) / (now_t - last_t)
            calm = calm + 1 if cores < share * len(self.nodes) else 0
            if calm >= 2:
                break
            last, last_t = now, now_t
        return round(time.monotonic() - t0, 2), None if cores is None else round(cores, 3)

    def cpu_s(self):
        return sum(cpu for _, cpu in ps(self.pids).values())

    def stages(self, reset=False):
        """Every node's /debug/stages report (StrangeQ only), in node order; ?reset=1 clears it."""
        out = []
        for p in self.ports["telemetry"][:len(self.nodes)]:
            try:
                out.append(json.loads(mx.http_get(p, "/debug/stages" + ("?reset=1" if reset else ""), timeout=5)[1]))
            except (OSError, ValueError) as e:
                out.append({"error": str(e)})
        return out

    def scrape(self):
        views = []
        parse = mx.parse_sq_metrics if self.kind == "sq" else mx.parse_rmq_metrics
        for p in self.ports["telemetry"][:len(self.nodes)]:
            try:
                views.append(parse(mx.http_get(p, "/metrics", timeout=5)[1]))
            except OSError as e:
                return {"error": str(e)}
        out = {"ready": max(v["ready"] for v in views), "alarms": sorted({a for v in views for a in v["alarms"]})}
        if self.kind == "sq":
            out["groups_led_per_node"] = [v["groups_led"] for v in views]
        return out

    def placement(self):
        if self.kind != "rmq" or self.topology != "cluster":
            return None
        name, env, _ = self.rmq[0]
        return mx.sh(RMQ_SBIN / "rabbitmqctl", "-n", name, "list_queues", "-q", "name", "type", "leader", "members",
                     env=env).stdout.strip()


# ---------------------------------------------------------------- the runner

class Runner:
    def __init__(self, out, deadline_s=None, cool_s_per_gib=COOL_S_PER_GIB, cool_cap_s=COOL_CAP_S, window_s=mx.WINDOW_S,
                 stage_sample=None, brokers=("sq", "rmq")):
        self.cool_s_per_gib, self.cool_cap_s, self.window_s = cool_s_per_gib, cool_cap_s, window_s
        self.stage_sample, self.brokers = stage_sample, tuple(brokers)
        self.out = Path(out).resolve()
        self.work, self.raw, self.data = self.out / ".work", self.out / "raw", self.out / ".data"
        self.tree = Path(__file__).resolve().parent.parent
        self.instances, self.epmd, self.std, self.ramdisks = [], None, False, []
        self.node_data = {}  # node -> its data base when the segment gives each node its own RAM disk
        self.t0, self.deadline_s = time.monotonic(), deadline_s
        self.ncpu = os.cpu_count()

    def emit(self, row):
        with open(self.out / "results.jsonl", "a") as f:
            f.write(json.dumps(row) + "\n")

    def build(self):
        """The darwin broker and clients, the bench user's files and meta.json. Run under `sqlock lt`."""
        for d in (self.work, self.raw):
            d.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ, CGO_ENABLED="0")
        mx.sh("go", "build", "-trimpath", "-ldflags=-s -w", "-o", self.work / "amqp-server", "./cmd/amqp-server",
              cwd=self.tree, env=env, check=True, timeout=600)
        for tool in ("perftest", "mqtt-window-bench"):
            mx.sh("go", "build", "-o", self.work / tool, f"./cmd/{tool}", cwd=self.tree, check=True, timeout=600)
        hashed = mx.password_hash(mx.BENCH_PASS)
        if not mx.sq_verifies_sha256(self.tree):
            raise SystemExit("this tree cannot verify RabbitMQ's SHA-256 password form")
        (self.work / "auth.json").write_text(mx.sq_auth_file(hashed, True))
        (self.work / "rmq-definitions.json").write_text(mx.rmq_definitions(hashed))
        (self.work / "token").write_text(secrets.token_urlsafe(32))
        git = lambda *a: mx.sh("git", *a, cwd=self.tree).stdout.strip()
        sysctl = lambda k: mx.sh("sysctl", "-n", k).stdout.strip()
        # read off the install: any RabbitMQ CLI would leave an epmd daemon behind
        version = next((d.name[len("rabbit-"):] for d in (RMQ_SBIN.parent / "plugins").glob("rabbit-[0-9]*")), "unknown")
        meta = {"git_sha": git("rev-parse", "HEAD"), "git_dirty": bool(git("status", "--porcelain", "--", ".")),
                "go": mx.sh("go", "version").stdout.strip(), "rabbitmq": version,
                "erlang_otp": mx.sh("erl", "-noshell", "-eval", 'io:format("~s", [erlang:system_info(otp_release)]), halt().').stdout.strip(),
                "host": {"model": sysctl("hw.model"), "ncpu": self.ncpu, "mem_bytes": int(sysctl("hw.memsize")),
                         "os": mx.sh("sw_vers", "-productVersion").stdout.strip()},
                "sq_sha256": mx.sha256(self.work / "amqp-server"), "placement": "native: every process on all cores, "
                "127.0.0.1, no cpuset and no memory limit", "amqp_base": mx.AMQP_BASE, "mqtt_base": mx.MQTT_BASE,
                "warmup_s": mx.WARMUP_S, "window_s": mx.WINDOW_S, "settings": mx.settings_note(mx.sq_mqtt_window(self.tree)),
                "alarm": f"both brokers: absolute memory watermark {mx.RMQ_WATERMARK}",
                "configs": {"sq_single": sq_native_config("single", 1, self.data / "DATA", self.work, True),
                            "sq_cluster_node1": sq_native_config("cluster", 1, self.data / "DATA", self.work, True),
                            "rmq_single": rmq_native_config("single", 1, self.work, True),
                            "rmq_cluster_node1": rmq_native_config("cluster", 1, self.work, True)}}
        (self.out / "meta.json").write_text(json.dumps(meta, indent=2))

    def ensure_epmd(self):
        if self.epmd is None:
            self.epmd = subprocess.Popen(["epmd", "-port", str(EPMD_PORT), "-address", "127.0.0.1"],
                                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            mx.wait_for(lambda: mx.tcp_open(EPMD_PORT), 20, "epmd")
            if self.epmd.poll() is not None:
                raise RuntimeError(f"port {EPMD_PORT} belongs to an epmd this run did not start")

    def start(self, kind, cell):
        inst = Native(self, kind, cell.topology, cell.features)
        self.instances.append(inst)
        inst.start()
        self.emit({"row": "instance", "cell": cell.name, "instance": inst.id, "broker": kind,
                   "start_s": round(inst.start_s, 2), "pids": inst.pids})
        return inst

    def stop(self, inst):
        if inst in self.instances:
            self.instances.remove(inst)
        inst.stop()

    def cleanup(self):
        for inst in list(self.instances):
            self.stop(inst)
        if self.epmd is not None:
            self.epmd.terminate()
            self.epmd.wait()
            self.epmd = None
        shutil.rmtree(self.data, ignore_errors=True)
        for rd in self.ramdisks:
            rd.eject()

    def time_left(self):
        return math.inf if self.deadline_s is None else self.deadline_s - (time.monotonic() - self.t0)

    # -- one segment
    def run_segment(self, cell, inst, side, block, pos, seq):
        tag = f"{cell.name}-b{block}-p{pos}-{side}"
        queue = mx.segment_queue(cell, f"{block}-{seq}")
        if cell.topology == "cluster" and cell.proto == "amqp" and not inst.placement_recorded:
            # as matrix.record_placement: declared through node 1 before the first segment, on both brokers
            inst.placement_recorded = True
            r = mx.sh(self.work / "perftest", "-url", f"amqp://guest:guest@127.0.0.1:{inst.ports['amqp']}/", "-role",
                      "consumer", "-consumers", "1", "-duration", "1s", "-queue", queue, "-queue-type", "quorum", timeout=60)
            if r.returncode:
                raise RuntimeError(f"predeclare {queue}: exit {r.returncode} {r.stdout[-300:]}")
            if inst.kind == "rmq":
                self.emit({"row": "placement", "cell": cell.name, "instance": inst.id, "text": inst.placement()})
        quiesce_s, quiesce_cores = inst.quiesce()
        row = {"row": "segment", "cell": cell.name, "block": block, "pos": pos, "side": side, "broker": inst.kind,
               "instance": inst.id, "attempt": 1, "seq": seq, "queue": queue, "warmup_s": mx.WARMUP_S,
               "window_s": self.window_s, "stage_sample": self.stage_sample if inst.kind == "sq" else None, "client": "native", "quiesce_s": quiesce_s, "quiesce_cores": quiesce_cores,
               "scrape_start": inst.scrape(), "data_mib_start": inst.data_mib(), "load1_start": os.getloadavg()[0],
               "t_start": time.time()}
        tool = "perftest" if cell.proto == "amqp" else "mqtt-window-bench"
        env = dict(os.environ, MQTT_BENCH_USERNAME=mx.BENCH_USER, MQTT_BENCH_PASSWORD=mx.BENCH_PASS)
        if cell.proto == "amqp":
            args = mx.perftest_args(cell, f"amqp://guest:guest@127.0.0.1:{inst.ports['amqp']}/", queue,
                                    window=self.window_s)
        else:
            args = mx.mqtt_args(cell, inst.kind, inst.ports, window=self.window_s)
        every = [p for i in self.instances for p in i.pids]
        # StrangeQ's stage traces cover the measured window: cleared when the client's warm-up
        # ends, read when it exits.
        stage_reset = threading.Timer(mx.WARMUP_S, inst.stages, kwargs={"reset": True}) if inst.kind == "sq" else None
        ps0, disk0, sampler = ps(inst.pids), disk_total_mib(), Sampler(inst.pids)
        try:
            if stage_reset:
                stage_reset.start()
            code, stdouts, stderrs, killed, wall = mx.run_clients([[self.work / tool, *args]], env,
                                                                  mx.hard_timeout_s(cell, window=self.window_s))
        finally:
            host, peak = sampler.stop(self.ncpu, every)
            if stage_reset:
                stage_reset.cancel()
                stage_reset.join()
        if stage_reset:
            row["stages"] = inst.stages()
        ps1, disk1 = ps(inst.pids), disk_total_mib()
        (self.raw / f"{tag}.txt").write_text(f"=== {queue} ===\n{stdouts[0]}\n--- stderr ---\n{stderrs[0]}")
        try:
            js = mx.parse_bench_json(stdouts[0])
        except ValueError:
            js = None
        reasons, decisive = mx.gate(cell, code, js, killed)
        metrics = {}
        if js and not reasons:
            try:
                metrics = mx.segment_metrics(cell, js)
            except (KeyError, TypeError, ZeroDivisionError) as e:
                reasons.append(f"unusable BENCH_JSON: {e}")
        nodes = [{"pid": pid, "cpu_s": round(ps1[pid][1] - ps0[pid][1], 2), "cores": round((ps1[pid][1] - ps0[pid][1]) / wall, 2),
                  "rss_mib": round(ps1[pid][0], 1), "peak_rss_mib": round(max(peak.get(pid, 0), ps1[pid][0]), 1)}
                 for pid in inst.pids if pid in ps0 and pid in ps1]
        dev_mib = None if disk0 is None or disk1 is None else round(disk1 - disk0, 1)
        moved = dev_mib * mx.MIB if dev_mib is not None else mx.segment_bytes(cell, js)
        cool = cooldown_s(moved, self.cool_s_per_gib, self.cool_cap_s)
        row.update(exit=code, killed=killed, wall_s=round(wall, 2), reasons=reasons, decisive=decisive,
                   valid=not reasons, metrics=metrics, flags=mx.segment_flags(cell, js, mx.WARMUP_S, self.window_s), client_json=js or {},
                   nodes=nodes, broker_cpu_s=round(sum(n["cpu_s"] for n in nodes), 2),
                   client_cores=round((js or {}).get("client_cpu_s", 0) / wall, 2), host_cpu=host,
                   host_noise=bool(host and host["foreign_cores"] >= NOISE_CORES), dev_mib=dev_mib,
                   payload_mib=round(mx.segment_bytes(cell, js) / mx.MIB, 1), data_mib_end=inst.data_mib(),
                   cooldown_s=round(cool, 1), scrape_end=inst.scrape(), load1_end=os.getloadavg()[0], t_end=time.time())
        time.sleep(cool)
        row["dev_mib_cooled"] = None if disk0 is None else round((disk_total_mib() or disk0) - disk0, 1)
        self.emit(row)
        brief = {k: round(v, 2) for k, v in metrics.items() if isinstance(v, (int, float))}
        print(f"  {tag} {inst.kind}: {'ok' if row['valid'] and not decisive else 'FAIL ' + '; '.join(reasons + decisive)}"
              f" {brief} wall={wall:.1f}s dev={dev_mib}MiB cool={cool:.0f}s"
              f"{' HOST-NOISE ' + json.dumps(host['foreign']) if row['host_noise'] else ''}", flush=True)
        return row

    # -- one block
    def block(self, cell, block):
        """Runs one block; returns True when every segment was valid. A block cut short by the
        deadline or a harness error is recorded as such and leaves nothing running."""
        first, second = cell.kinds() if block % 2 else cell.kinds()[::-1]
        mine = lambda kinds: [k for k in kinds if k in self.brokers]
        side = {"sq": "a", "rmq": "b"}
        ok, seq = True, 0
        self.data.mkdir(parents=True, exist_ok=True)
        disk0 = disk_total_mib()
        try:
            if cell.topology == "cluster":
                for kind in mine((first, second)):
                    inst = self.start(kind, cell)
                    try:
                        for k in range(SEGMENTS_PER_HALF):
                            if self.time_left() < 45:
                                raise RuntimeError("deadline: no time left for another segment")
                            seq += 1
                            ok = self.run_segment(cell, inst, side[kind], block, seq, seq)["valid"] and ok
                        if kind == "rmq" and cell.proto == "mqtt":
                            self.emit({"row": "placement", "cell": cell.name, "instance": inst.id, "text": inst.placement()})
                    finally:
                        self.stop(inst)
            else:
                inst = {kind: self.start(kind, cell) for kind in mine((first, second))}
                for kind in mine((first, second, second, first)):
                    if self.time_left() < 45:
                        raise RuntimeError("deadline: no time left for another segment")
                    seq += 1
                    ok = self.run_segment(cell, inst[kind], side[kind], block, seq, seq)["valid"] and ok
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as e:
            self.emit({"row": "harness", "cell": cell.name, "block": block, "error": str(e)[-800:]})
            print(f"  harness error: {str(e)[-300:]}", flush=True)
            ok = False
        finally:
            self.cleanup()
        disk1 = disk_total_mib()
        self.emit({"row": "block", "cell": cell.name, "block": block, "ok": ok, "wall_s": round(time.monotonic() - self.t0, 1),
                   "dev_mib": None if disk0 is None or disk1 is None else round(disk1 - disk0, 1)})
        return ok


# ---------------------------------------------------------------- std: the brokers' own benchmark clients

# RabbitMQ's way (rabbitmq-perf-test, omq): long runs, each client's own per-second report. A segment is
# one fresh broker (one node or three), one client run of warm-up + window seconds, then the broker is
# stopped and its data removed, so no segment inherits another's files.
STD_WARMUP_S, STD_WINDOW_S, STD_COOL_CAP_S, STD_MIN_FREE_GIB = 15, 60, 60, 125
STD_CONFIRM, STD_QOS, STD_MQTT_WINDOW = 1000, 100, 32  # matrix.AMQP_BASE / MQTT_BASE
STD_TOPIC = "strangeq-bench/std"
STD_RAMDISK_FULL = 0.9  # a RAM disk this full stops the segment: "backlog overflow", the consumer fell behind
STD_IDLE_S = 5  # SSD background rate, measured with nothing of ours running, before each segment  # under the bench user's topic ACL
JAVA = Path(os.environ.get("NATIVE_JAVA", Path.home() / ".sdkman/candidates/java/current/bin/java"))


def java_perftest_args(cell, url, queue, seconds, rate=0):
    """rabbitmq-perf-test flags with matrix.AMQP_BASE's semantics: persistent messages (and so a durable
    queue), confirms with 1000 outstanding, manual ack of every message, prefetch 100, one queue,
    quorum on the cluster. rate is the aggregate offered rate; -r is per producer."""
    args = ["-h", url, "-x", str(cell.producers), "-y", str(cell.clients), "-s", str(cell.size),
            "-f", "persistent", "-c", str(STD_CONFIRM), "-q", str(STD_QOS), "-u", queue, "-ad", "false",
            "-z", str(seconds), "-i", "1"]
    if cell.topology == "cluster":
        args += ["-qa", "x-queue-type=quorum"]
    if rate:
        args += ["-r", str(round(rate / cell.producers))]
    return args


def omq_args(cell, port, seconds, rate=0):
    """omq mqtt-mqtt with mqtt-window-bench's semantics where MQTT 3.1.1 has them: QoS 1 both ways, 32
    PUBLISHes in flight per publisher, a subscriber session that outlives a disconnect (clean session off,
    so a quorum queue on the RabbitMQ cluster). 3.1.1, not 5: StrangeQ at bd26514 closes a v5 CONNECT that
    carries Request Problem Information (0x17), which omq's client always sends (mqtt/codec.go readProperties)."""
    uri = f"mqtt://{mx.BENCH_USER}:{mx.BENCH_PASS}@127.0.0.1:{port}"
    args = ["mqtt-mqtt", "--uri", uri, "-x", str(cell.clients), "-y", str(cell.subscribers), "-s", str(cell.size),
            "-c", str(STD_MQTT_WINDOW), "--mqtt-publisher-version", "4", "--mqtt-consumer-version", "4",
            "--mqtt-publisher-qos", "1", "--mqtt-consumer-qos", "1", "--mqtt-consumer-clean-session=false",
            "-t", f"/topic/{STD_TOPIC}", "-T", f"/topic/{STD_TOPIC}", "-z", f"{seconds}s", "--print-all-metrics"]
    if rate:
        args += ["-r", str(rate / cell.clients)]
    return args


_PT_TIME = re.compile(r"time:? ([\d.]+) ?s")
_PT_RATE = {k: re.compile(rf"\b{k}: (\d+) msg/s") for k in ("sent", "confirmed", "nacked", "received")}
_PT_LAT_NAMES = re.compile(r"([\w/]+) consumer latency")
_PT_LAT = re.compile(r"(consumer|confirm) latency:? ([\d/]+) (µs|ms)")


def parse_perftest_seconds(text):
    """rabbitmq-perf-test's per-interval lines: [{t, sent, confirmed, nacked, received, consumer: {min, median,
    75th, 95th, 99th, max: ms}, confirm: {...}}]; the percentile names are the line's own header."""
    out = []
    for line in text.splitlines():
        m = _PT_TIME.search(line)
        if not m or "sent:" not in line:
            continue
        row = {"t": float(m.group(1))}
        for k, rx in _PT_RATE.items():
            r = rx.search(line)
            row[k] = int(r.group(1)) if r else None
        names = _PT_LAT_NAMES.search(line)
        for lm in _PT_LAT.finditer(line):
            scale = 1000.0 if lm.group(3) == "µs" else 1.0
            vals = [int(v) / scale for v in lm.group(2).split("/")]
            row[lm.group(1)] = dict(zip(names.group(1).split("/"), vals)) if names else {}
        out.append(row)
    return out


def median(vals):
    vals = sorted(v for v in vals if v is not None)
    if not vals:
        return None
    n = len(vals)
    return vals[n // 2] if n % 2 else (vals[n // 2 - 1] + vals[n // 2]) / 2


def window_stats(seconds, warmup, window):
    """Rates and latency over the measured seconds (warm-up < t <= warm-up + window): mean msg/s from the
    client's own per-second report, latency as the median over seconds of the per-second percentile (and
    the worst second's p99); lat_drift: median p99 of the window's last third over its first third."""
    w = [r for r in seconds if warmup < round(r["t"]) <= warmup + window]
    if not w:
        return {"seconds": 0}
    mean = lambda k: sum(r[k] or 0 for r in w) / len(w)
    out = {"seconds": len(w), "sent": mean("sent"), "confirmed": mean("confirmed"), "received": mean("received"),
           "nacked": sum(r["nacked"] or 0 for r in w)}
    lat = [r for r in w if r.get("consumer") and r.get("received")]
    if lat:
        out["p50_ms"] = median(r["consumer"]["median"] for r in lat)
        out["p95_ms"] = median(r["consumer"]["95th"] for r in lat)
        out["p99_ms"] = median(r["consumer"]["99th"] for r in lat)
        out["p99_max_ms"] = max(r["consumer"]["99th"] for r in lat)
        third = max(1, len(lat) // 3)
        first = median(r["consumer"]["99th"] for r in lat[:third])
        last = median(r["consumer"]["99th"] for r in lat[-third:])
        out["p99_first_ms"], out["p99_last_ms"] = first, last
        out["lat_drift"] = last / first if first else None
    conf = [r for r in w if r.get("confirm") and r.get("confirmed")]
    if conf:
        out["confirm_p50_ms"] = median(r["confirm"]["median"] for r in conf)
        out["confirm_p99_ms"] = median(r["confirm"]["99th"] for r in conf)
    # backlog the window added: messages confirmed but not received
    out["backlog_growth"] = sum((r["confirmed"] or 0) - (r["received"] or 0) for r in w)
    return out


_OMQ_TOTAL = re.compile(r"^(omq_messages_published_total|omq_messages_consumed_total)\S* (\d+)", re.M)
_OMQ_LAT = re.compile(r'^omq_end_to_end_latency_seconds\{[^}]*quantile="([\d.]+)"[^}]*\} ([\d.e+-]+)', re.M)


_OMQ_SECOND = re.compile(r"published=(\d+)/s consumed=(\d+)/s")


def parse_omq(text, warmup, window):
    """omq: its per-second published/consumed lines (one a second from the publisher's start) averaged over
    the measured seconds, and from --print-all-metrics the run's totals and end-to-end latency quantiles
    (ms; omq keeps them over the whole run, warm-up included)."""
    secs = [(int(p), int(c)) for p, c in _OMQ_SECOND.findall(text)]
    w = secs[warmup:warmup + window]
    out = {"seconds": len(w)}
    if w:
        out["sent"] = sum(p for p, _ in w) / len(w)
        out["received"] = sum(c for _, c in w) / len(w)
        out["backlog_growth"] = sum(p - c for p, c in w)
    for name, v in _OMQ_TOTAL.findall(text):
        out[name] = out.get(name, 0) + int(v)
    for q, v in _OMQ_LAT.findall(text):
        out[f"q{q}_ms"] = float(v) * 1000
    out["p50_ms"], out["p99_ms"] = out.get("q0.5_ms"), out.get("q0.99_ms")
    return out


def sustained(stats, rate, share=0.98, drift=1.5, slack_ms=2.0):
    """A fixed-rate rung holds when both sent and received average at least share of the offered rate,
    the backlog the window added is under one second of that rate, and p99 did not drift up: the median
    per-second p99 of the window's last third is within drift x, or slack_ms, of its first third's (a
    sub-millisecond p99 doubling is not instability)."""
    first, last = stats.get("p99_first_ms"), stats.get("p99_last_ms")
    stable = first is None or last is None or last <= max(drift * first, first + slack_ms)
    return bool(stats.get("seconds") and stats.get("sent", 0) >= share * rate and stats.get("received", 0) >= share * rate
                and stats["backlog_growth"] < rate and stable)


def free_gib(path):
    return shutil.disk_usage(path).free / 2 ** 30


class Watch:
    """The limits a running client is held to: free space on each (path, floor GiB, what a breach means) and
    the SSD bytes the segment may move (max_dev_gib). Records the lowest free space seen per path."""

    def __init__(self, floors, max_dev_gib=None):
        self.floors, self.max_dev_gib = floors, max_dev_gib
        self.low = {str(p): free_gib(p) for p, _, _ in floors}
        self.dev0 = disk_total_mib() if max_dev_gib else None
        self.dev_gib = 0.0

    def breach(self):
        for path, floor, meaning in self.floors:
            free = free_gib(path)
            self.low[str(path)] = min(self.low[str(path)], free)
            if free < floor:
                return f"{meaning}: free space on {path} {free:.2f} GiB under {floor:.2f} GiB"
        if self.max_dev_gib:
            self.dev_gib = ((disk_total_mib() or self.dev0) - self.dev0) / 1024
            if self.dev_gib > self.max_dev_gib:
                return f"{DISK} moved {self.dev_gib:.2f} GiB, over {self.max_dev_gib} GiB"
        return None


def run_watched(argv, env, hard_timeout, watch):
    """Runs one client; kills it past hard_timeout or on the first watch.breach().
    Returns (exit, stdout, stderr, killed, wall s, client cpu s)."""
    t0 = time.monotonic()
    p = subprocess.Popen([str(a) for a in argv], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
                         start_new_session=True)
    out, err = [], []
    readers = [threading.Thread(target=lambda: out.extend(p.stdout), daemon=True),
               threading.Thread(target=lambda: err.extend(p.stderr), daemon=True)]
    for t in readers:
        t.start()
    killed, status, ru = None, None, None
    while status is None:
        pid, st, r = os.wait4(p.pid, os.WNOHANG)
        if pid:
            status, ru = st, r
            break
        time.sleep(0.5)
        killed = watch.breach() or (f"outlived {hard_timeout}s" if time.monotonic() - t0 > hard_timeout else None)
        if killed:
            os.killpg(p.pid, signal.SIGKILL)
            _, status, ru = os.wait4(p.pid, 0)
    p.returncode = os.waitstatus_to_exitcode(status)
    for t in readers:
        t.join(5)
    cpu = ru.ru_utime + ru.ru_stime if ru else None
    return p.returncode, "".join(out), "".join(err), killed, time.monotonic() - t0, cpu


VOLUMES = Path("/Volumes")


class RamDisk:
    """Broker data in RAM: an APFS volume (F_PUNCHHOLE works, as on the SSD) on an hdiutil ram:// device,
    Spotlight told to keep out, ejected when the segment ends."""

    def __init__(self, gib, name):
        self.gib, self.name, self.dev = gib, name, None
        self.mount = VOLUMES / name

    def __enter__(self):
        if self.mount.exists():
            raise RuntimeError(f"{self.mount} already exists")
        r = mx.sh("hdiutil", "attach", "-nomount", f"ram://{int(self.gib * 2 ** 21)}", check=True, timeout=60)
        self.dev = r.stdout.split()[0]
        try:
            mx.sh("diskutil", "erasevolume", "APFS", self.name, self.dev, check=True, timeout=120)
            (self.mount / ".metadata_never_index").touch()
        except BaseException:
            self.eject()
            raise
        return self

    def eject(self):
        if self.dev:
            if mx.sh("diskutil", "eject", self.dev, timeout=120).returncode:
                mx.sh("hdiutil", "detach", "-force", self.dev, timeout=120)
            self.dev = None

    def __exit__(self, *exc):
        self.eject()


def client_versions(perftest_jar, omq):
    v = {"java": mx.sh(JAVA, "-version").stderr.strip().splitlines()[0] if JAVA.exists() else None}
    if perftest_jar:
        v["perftest"] = mx.sh(JAVA, "-jar", perftest_jar, "--version").stdout.strip().splitlines()[0]
        v["perftest_sha256"] = mx.sha256(perftest_jar)
    if omq:
        v["omq"] = mx.sh(omq, "version").stdout.strip()
        v["omq_sha256"] = mx.sha256(omq)
    return v


def rmq_versions(inst):
    name, env, _ = inst.rmq[0]
    r = mx.sh(RMQ_SBIN / "rabbitmqctl", "-n", name, "status", "--formatter", "json", env=env, timeout=60)
    try:
        st = json.loads(r.stdout)
        return {"rabbitmq": st.get("rabbitmq_version"), "erlang": st.get("erlang_version")}
    except ValueError:
        return {"error": r.stdout[-300:] + r.stderr[-300:]}


def std_command(runner, cell, inst, client, queue, seconds, rate):
    """(argv, env) of one segment's client."""
    env = dict(os.environ, MQTT_BENCH_USERNAME=mx.BENCH_USER, MQTT_BENCH_PASSWORD=mx.BENCH_PASS)
    url = f"amqp://guest:guest@127.0.0.1:{inst.ports['amqp']}/"
    if client == "perftest-java":
        # no trailing slash: the Java client reads "/" as the empty vhost, the default vhost is "/"
        return [JAVA, "-jar", runner.perftest_jar, *java_perftest_args(cell, url.rstrip("/"), queue, seconds, rate)], env
    if client == "omq":
        return [runner.omq, *omq_args(cell, inst.ports["mqtt"], seconds, rate)], env
    # our own Go clients, with the matrix's flags and the std windows
    if cell.proto == "amqp":
        c = dataclasses.replace(cell, rate=rate) if rate else cell
        return [runner.work / "perftest", *mx.perftest_args(c, url, queue, warmup=runner.warmup_s,
                                                          window=runner.window_s)], env
    return [runner.work / "mqtt-window-bench", *mx.mqtt_args(cell, inst.kind, inst.ports, warmup=runner.warmup_s,
                                                             window=runner.window_s)], env


def std_segment(runner, cell, kind, client, pos, rate=0, label=""):
    """One fresh broker, one client run, broker stopped and its data removed (and its RAM disks ejected),
    then the cool-down. --ramdisk-layout shared (the default, and the layout the RabbitMQ baseline was measured
    on) puts every node on one RAM disk of --ramdisk-gib; per-node gives each cluster node its own disk of a
    third, as a real cluster has a disk per node: on one shared volume the nodes' fsyncs queue behind each
    other and one node's file delete or directory flush stalls the others' syncs."""
    free0 = free_gib(runner.out)
    if free0 < runner.min_free_gib:
        raise RuntimeError(f"free space {free0:.1f} GiB is under {runner.min_free_gib} GiB: stop")
    floors = [(runner.out, runner.min_free_gib, "SSD floor")]
    if not runner.ramdisk_gib:
        return _std_segment(runner, cell, kind, client, pos, rate, label, free0, floors, "ssd")
    nodes = (1, 2, 3) if cell.topology == "cluster" else (1,)
    disks = [(i,) for i in nodes] if runner.ramdisk_layout == "per-node" else [nodes]  # each disk's nodes
    gib = runner.ramdisk_gib / len(disks)
    with contextlib.ExitStack() as stack:  # ejects every disk attached so far, whatever fails
        stack.callback(runner.node_data.clear)
        for on in disks:
            own = len(disks) > 1
            rd = RamDisk(gib, f"sqstd-{os.getpid()}-{pos}" + (f"-n{on[0]}" if own else ""))
            stack.callback(runner.ramdisks.remove, rd)
            runner.ramdisks.append(rd)  # runner.cleanup ejects it on SIGTERM
            stack.enter_context(rd)
            runner.node_data.update((i, rd.mount / "data") for i in on)
            floors.append((rd.mount, gib * (1 - STD_RAMDISK_FULL),
                           "backlog overflow" + (f" on node {on[0]}'s disk" if own else "")))
        return _std_segment(runner, cell, kind, client, pos, rate, label, free0, floors, runner.ramdisk_layout)


def stray_writes(inst):
    """Regular files a broker node holds open for writing outside its own root (its data and log live under it,
    on its own RAM disk when it has one)."""
    out = set()
    for pid, i in zip(inst.pids, inst.nodes):
        root = inst.roots[i].resolve()
        for line in mx.sh("lsof", "-n", "-P", "-p", str(pid), timeout=60).stdout.splitlines()[1:]:
            f = line.split(None, 8)
            if len(f) == 9 and f[4] == "REG" and f[3][-1:] in ("w", "u") and not f[8].startswith(str(root)):
                out.add(f[8])
    return sorted(out)


def _std_segment(runner, cell, kind, client, pos, rate, label, free0, floors, layout):
    tag = f"{cell.name}-{client}-{label or 'max'}-p{pos}-{kind}"
    idle0 = disk_total_mib()
    time.sleep(STD_IDLE_S)
    idle_mib_s = ((disk_total_mib() or idle0) - idle0) / STD_IDLE_S if idle0 is not None else None
    for d in set(runner.node_data.values()) or [runner.data]:
        d.mkdir(parents=True, exist_ok=True)
    queue = mx.segment_queue(cell, f"std-{pos}")
    seconds = runner.warmup_s + runner.window_s
    inst = runner.start(kind, cell)
    row = {"row": "std", "cell": cell.name, "client": client, "label": label or "max", "rate": rate, "pos": pos,
           "broker": kind, "instance": inst.id, "queue": queue, "warmup_s": runner.warmup_s,
           "window_s": runner.window_s, "free_gib_start": round(free0, 1), "ramdisk_gib": runner.ramdisk_gib,
           "ramdisk_layout": layout, "t_start": time.time()}
    try:
        if kind == "rmq":
            row["versions"] = rmq_versions(inst)
        argv, env = std_command(runner, cell, inst, client, queue, seconds, rate)
        row["argv"] = [str(a) for a in argv]
        ps0, io0, disk0, sampler = ps(inst.pids), diskio(inst.pids), disk_total_mib(), Sampler(inst.pids)
        watch = Watch(floors, runner.max_dev_gib)
        try:
            code, out, err, killed, wall, client_cpu = run_watched(argv, env, seconds + 90, watch)
        finally:
            host, peak = sampler.stop(runner.ncpu, inst.pids)
        ps1, io1, disk1 = ps(inst.pids), diskio(inst.pids), disk_total_mib()
        row["data_mib_end"] = inst.data_mib()
        row["stray_writes"] = stray_writes(inst)
        if kind == "sq":
            row["groups_led_per_node"] = inst.scrape().get("groups_led_per_node")
        else:  # what the client declared: durability, type, leader
            name, renv, _ = inst.rmq[0]
            row["queues"] = mx.sh(RMQ_SBIN / "rabbitmqctl", "-n", name, "list_queues", "-q", "name", "durable",
                                  "auto_delete", "type", "leader", "messages", env=renv, timeout=60).stdout.strip()
    finally:
        runner.stop(inst)  # removes the instance's data directory
    (runner.raw / f"{tag}.txt").write_text(f"$ {' '.join(row['argv'])}\n{out}\n--- stderr ---\n{err}")
    if client == "perftest-java":
        stats = window_stats(parse_perftest_seconds(out), runner.warmup_s, runner.window_s)
    elif client == "omq":
        stats = parse_omq(out + err, runner.warmup_s, runner.window_s)
    else:
        try:
            js = mx.parse_bench_json(out)
            stats = mx.segment_metrics(cell, js)
            stats["window"] = js.get("window")
        except (ValueError, KeyError, TypeError, ZeroDivisionError) as e:
            stats = {"error": str(e)}
    nodes = [{"pid": pid, "cpu_s": round(ps1[pid][1] - ps0[pid][1], 2),
              "cores": round((ps1[pid][1] - ps0[pid][1]) / wall, 2), "rss_mib": round(ps1[pid][0], 1),
              "peak_rss_mib": round(max(peak.get(pid, 0), ps1[pid][0]), 1),
              "read_mib": round((io1[pid][0] - io0[pid][0]) / mx.MIB, 1) if pid in io0 and pid in io1 else None,
              "write_mib": round((io1[pid][1] - io0[pid][1]) / mx.MIB, 1) if pid in io0 and pid in io1 else None}
             for pid in ps0 if pid in ps1]
    dev_mib = None if disk0 is None or disk1 is None else round(disk1 - disk0, 1)
    row["idle_mib_s"] = None if idle_mib_s is None else round(idle_mib_s, 1)
    # what the SSD moved beyond its own idle rate: ~0 when every broker byte goes to the RAM disk
    row["dev_excess_mib"] = None if dev_mib is None or idle_mib_s is None else round(dev_mib - idle_mib_s * wall, 1)
    cool = cooldown_s((dev_mib or 0) * mx.MIB, runner.cool_s_per_gib, runner.cool_cap_s)
    row.update(exit=code, killed=killed, wall_s=round(wall, 2), stats=stats, nodes=nodes,
               client_cores=round(client_cpu / wall, 2) if client_cpu else None, host_cpu=host, dev_mib=dev_mib,
               free_gib_min={p: round(v, 2) for p, v in watch.low.items()}, cooldown_s=round(cool, 1), t_end=time.time(),
               sustained=sustained(stats, rate) if rate and client != "go" else None)
    runner.emit(row)
    brief = {k: round(v, 2) for k, v in stats.items() if isinstance(v, (int, float))}
    print(f"  {tag}: exit={code}{' KILLED ' + killed if killed else ''} {brief} cores={[n['cores'] for n in nodes]}"
          f" write_mib={[n['write_mib'] for n in nodes]} read_mib={[n['read_mib'] for n in nodes]}"
          f" dev={dev_mib}MiB excess={row['dev_excess_mib']}MiB stray={row['stray_writes']} data_mib_end={row['data_mib_end']} free_min={row['free_gib_min']} cool={cool:.0f}s",
          flush=True)
    time.sleep(cool)
    return row


# ---------------------------------------------------------------- summary

def mean_sd(vals):
    if not vals:
        return None, None
    m = sum(vals) / len(vals)
    return m, (math.sqrt(sum((v - m) ** 2 for v in vals) / (len(vals) - 1)) if len(vals) > 1 else 0.0)


def moved_gib(out):
    """GiB the disk moved over every block recorded in out (iostat, whole disk, read + written)."""
    path = Path(out) / "results.jsonl"
    rows = mx.load_rows(path) if path.exists() else []
    return sum(r.get("dev_mib") or 0 for r in rows if r.get("row") == "block") / 1024


def summarize(out):
    """Markdown: per cell every segment, mean±sd, SQ/RMQ, latency, per-node CPU and RSS, device bytes, flags."""
    rows = mx.load_rows(Path(out) / "results.jsonl")
    segs = [r for r in rows if r.get("row") == "segment"]
    cells = list(dict.fromkeys(r["cell"] for r in segs))
    lines = ["| cell | broker | n | msg/s per segment | mean ± sd | p50 / p99 ms | cores per node | RSS MiB per node | client cores | dev GiB/seg |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    ratios, noise = [], []
    for name in cells:
        means = {}
        for kind in ("sq", "rmq"):
            mine = [r for r in segs if r["cell"] == name and r["broker"] == kind]
            good = [r for r in mine if r["valid"] and not r["decisive"] and r["metrics"].get("e2e_rate")]
            rates = [r["metrics"]["e2e_rate"] for r in good]
            m, sd = mean_sd(rates)
            means[kind] = m
            avg = lambda f: mean_sd([f(r) for r in good])[0] if good else None
            nn = max((len(r["nodes"]) for r in good), default=0)
            per_node = lambda key: " / ".join(mx.fmt(avg(lambda r, i=i: r["nodes"][i][key])) for i in range(nn))
            each = " ".join(f"{r['metrics']['e2e_rate']:.0f}{'*' if r.get('host_noise') else ''}" if r in good
                            else "FAIL" for r in mine)
            lines.append(f"| {name} | {kind} | {len(good)} | {each} | {mx.fmt(m)} ± {mx.fmt(sd)} | "
                         f"{mx.fmt(avg(lambda r: r['metrics']['p50_ms']))} / {mx.fmt(avg(lambda r: r['metrics']['p99_ms']))} | "
                         f"{per_node('cores')} | {per_node('peak_rss_mib')} | {mx.fmt(avg(lambda r: r['client_cores']))} | "
                         f"{mx.fmt(avg(lambda r: (r['dev_mib'] or 0) / 1024))} |")
            noise += [f"{name} b{r['block']} p{r['pos']} {kind}: {r['host_cpu']['foreign_cores']} cores {r['host_cpu']['foreign']}"
                      for r in mine if r.get("host_noise")]
        if means.get("sq") and means.get("rmq"):
            ratios.append(f"| {name} | {means['sq']:.0f} | {means['rmq']:.0f} | {means['sq'] / means['rmq']:.2f} |")
    total = moved_gib(out)
    text = "\n".join(lines) + "\n\n| cell | SQ msg/s | RMQ msg/s | SQ/RMQ |\n|---|---|---|---|\n" + "\n".join(ratios)
    text += f"\n\nDisk moved over all blocks (iostat, whole disk, read + written): {total:.1f} GiB.\n"
    text += "host-noise (* above):\n" + "\n".join(f"- {n}" for n in noise) + "\n" if noise else "No host-noise segment.\n"
    return text


def std_summarize(out):
    """Markdown over the std rows: per cell, client and label (max or a ladder rate) every segment's received
    msg/s, the mean, sent, SQ/RMQ, latency, cores and peak RSS per node, and what stopped a segment."""
    rows = [r for r in mx.load_rows(Path(out) / "results.jsonl") if r.get("row") == "std"]
    lines = ["| cell | client | run | broker | n | recv msg/s per seg | recv mean | sent mean | p50 / p99 ms | "
             "cores per node | peak RSS MiB per node | stopped | disk0 excess MiB |", "|" + "---|" * 13]
    ratios = []
    for key in dict.fromkeys((r["cell"], r["client"], r["label"]) for r in rows):
        means = {}
        for kind in ("sq", "rmq"):
            mine = [r for r in rows if (r["cell"], r["client"], r["label"]) == key and r["broker"] == kind]
            if not mine:
                continue
            rate = lambda r: (r["stats"].get("received") if r["client"] != "go" else r["stats"].get("e2e_rate"))
            good = [r for r in mine if r["exit"] == 0 and not r["killed"] and rate(r)]
            m = mean_sd([rate(r) for r in good])[0]
            means[kind] = m
            avg = lambda f: mean_sd([f(r) for r in good if f(r) is not None])[0] if good else None
            nn = max((len(r["nodes"]) for r in good), default=0)
            per_node = lambda k: " / ".join(mx.fmt(avg(lambda r, i=i: r["nodes"][i][k])) for i in range(nn))
            sent = avg(lambda r: r["stats"].get("sent") if r["client"] != "go" else r["stats"].get("publish_rate"))
            stopped = "; ".join(sorted({r["killed"].split(":")[0] for r in mine if r["killed"]} |
                                       {f"exit {r['exit']}" for r in mine if r["exit"] and not r["killed"]}))
            held = [r["sustained"] for r in mine if r.get("sustained") is not None]
            lines.append(f"| {key[0]} | {key[1]} | {key[2]} | {kind} | {len(good)} | "
                         f"{' '.join(mx.fmt(rate(r)) if r in good else 'STOP' for r in mine)} | {mx.fmt(m)} | "
                         f"{mx.fmt(sent)} | {mx.fmt(avg(lambda r: r['stats'].get('p50_ms')))} / "
                         f"{mx.fmt(avg(lambda r: r['stats'].get('p99_ms')))} | {per_node('cores')} | "
                         f"{per_node('peak_rss_mib')} | {stopped}{' held=' + str(held) if held else ''} | "
                         f"{' '.join(mx.fmt(r.get('dev_excess_mib')) for r in mine)} |")
        if means.get("sq") and means.get("rmq"):
            ratios.append(f"| {' '.join(key)} | {means['sq']:.0f} | {means['rmq']:.0f} | {means['sq'] / means['rmq']:.2f} |")
    stray = sorted({p for r in rows for p in r.get("stray_writes") or []})
    excess = sum(r.get("dev_excess_mib") or 0 for r in rows) / 1024
    return ("\n".join(lines) + "\n\n| run | SQ recv | RMQ recv | SQ/RMQ |\n|---|---|---|---|\n" + "\n".join(ratios) +
            f"\n\ndisk0 excess over idle, all segments: {excess:.2f} GiB. Stray writable files: {stray or 'none'}.\n")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("build", "block", "std", "summarize", "cleanup"):
        s = sub.add_parser(name)
        s.add_argument("--out", required=True)
        if name == "block":
            s.add_argument("--cell", required=True, help="exact cell name (matrix.py list)")
            s.add_argument("--block", type=int, default=1)
            s.add_argument("--deadline-s", type=float, default=280,
                           help="start no segment with less than 45 s of this left (one lock hold is 300 s)")
            s.add_argument("--cooldown-s-per-gib", type=float, default=COOL_S_PER_GIB,
                           help=f"idle seconds after a segment per GiB the disk moved (default {COOL_S_PER_GIB})")
            s.add_argument("--cooldown-cap-s", type=float, default=COOL_CAP_S)
            s.add_argument("--window-s", type=int, default=mx.WINDOW_S,
                           help=f"measured seconds (default {mx.WINDOW_S}, the matrix's); 2 halves the disk writes")
            s.add_argument("--max-gib", type=float, default=None,
                           help="refuse to start when the blocks already in --out have moved this many GiB on the disk")
            s.add_argument("--brokers", default="sq,rmq",
                           help="which brokers' segments the block runs, in the block's usual order (default sq,rmq)")
            s.add_argument("--stage-sample", type=int, default=None,
                           help="StrangeQ traces one message in N through its stages (0 off; default: the broker's); "
                                "each SQ segment records every node's /debug/stages over the measured window")
        if name == "std":
            s.add_argument("--cell", required=True, help="exact cell name (matrix.py list)")
            s.add_argument("--client", choices=("perftest-java", "omq", "go"), default="perftest-java",
                           help="go: this tree's cmd/perftest or cmd/mqtt-window-bench with the matrix flags")
            s.add_argument("--order", default="sq,rmq,rmq,sq", help="brokers, one fresh segment each; kind@R offers R msg/s to that segment (a ladder rung)")
            s.add_argument("--rate", type=int, default=0, help="aggregate offered msg/s (0: max rate)")
            s.add_argument("--label", default="", help="row label (default max, or rR at a rate)")
            s.add_argument("--warmup-s", type=int, default=STD_WARMUP_S)
            s.add_argument("--window-s", type=int, default=STD_WINDOW_S)
            s.add_argument("--cooldown-cap-s", type=float, default=STD_COOL_CAP_S)
            s.add_argument("--min-free-gib", type=float, default=STD_MIN_FREE_GIB,
                           help="refuse a segment, and kill a running client, under this much free disk")
            s.add_argument("--ramdisk-gib", type=float, default=0,
                           help="put each segment's broker data on fresh APFS RAM disks of this many GiB in all (0: the SSD)")
            s.add_argument("--ramdisk-layout", choices=("shared", "per-node"), default="shared",
                           help="shared: every node on one RAM disk (the RabbitMQ baseline's layout); per-node: each "
                                "cluster node on its own disk of a third of --ramdisk-gib")
            s.add_argument("--max-dev-gib", type=float, default=None,
                           help=f"kill the client when {DISK} has moved this many GiB in the segment (smoke cap)")
            s.add_argument("--perftest-jar", type=Path, help="rabbitmq-perf-test jar (--client perftest-java)")
            s.add_argument("--omq", type=Path, help="omq binary (--client omq)")
            s.add_argument("--stage-sample", type=int, default=None,
                           help="StrangeQ traces one message in N through its stages (0 off; default: the broker's)")
    args = p.parse_args(argv)
    if args.cmd == "std":
        return std_main(args)
    if args.cmd == "summarize":
        rows = mx.load_rows(Path(args.out) / "results.jsonl")
        print(std_summarize(args.out) if any(r.get("row") == "std" for r in rows) else summarize(args.out))
        return 0
    runner = Runner(args.out, getattr(args, "deadline_s", None), getattr(args, "cooldown_s_per_gib", COOL_S_PER_GIB),
                    getattr(args, "cooldown_cap_s", COOL_CAP_S), getattr(args, "window_s", mx.WINDOW_S),
                    getattr(args, "stage_sample", None), getattr(args, "brokers", "sq,rmq").split(","))
    if args.cmd == "build":
        runner.build()
        return 0
    if args.cmd == "cleanup":
        runner.cleanup()
        return 0
    if not set(runner.brokers) <= {"sq", "rmq"}:
        raise SystemExit(f"--brokers takes sq and/or rmq: {args.brokers}")
    cell = next((c for c in mx.build_cells() if c.name == args.cell), None)
    if cell is None or cell.kind != "sustained":
        raise SystemExit(f"not a sustained cell: {args.cell}")
    if not (runner.work / "amqp-server").exists():
        raise SystemExit("run `native.py build` first")
    if args.max_gib is not None and moved_gib(args.out) >= args.max_gib:
        raise SystemExit(f"write budget spent: {moved_gib(args.out):.1f} GiB moved, --max-gib {args.max_gib}")
    atexit.register(runner.cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    print(f"[native] {cell.name} block {args.block}", flush=True)
    return 0 if runner.block(cell, args.block) else 1


def std_main(args):
    cell = next((c for c in mx.build_cells() if c.name == args.cell), None)
    if cell is None or cell.kind != "sustained":
        raise SystemExit(f"not a sustained cell: {args.cell}")
    runner = Runner(args.out, None, COOL_S_PER_GIB, args.cooldown_cap_s, args.window_s)
    if not (runner.work / "amqp-server").exists():
        raise SystemExit("run `native.py build` first")
    runner.std, runner.warmup_s, runner.min_free_gib = True, args.warmup_s, args.min_free_gib
    runner.perftest_jar, runner.omq = args.perftest_jar, args.omq
    runner.stage_sample = args.stage_sample
    runner.ramdisk_gib, runner.ramdisk_layout, runner.max_dev_gib = args.ramdisk_gib, args.ramdisk_layout, args.max_dev_gib
    if args.ramdisk_gib > 8:
        raise SystemExit("--ramdisk-gib is capped at 8")
    if args.client == "perftest-java" and not (args.perftest_jar and cell.proto == "amqp"):
        raise SystemExit("--client perftest-java needs --perftest-jar and an AMQP cell")
    if args.client == "omq" and not (args.omq and cell.proto == "mqtt"):
        raise SystemExit("--client omq needs --omq and an MQTT cell")
    runner.raw.mkdir(parents=True, exist_ok=True)
    runner.emit({"row": "std-run", "cell": cell.name, "client": args.client, "order": args.order, "rate": args.rate,
                 "versions": client_versions(args.perftest_jar, args.omq), "t": time.time()})
    atexit.register(runner.cleanup)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    print(f"[std] {cell.name} {args.client} rate={args.rate or 'max'} order={args.order}", flush=True)
    ok = True
    try:
        for pos, item in enumerate(args.order.split(","), 1):
            kind, _, rate = item.partition("@")
            rate = int(rate) if rate else args.rate
            row = std_segment(runner, cell, kind, args.client, pos, rate, args.label or (f"r{rate}" if rate else ""))
            ok = ok and row["exit"] == 0 and not row["killed"]
    except (RuntimeError, subprocess.TimeoutExpired, OSError) as e:
        runner.emit({"row": "harness", "cell": cell.name, "error": str(e)[-800:], "trace": traceback.format_exc()[-2000:]})
        print(f"  harness error: {str(e)[-300:]}\n{traceback.format_exc()[-1500:]}", flush=True)
        ok = False
    finally:
        runner.cleanup()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
