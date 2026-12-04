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

def sq_native_config(topology, node, data, work, mqtt, stage_sample=None):
    """matrix.sq_config with the container's paths and shared-namespace ports replaced by this
    node's own, and the memory alarm in RabbitMQ's absolute form: natively there is no 2 GiB cgroup
    for the relative watermark to scale, so both brokers get the same 1228 MiB. stage_sample sets
    the per-message stage trace rate (one in N, 0 off); None keeps the broker's default."""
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
    del cfg["resourcealarms"]["memoryhighwatermark"]
    cfg["resourcealarms"]["memoryhighwatermarkabsolute"] = mx.RMQ_WATERMARK
    if mqtt:
        cfg["security"]["authenticationfilepath"] = str(work / "auth.json")
        cfg["mqtt"].update(address=f"127.0.0.1:{port('sq', 'mqtt', node)}", wsaddress=f"127.0.0.1:{port('sq', 'ws', node)}")
        cfg["management"].update(address="127.0.0.1", port=port("sq", "mgmt", node))
    return json.dumps(cfg, indent=2)


def rmq_native_config(topology, node, work, mqtt):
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
        out.append(f"{key} = {swaps[key]}" if key in swaps else line)
    return "\n".join(out) + "\n"


def rmq_env(node, base, conf, plugins, topology):
    name = mx.rmq_nodes()[node - 1] if topology == "cluster" else "rabbit1@localhost"
    env = dict(os.environ, RABBITMQ_NODENAME=name, RABBITMQ_NODE_PORT=str(port("rmq", "amqp", node)),
               RABBITMQ_DIST_PORT=str(port("rmq", "dist", node)), RABBITMQ_MNESIA_BASE=str(base / "mnesia"),
               RABBITMQ_LOG_BASE=str(base / "log"), RABBITMQ_CONFIG_FILE=str(conf),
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


def parse_iostat_total(text):
    """MiB every disk has moved since boot (`iostat -Id`, read and written)."""
    rows = [line.split() for line in text.splitlines()[2:3]]
    return sum(float(x) for x in rows[0][2::3]) if rows and rows[0] else None


def disk_total_mib():
    return parse_iostat_total(mx.sh("iostat", "-Id").stdout)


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
        self.root = runner.data / self.id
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
            data = self.root / f"n{i}"
            data.mkdir(parents=True)
            conf = self.root / f"n{i}.yaml"
            conf.write_text(sq_native_config(self.topology, i, data, w, mqtt, self.r.stage_sample))
            confs.append(conf)
            if self.topology == "cluster":
                mx.sh(w / "amqp-server", "--config", conf, "--initialize-cluster", check=True, timeout=120)
        for i, conf in zip(self.nodes, confs):
            self.pids.append(self._spawn([w / "amqp-server", "--config", conf], os.environ, self.root / f"n{i}.log").pid)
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
            base = self.root / f"n{i}"
            base.mkdir(parents=True)
            conf, plugins = base / "rabbitmq.conf", base / "enabled_plugins"
            conf.write_text(rmq_native_config(self.topology, i, w, mqtt))
            plugins.write_text(mx.rmq_plugins(self.features))
            name, env = rmq_env(i, base, conf, plugins, self.topology)
            self.rmq.append((name, env, base / "pid"))
            self._spawn([RMQ_SBIN / "rabbitmq-server"], env, self.root / f"n{i}.log")
        for (name, env, pidfile), proc, i in zip(self.rmq, self.procs, self.nodes):
            def up(name=name, env=env, proc=proc, i=i):
                if proc.poll() is not None:
                    raise RuntimeError(f"{name} exited: {(self.root / f'n{i}.log').read_text()[-600:]}")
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
        shutil.rmtree(self.root, ignore_errors=True)

    # -- observation
    def data_mib(self):
        out = []
        for i in self.nodes:
            f = mx.sh("du", "-sk", self.root / f"n{i}").stdout.split()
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
        self.instances, self.epmd = [], None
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


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("build", "block", "summarize", "cleanup"):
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
    args = p.parse_args(argv)
    if args.cmd == "summarize":
        print(summarize(args.out))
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


if __name__ == "__main__":
    sys.exit(main())
