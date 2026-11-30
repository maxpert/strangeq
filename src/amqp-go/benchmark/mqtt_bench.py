#!/usr/bin/env python3
"""Run reproducible MQTT 5 live-delivery profiles with EMQX eMQTT-Bench 0.6.4."""

import argparse
from contextlib import contextmanager
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen
import uuid


BUCKET = re.compile(r'e2e_latency_bucket\{le="([^"]+)"\}')


def counters(port):
    with urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as response:
        return parse_counters(response.read().decode())


def parse_counters(exposition):
    counts = {}
    for line in exposition.splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) < 2:
            continue
        key, value = fields[:2]
        if value.isdigit() and (key.isidentifier() or BUCKET.fullmatch(key)):
            counts[key] = int(value)
    return counts


def delta(before, after, key):
    count = after[key] - before[key]
    if count < 0:
        raise RuntimeError(f"benchmark counter reset: {key}")
    return count


def latency_bounds(before, after):
    buckets = sorted((float(match[1]), delta(before, after, key))
                     for key in after if (match := BUCKET.fullmatch(key)))
    total = delta(before, after, "e2e_latency_count")
    result = {}
    for quantile in (50, 95, 99):
        bound = next((limit for limit, count in buckets
                      if count >= math.ceil(total * quantile / 100)), math.inf)
        result[f"p{quantile}_upper_ms"] = bound if total and math.isfinite(bound) else None
    return result


def metric_ports():
    # Reserve two distinct loopback ports for this profile. Only the child
    # processes can bind the metrics endpoints after these sockets close.
    with socket.socket() as publisher, socket.socket() as subscriber:
        publisher.bind(("127.0.0.1", 0))
        subscriber.bind(("127.0.0.1", 0))
        return publisher.getsockname()[1], subscriber.getsockname()[1]


@contextmanager
def worker(command, log):
    with log.open("wb") as output:
        process = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        try:
            yield process
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def wait_for(port, process, key, value, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"load generator exited with status {process.returncode}")
        try:
            current = counters(port)
            if current[key] >= value:
                return current
            if current["connect_fail"] or current["sub_fail"] or current["pub_fail"]:
                raise RuntimeError(f"load generator reported failures while waiting for {key}")
        except URLError:
            pass
        time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {key} to reach {value}")


def command(args, role, host, port, transport, qos, count, topic, metrics_port):
    result = [args.tool, role, "-h", host, "-p", str(port), "-V", "5", "-q", str(qos),
              "-c", str(count), "-t", topic, "--payload-hdrs", "ts,cnt64" if args.messages else "ts",
              "--prometheus", "--restapi", f"127.0.0.1:{metrics_port}", "--active", "true"]
    if transport == "ws":
        result.append("--ws")
    if args.tls:
        result.append("--ssl")
        if args.cacertfile:
            result.extend(["--cacertfile", args.cacertfile])
    if args.username:
        result.extend(["--username", args.username, "--password", os.environ.get("MQTT_BENCH_PASSWORD", "")])
    return result


def run_profile(args, transport, qos, size, interval):
    port, sub_port = ((args.tcp_port, args.tcp_sub_port) if transport == "tcp"
                      else (args.ws_port, args.ws_sub_port))
    sub_host = args.sub_host or args.host
    topic = f"{args.topic_prefix}/{uuid.uuid4().hex}"
    filter_name = f"$share/bench/{topic}" if args.shared else topic
    pub_metrics, sub_metrics = metric_ports()
    sub = command(args, "sub", sub_host, sub_port or port, transport, qos, args.subscribers, filter_name, sub_metrics)
    pub = command(args, "pub", args.host, port, transport, qos, args.publishers, topic, pub_metrics)
    # eMQTT-Bench appends eight bytes for each enabled payload header.
    pub += ["-s", str(size - (16 if args.messages else 8)), "-I", str(interval),
            "-F", str(args.inflight), "-w"]
    if args.session_expiry:
        sub += ["-x", str(args.session_expiry)]
    if args.messages:
        pub += ["-L", str(args.messages), "--keep-connected"]
    with tempfile.TemporaryDirectory(prefix="strangeq-mqtt-bench-") as directory:
        pub_log, sub_log = (Path(directory) / f"{role}.log" for role in ("publisher", "subscriber"))
        try:
            with worker(sub, sub_log) as reader:
                initial_sub = wait_for(sub_metrics, reader, "sub", args.subscribers, args.ready_timeout)
                with worker(pub, pub_log) as writer:
                    ready_pub = wait_for(pub_metrics, writer, "connect_succ", args.publishers, args.ready_timeout)
                    if args.messages:
                        initial_pub = dict.fromkeys(ready_pub, 0)
                        final_pub = wait_for(pub_metrics, writer, "pub", args.messages, args.completion_timeout)
                        expected = args.messages * args.subscribers
                        wait_for(sub_metrics, reader, "recv", expected, args.drain_timeout)
                        time.sleep(0.1)
                        final_sub = counters(sub_metrics)
                        if (final_pub["pub"] != args.messages or final_sub["recv"] != expected
                                or "err_payload_hdr_cnt64" in sub_log.read_text(errors="replace")):
                            raise RuntimeError("finite run reported an unexpected receipt count or sequence")
                        elapsed = None
                    else:
                        time.sleep(args.warmup)
                        initial_sub, initial_pub = counters(sub_metrics), counters(pub_metrics)
                        start = time.monotonic()
                        time.sleep(args.duration)
                        final_sub, final_pub = counters(sub_metrics), counters(pub_metrics)
                        elapsed = time.monotonic() - start
                    for metrics in (final_pub, final_sub):
                        if any(metrics[key] for key in ("connect_fail", "sub_fail", "pub_fail", "reconnect_succ")):
                            raise RuntimeError("load generator reported connection, subscription, or publish failures")
                    if writer.poll() is not None or reader.poll() is not None:
                        raise RuntimeError("load generator exited during the profile")
                    if any("EXIT for" in log.read_text(errors="replace") for log in (pub_log, sub_log)):
                        raise RuntimeError("an eMQTT-Bench client exited during the profile")
                    if final_sub["recv"] == initial_sub["recv"]:
                        raise RuntimeError("no subscriber received a message in the measurement window")
        except (RuntimeError, OSError, KeyError) as error:
            for log in (pub_log, sub_log):
                if log.exists():
                    with log.open("rb") as source:
                        source.seek(max(0, log.stat().st_size - 4096))
                        print(source.read().decode(errors="replace"), end="", file=sys.stderr)
            raise RuntimeError(str(error)) from error
    writes_or_responses = delta(initial_pub, final_pub, "pub")
    complete = sum(delta(initial_pub, final_pub, key) for key in ("pub_succ", "pub_nosub")) if qos else None
    received = delta(initial_sub, final_sub, "recv")
    return {
        "mode": "finite" if args.messages else "steady", "transport": transport, "qos": qos,
        "size_bytes": size, "publishers": args.publishers, "subscribers": args.subscribers,
        "shared": args.shared, "session_expiry_seconds": args.session_expiry,
        "publisher_endpoint": f"{args.host}:{port}", "subscriber_endpoint": f"{sub_host}:{sub_port or port}",
        "inflight_limit": args.inflight, "interval_ms_per_publisher": interval,
        "target_publish_s": args.publishers * 1000 / interval if interval else None,
        "window_seconds": round(elapsed, 4) if elapsed else None, "writes_or_responses": writes_or_responses,
        "publisher_completions": complete, "subscriber_receipts": received,
        "publisher_completions_s": round(complete / elapsed, 1) if elapsed and complete is not None else None,
        "publisher_writes_s": round(writes_or_responses / elapsed, 1) if elapsed and qos == 0 else None,
        "subscriber_receipts_s": round(received / elapsed, 1) if elapsed else None,
        "target_interval_overruns": delta(initial_pub, final_pub, "pub_overrun"),
        "expected_receipts": expected if args.messages else None,
        **latency_bounds(initial_sub, final_sub),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tool", default="emqtt_bench", help="path to eMQTT-Bench 0.6.4")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--sub-host")
    for name, default in (("tcp-port", 1883), ("ws-port", 8083), ("tcp-sub-port", 0), ("ws-sub-port", 0)):
        parser.add_argument(f"--{name}", type=int, default=default)
    parser.add_argument("--transport", nargs="+", choices=("tcp", "ws"), default=["tcp"])
    parser.add_argument("--qos", nargs="+", type=int, choices=(0, 1, 2), default=[0, 1, 2])
    parser.add_argument("--size", nargs="+", type=int, default=[1024])
    parser.add_argument("--interval-ms", nargs="+", type=int, default=[0], help="zero sends as fast as clients allow")
    parser.add_argument("--publishers", type=int, default=1)
    parser.add_argument("--subscribers", type=int, default=1)
    parser.add_argument("--inflight", type=int, default=16)
    parser.add_argument("--warmup", type=float, default=5)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--ready-timeout", type=float, default=30)
    parser.add_argument("--completion-timeout", type=float, default=120)
    parser.add_argument("--drain-timeout", type=float, default=10)
    parser.add_argument("--messages", type=int, default=0, help="finite sequence-checked run with one publisher")
    parser.add_argument("--shared", action="store_true")
    parser.add_argument("--session-expiry", type=int, default=0, help="subscriber session expiry in seconds")
    parser.add_argument("--topic-prefix", default="strangeq-bench")
    parser.add_argument("--username", help="read password from MQTT_BENCH_PASSWORD")
    parser.add_argument("--tls", action="store_true")
    parser.add_argument("--cacertfile")
    args = parser.parse_args()
    args.tool = os.path.abspath(args.tool) if os.sep in args.tool else args.tool
    if (min(args.size) <= (16 if args.messages else 8) or min(args.interval_ms) < 0
            or min(args.publishers, args.subscribers, args.duration, args.ready_timeout,
                   args.completion_timeout, args.drain_timeout) <= 0
            or args.warmup < 0 or args.inflight < 0 or args.messages < 0 or args.session_expiry < 0
            or args.messages and (args.publishers != 1 or args.shared)):
        parser.error("invalid profile dimensions or timeout; finite runs require one publisher without sharing")
    try:
        for transport in args.transport:
            for qos in args.qos:
                for size in args.size:
                    for interval in args.interval_ms:
                        print(json.dumps(run_profile(args, transport, qos, size, interval)), flush=True)
    except (RuntimeError, OSError) as error:
        parser.exit(1, f"MQTT benchmark failed: {error}\n")


if __name__ == "__main__":
    main()
