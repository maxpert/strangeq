import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

import matrix as mx


def cell(name):
    return next(c for c in mx.build_cells() if c.name == name)


def js(consumed=40000, confirmed=40000, measured_ns=4_000_000_000, **kw):
    out = {"schema": 2, "tool": "perftest", "mode": "timed", "measured_ns": measured_ns,
           "window": {"published": confirmed, "confirmed": confirmed, "consumed": consumed},
           "lat_sched_us": [[1000, 98], [5000, 2]], "lat_actual_us": [[800, 99], [4000, 1]],
           "lag": {"bound": 20000, "max": 1000, "at_window_start": 100, "at_window_end": 200},
           "series": {"recv": [5000, 10000, 10000, 10000, 10000, 10000]}, "stalled": False, "fail": []}
    out.update(kw)
    return out


def seg(side, block, seq, metrics, valid=True, attempt=1, decisive=(), hist=None):
    return {"row": "segment", "cell": "c", "side": side, "block": block, "seq": seq, "attempt": attempt,
            "valid": valid, "metrics": metrics, "decisive": list(decisive), "reasons": [] if valid else ["x"],
            "client_json": {"lat_sched_us": hist or []}, "instance": "i", "broker": "sq" if side == "a" else "rmq"}


def block_rows(block, a_vals, b_vals, metric="e2e_rate", attempt=1, seq0=0, ok=True):
    rows, seq = [], seq0
    for va, vb in zip(a_vals, b_vals):
        seq += 1
        rows.append(seg("a", block, seq, {metric: va}, attempt=attempt))
        seq += 1
        rows.append(seg("b", block, seq, {metric: vb}, attempt=attempt))
    rows.append({"row": "block", "cell": "c", "block": block, "attempt": attempt, "ok": ok})
    return rows


class CatalogueTest(unittest.TestCase):
    def test_cells(self):
        cells = mx.build_cells()
        names = [c.name for c in cells]
        self.assertEqual(len(names), len(set(names)))
        kinds = {}
        for c in cells:
            kinds[c.kind] = kinds.get(c.kind, 0) + 1
        self.assertEqual(kinds["backlog"], 3)  # backlog replaced publish-only and consume-only
        self.assertEqual(kinds["accumulate"], 1)
        self.assertFalse([n for n in names if "publish-only" in n or "consume-only" in n])
        for n in ("single-mqtt-ws-4pub-64k-at1000", "cluster-mqtt-4pub-1k", "single-http-32conn-1k",
                  "single-sse-16sub-1k", "single-amqp-1p1c-1k-at40000", "cluster-amqp-backlog-1k"):
            self.assertIn(n, names)
        self.assertFalse([n for n in names if "rmqpf" in n])  # both brokers stay at MQTT defaults
        self.assertTrue(cell("single-http-32conn-1k").scored)  # main ruling 2: HTTP and SSE are in the tally
        self.assertTrue(cell("single-sse-16sub-1k").scored)

    def test_lag_bound_and_groups(self):
        self.assertEqual(cell("single-amqp-1p1c-1k").lag_bound, 20000)
        self.assertEqual(cell("single-amqp-1p1c-64k").lag_bound, 2000)
        self.assertEqual(cell("cluster-amqp-1p1c-1k").lag_bound, 5000)  # calibration E4
        self.assertEqual(cell("cluster-mqtt-4pub-1k").lag_bound, 2000)  # bench-v2-screen1 non-stationary at 20,000
        self.assertEqual(cell("single-mqtt-4pub-1k").lag_bound, 20000)
        self.assertEqual(cell("single-amqp-1p1c-1k").group, cell("single-amqp-1p4c-64k").group)
        self.assertEqual(cell("single-sse-16sub-1k").group, "mqtt")
        self.assertIsNone(cell("cluster-amqp-1p1c-1k").group)
        self.assertIsNone(cell("single-amqp-backlog-1k").group)
        self.assertEqual(mx.AA_CELL.kinds(), ("sq", "sq"))

    def test_aa_control_in_full_tiers(self):
        self.assertIn(mx.AA_CELL, mx.tier_cells("certify", "."))
        self.assertIn(mx.AA_CELL, mx.tier_cells("screen", "."))
        self.assertNotIn(mx.AA_CELL, mx.tier_cells("screen", "1p1c-1k$"))
        self.assertEqual(mx.tier_cells("screen", "^aa-.*"), [mx.AA_CELL])  # a split full SCREEN
        self.assertNotIn(mx.AA_CELL, mx.tier_cells("confirm", "."))


class SettingsTest(unittest.TestCase):
    def test_sq_mqtt_window_from_the_tree(self):
        with tempfile.TemporaryDirectory() as d:
            t = Path(d)
            (t / "config").mkdir()
            (t / "mqtt").mkdir()
            (t / "mqtt" / "offline_replay.go").write_text("package mqtt\n\nconst offlineReplayBatch = 16\n")
            (t / "config" / "config.go").write_text("MQTT: interfaces.MQTTConfig{\n\tEnabled: false,\n},\n"
                                                    "Engine: X{\n\tPrefetch: 99,\n},\n")
            self.assertEqual(mx.sq_mqtt_window(t), "16 (no mqtt.prefetch key in this tree: offlineReplayBatch)")
            (t / "config" / "config.go").write_text("MQTT: interfaces.MQTTConfig{\n\tEnabled: false,\n"
                                                    "\tPrefetch:      10,\n},\n")
            self.assertEqual(mx.sq_mqtt_window(t), "mqtt.prefetch 10")
            note = mx.settings_note(mx.sq_mqtt_window(t))
            self.assertIn("StrangeQ min(mqtt.prefetch 10, client receive-max)", note)
            self.assertIn("RabbitMQ mqtt.prefetch 10", note)


class ArgsTest(unittest.TestCase):
    def test_perftest_sustained(self):
        a = mx.perftest_args(cell("cluster-amqp-1p2c-1k"), "amqp://x", "bm-q-1")
        for flag, val in (("-queue", "bm-q-1"), ("-warmup", "1s"), ("-duration", "4s"), ("-max-lag", "5000"),
                          ("-consumers", "2"), ("-queue-type", "quorum"), ("-stall-timeout", "10s")):
            self.assertEqual(a[a.index(flag) + 1], val, flag)
        self.assertIn("-delete-queues", a)
        self.assertNotIn("-rate", a)
        b = mx.perftest_args(cell("single-amqp-1p1c-64k-at2000"), "amqp://x", "q")
        self.assertEqual(b[b.index("-rate") + 1], "2000")
        self.assertEqual(b[b.index("-max-lag") + 1], "2000")
        self.assertNotIn("-queue-type", b)

    def test_perftest_backlog_and_accumulate(self):
        a = mx.perftest_args(cell("single-amqp-backlog-1k"), "amqp://x", "q", n=300000)
        self.assertEqual(a[a.index("-prefill") + 1], "300000")
        self.assertIn("-prefill-pause", a)
        self.assertNotIn("-max-lag", a)  # perftest: -prefill rejects -warmup and -max-lag (exit 2)
        self.assertNotIn("-warmup", a)
        b = mx.perftest_args(cell("single-amqp-accumulate-1k-at20000"), "amqp://x", "q")
        self.assertEqual(b[b.index("-role") + 1], "producer")
        self.assertEqual(b[b.index("-duration") + 1], "60s")

    def test_mqtt_symmetric_except_protocol(self):
        ports = mx.slot_ports(47672, 0)
        c = cell("single-mqtt-4pub-1k-at10000")
        self.assertEqual(mx.mqtt_args(c, "sq", ports), mx.mqtt_args(c, "rmq", ports))
        ws = mx.mqtt_args(cell("single-mqtt-ws-1pub-1k"), "sq", ports)
        self.assertEqual(ws[ws.index("-transport") + 1], "ws")
        self.assertEqual(ws[ws.index("-endpoint") + 1], f"127.0.0.1:{ports['ws']}")
        h_sq = mx.mqtt_args(cell("single-http-32conn-1k"), "sq", ports)
        h_rmq = mx.mqtt_args(cell("single-http-32conn-1k"), "rmq", ports)
        self.assertEqual(h_sq[h_sq.index("-http-api") + 1], "strangeq")
        self.assertEqual(h_rmq[h_rmq.index("-http-api") + 1], "rabbitmq-mgmt")
        self.assertEqual(h_rmq[h_rmq.index("-pub-endpoint") + 1], f"127.0.0.1:{ports['mgmt']}")
        s_sq = mx.mqtt_args(cell("single-sse-16sub-1k"), "sq", ports)
        s_rmq = mx.mqtt_args(cell("single-sse-16sub-1k"), "rmq", ports)
        self.assertEqual(s_sq[s_sq.index("-sub-transport") + 1], "sse")
        self.assertEqual(s_rmq[s_rmq.index("-sub-transport") + 1], "ws")
        self.assertEqual(s_rmq[s_rmq.index("-sub-qos") + 1], "0")
        self.assertEqual(s_sq[s_sq.index("-subscribers") + 1], "16")


class ConfigTest(unittest.TestCase):
    def test_symmetric_watermark(self):
        sq = json.loads(mx.sq_config("process", 5672, 9419, {"local": True}))
        self.assertEqual(sq["resourcealarms"], {"enabled": True, "memoryhighwatermark": 0.6, "hysteresis": 0,
                                                "checkintervalms": 1000})
        self.assertIn("vm_memory_high_watermark.absolute = 1228MiB", mx.rmq_config(5672))
        self.assertEqual(int(0.6 * 2048), 1228)

    def test_mqtt_and_cluster(self):
        sq = json.loads(mx.sq_config("barrier", 5673, 9420, {}, mqtt=True, node=2))
        self.assertEqual(sq["mqtt"]["address"], "0.0.0.0:1884")
        self.assertTrue(sq["mqtt"]["wsenabled"])
        r = mx.rmq_config(5673, mqtt=True, cluster_nodes=mx.rmq_nodes(), node=2)
        self.assertIn("mqtt.durable_queue_type = quorum", r)
        self.assertIn("mqtt.listeners.tcp.default = 1884", r)
        self.assertNotIn("durable_queue_type", mx.rmq_config(5672, mqtt=True))
        self.assertNotIn("mqtt.prefetch", mx.rmq_config(5672, mqtt=True))
        self.assertEqual(mx.rmq_plugins(("mqtt", "http")), "[rabbitmq_prometheus,rabbitmq_mqtt,rabbitmq_web_mqtt,rabbitmq_management].\n")
        self.assertEqual(mx.rmq_plugins(()), "[rabbitmq_prometheus].\n")


class ParseTest(unittest.TestCase):
    def test_bench_json_last_line(self):
        text = "[1s]  sent: 5/s  recv: 5/s\nBENCH_JSON {\"a\": 1}\nBENCH_JSON {\"a\": 2}\n"
        self.assertEqual(mx.parse_bench_json(text), {"a": 2})
        self.assertIsNone(mx.parse_bench_json("no json"))

    def test_metrics_are_window_means(self):
        m = mx.segment_metrics(cell("single-amqp-1p1c-1k"), js(consumed=40000, confirmed=44000))
        self.assertAlmostEqual(m["e2e_rate"], 10000)
        self.assertAlmostEqual(m["publish_rate"], 11000)
        self.assertAlmostEqual(m["p50_ms"], 1.0)
        self.assertAlmostEqual(m["p99_ms"], 5.0)
        self.assertAlmostEqual(m["p99_actual_ms"], 0.8)

    def test_backlog_rates_use_count_thresholds(self):
        b = {"backlog": {"n": 100000, "publish_ns": 900_000_000, "consume_ns": 450_000_000}}
        m = mx.segment_metrics(cell("single-amqp-backlog-1k"), b)
        self.assertAlmostEqual(m["publish_rate"], 100000)
        self.assertAlmostEqual(m["consume_rate"], 200000)

    def test_proc_and_metrics(self):
        p = mx.parse_proc_mem("VmHWM:\t 2048 kB\nVmRSS:\t 1024 kB\nVmHWM:\t 1024 kB\nVmRSS:\t 1024 kB\nusage_usec 77\n")
        self.assertEqual(p, {"rss_kib": 2048, "hwm_kib": 3072, "usage_usec": 77})
        live = mx.parse_sq_metrics('amqp_memory_heap_bytes 1\ngo_memstats_heap_inuse_bytes 7\n')
        self.assertEqual(live["heap_inuse_bytes"], 7)  # the live gauge beats the 60 s ticker's
        s = mx.parse_sq_metrics('amqp_memory_heap_bytes 8.0e+08\nprocess_resident_memory_bytes 1e9\n'
                                'amqp_queue_messages_ready{queue="a"} 10\namqp_queue_messages_ready{queue="b"} 5\n'
                                'amqp_resource_alarm_active{resource="memory"} 1\n'
                                'amqp_resource_alarm_active{resource="disk"} 0\n')
        self.assertEqual(s, {"groups_led": None, "heap_inuse_bytes": 8e8, "rss_bytes": 1e9, "ready": 15, "alarms": ["memory"],
                             "qos0_dropped": None})
        d = mx.parse_sq_metrics('amqp_mqtt_live_dropped_total{reason="qos0_backlog"} 4097\n')
        self.assertEqual(d["qos0_dropped"], 4097)


class GateTest(unittest.TestCase):
    def test_clean(self):
        self.assertEqual(mx.gate(cell("single-amqp-1p1c-1k"), 0, js()), ([], []))

    def test_client_fail_reasons_rerun(self):
        r, d = mx.gate(cell("single-amqp-1p1c-1k"), 1, js(fail=["lost 3"]))
        self.assertEqual((r, d), (["lost 3"], []))
        r, d = mx.gate(cell("single-amqp-1p1c-1k"), 2, None)
        self.assertTrue(r and not d)
        r, d = mx.gate(cell("single-amqp-1p1c-1k"), 1, js())
        self.assertEqual(r, ["exit 1"])

    def test_stall_is_decisive_only_for_backlog(self):
        r, d = mx.gate(cell("single-amqp-1p1c-1k"), 3, js(stalled=True, fail=["stalled"]))
        self.assertEqual((r, d), (["stalled"], []))
        r, d = mx.gate(cell("single-amqp-backlog-1k"), 3, {"stalled": True, "fail": ["stalled"]})
        self.assertEqual((r, d), ([], ["stalled (wedged)"]))
        # a killed wedge is decided on the first attempt: no failure reason, so no rerun (bench-v2-screen1)
        r, d = mx.gate(cell("single-amqp-accumulate-1k-at20000"), -9, None, killed="no progress for 15s")
        self.assertEqual((r, d), ([], ["driver killed client: no progress for 15s"]))
        r, d = mx.gate(cell("single-amqp-1p1c-1k"), -9, None, killed="no progress for 15s")
        self.assertEqual(r, ["driver killed client: no progress for 15s", "exit -9, no BENCH_JSON"])
        self.assertEqual(d, [])

    def test_client_reports_its_stall_before_the_driver_kills_it(self):
        self.assertGreater(mx.DRIVER_STALL_S, mx.STALL_S)
        self.assertEqual(mx.run_clients.__defaults__[0], mx.DRIVER_STALL_S)
        a = mx.perftest_args(cell("single-amqp-1p1c-1k"), "amqp://x", "q")
        self.assertEqual(a[a.index("-stall-timeout") + 1], f"{mx.STALL_S}s")

    def test_keep_up_is_decisive(self):
        c = cell("single-amqp-1p1c-1k-at20000")
        self.assertEqual(mx.gate(c, 0, js(confirmed=79200))[1], [])  # exactly 99% of 20k/s over 4 s
        self.assertEqual(mx.gate(c, 0, js(confirmed=79199))[1], ["below 99% of offered 20000/s"])
        self.assertEqual(mx.gate(cell("single-amqp-1p1c-1k"), 0, js(confirmed=10))[1], [])  # uncapped: no gate

    def test_loss_is_decisive(self):
        r, d = mx.gate(cell("single-sse-1sub-1k-at2000"), 0, js(loss={"fraction": 0.01}))
        self.assertEqual(d, ["loss 1.0000%"])
        self.assertEqual(mx.gate(cell("single-sse-16sub-1k"), 0, js(loss={"fraction": 0.0}))[1], [])

    def test_drop_rule_loss_is_reported_not_forfeited(self):
        """main ruling 2026-12-02: uncapped SSE 16sub loss the QoS 0 drop counter covers is spec."""
        c, lossy = cell("single-sse-16sub-1k"), js(loss={"expected": 1000, "received_unique": 990, "fraction": 0.01})
        self.assertTrue(c.drop_rule)
        self.assertEqual(mx.gate(c, 0, lossy, dropped=10), ([], []))
        self.assertEqual(mx.gate(c, 0, lossy, dropped=25), ([], []))  # drops of messages a duplicate path later re-sent
        self.assertEqual(mx.drop_rule_loss(c, lossy, 10), {"lost": 10, "dropped": 10, "fraction": 0.01})
        self.assertIsNone(mx.drop_rule_loss(c, js(loss={"expected": 9, "received_unique": 9, "fraction": 0}), 3))

    def test_loss_the_drop_counter_does_not_cover_forfeits(self):
        c, lossy = cell("single-sse-16sub-1k"), js(loss={"expected": 1000, "received_unique": 990, "fraction": 0.01})
        self.assertEqual(mx.gate(c, 0, lossy, dropped=9)[1], ["loss 1.0000% (10 lost, QoS 0 drop counter +9)"])
        self.assertEqual(mx.gate(c, 0, lossy, dropped=0)[1], ["loss 1.0000% (10 lost, QoS 0 drop counter +0)"])
        self.assertEqual(mx.gate(c, 0, lossy)[1], ["loss 1.0000% (10 lost, QoS 0 drop counter +None)"])  # no counter
        # only the uncapped cell carries the rule: the capped one and 1sub stay lossless-or-forfeit
        for name in (f"single-sse-16sub-1k-at{mx.SSE_16SUB_LOSSLESS}", "single-sse-1sub-1k-at2000"):
            self.assertFalse(cell(name).drop_rule)
            self.assertEqual(mx.gate(cell(name), 0, lossy, dropped=10)[1][0], "loss 1.0000%")

    def test_capped_16sub_cell(self):
        c = cell(f"single-sse-16sub-1k-at{mx.SSE_16SUB_LOSSLESS}")
        self.assertEqual((c.kind, c.subscribers, c.rate, c.proto, c.scored), ("latency", 16, mx.SSE_16SUB_LOSSLESS, "sse", True))
        self.assertGreater(c.rate, 0)
        self.assertEqual(c.metrics()[0], ["p50_ms"])  # scored on latency

    def test_flags(self):
        f = mx.segment_flags(cell("single-amqp-1p1c-1k"), js(confirmed=10000))
        self.assertAlmostEqual(f["lag_growth"], 0.01)
        self.assertAlmostEqual(f["warmup_gap"], 0.0)
        self.assertEqual(mx.segment_flags(cell("single-amqp-backlog-1k"), {}), {})


class PlacementTest(unittest.TestCase):
    def test_cluster_queue_names_fix_placement(self):
        self.assertEqual(mx.segment_queue(cell("cluster-amqp-1p1c-1k-leader-local"), 7), "perf-test-l1")
        self.assertEqual(mx.segment_queue(cell("cluster-amqp-1p1c-1k-leader-remote"), 7), "perf-test")
        # the default cells are leader-local on both brokers (main ruling 2026-12-02)
        self.assertEqual(mx.segment_queue(cell("cluster-amqp-1p1c-1k"), 7), "perf-test-l1")
        self.assertEqual(mx.segment_queue(cell("cluster-amqp-1p2c-1k"), 7), "perf-test-l1")
        self.assertEqual(mx.segment_queue(cell("cluster-amqp-1p2c-1k"), 8), "perf-test-l1")  # stable across segments
        self.assertNotEqual(mx.segment_queue(cell("single-amqp-1p1c-1k"), 1),
                            mx.segment_queue(cell("single-amqp-1p1c-1k"), 2))

    def test_placement_recorded_before_the_segment_deletes_the_queue(self):
        from types import SimpleNamespace as NS
        calls, rows = [], []
        runner = NS(emit=rows.append, predeclare=lambda c, i, q, force=False: calls.append((i.kind, q, force)))
        rmq = NS(kind="rmq", id="r1", placement_recorded=False, placement=lambda: "perf-test quorum rabbit1")
        sq = NS(kind="sq", id="s1", placement_recorded=False)
        c = cell("cluster-amqp-1p1c-1k")
        for inst in (sq, rmq, rmq):
            mx.Runner.record_placement(runner, c, inst, "perf-test")
        self.assertEqual(calls, [("sq", "perf-test", True), ("rmq", "perf-test", True)])  # both alike, once each
        self.assertEqual(rows, [{"row": "placement", "cell": c.name, "instance": "r1", "text": "perf-test quorum rabbit1"}])
        mx.Runner.record_placement(runner, cell("single-amqp-1p1c-1k"), NS(kind="rmq", placement_recorded=False), "q")
        mx.Runner.record_placement(runner, cell("cluster-mqtt-1pub-1k"), NS(kind="rmq", placement_recorded=False), "q")
        self.assertEqual(len(calls), 2)

    def test_groups_led(self):
        self.assertEqual(mx.parse_sq_metrics("amqp_cluster_raft_groups_led 12\n")["groups_led"], 12)


class AuthTest(unittest.TestCase):
    def test_rabbitmq_sha256_form(self):
        import base64, hashlib
        h = mx.password_hash("benchpw", salt=b"\x01\x02\x03\x04")
        raw = base64.b64decode(h)
        self.assertEqual(raw[:4], b"\x01\x02\x03\x04")
        self.assertEqual(raw[4:], hashlib.sha256(b"\x01\x02\x03\x04benchpw").digest())
        self.assertEqual(len(base64.b64decode(mx.password_hash("x"))), 36)

    def test_one_hash_for_both_brokers(self):
        h = mx.password_hash("benchpw")
        d = json.loads(mx.rmq_definitions(h))
        self.assertEqual(d["users"][0]["password_hash"], h)
        self.assertEqual(d["users"][0]["hashing_algorithm"], "rabbit_password_hashing_sha256")
        sq = json.loads(mx.sq_auth_file(h, True))["users"][0]
        self.assertEqual((sq["password_hash"], sq["hashing_algorithm"]), (h, "rabbit_password_hashing_sha256"))
        old = json.loads(mx.sq_auth_file(h, False, "$2y$10$x"))["users"][0]
        self.assertEqual(old["password_hash"], "$2y$10$x")
        self.assertNotIn("hashing_algorithm", old)
        self.assertIn("load_definitions = /etc/rabbitmq/bm-definitions.json", mx.rmq_config(5672, mqtt=True))
        self.assertNotIn("default_pass", mx.rmq_config(5672, mqtt=True))

    def test_http_pending_until_sq_verifies_sha256(self):
        with tempfile.TemporaryDirectory() as d:
            rows = block_rows(1, [70, 72], [5000, 5100])
            for r in rows:
                r["cell"], r["tier"] = "single-http-32conn-1k", "screen"
                r.setdefault("flags", {})
            (Path(d) / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            (Path(d) / "meta.json").write_text(json.dumps({"auth": "... HTTP cells PENDING"}))
            text, tally = mx.summarize(d)
            self.assertIn("PENDING", text)
            self.assertEqual(tally["screen"]["rows"], {})
            (Path(d) / "meta.json").write_text(json.dumps({"auth": "RabbitMQ SHA-256 form on both brokers"}))
            self.assertEqual(mx.summarize(d)[1]["screen"]["rows"], {"LOSS": 1})


    def test_forfeits_are_not_harness_failures(self):
        with tempfile.TemporaryDirectory() as d:
            rows = block_rows(1, [100, 100], [100, 100])
            rows[0].update(reasons=["exit 2, no BENCH_JSON"], valid=False)
            rows[1].update(decisive=["below 99% of offered 5000/s"])
            for r in rows:
                r["cell"], r["tier"] = "single-amqp-1p1c-1k", "screen"
                r.setdefault("flags", {})
            (Path(d) / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            text = mx.summarize(d)[0]
            harness, forfeits = text.split("## Harness failures")[1].split("## Forfeits")
            self.assertIn("exit 2, no BENCH_JSON", harness)
            self.assertNotIn("below 99%", harness)
            self.assertNotIn("b1 a1 b rmq", harness)  # the forfeiting segment is not listed at all
            self.assertIn("b1 a1 b rmq: below 99% of offered 5000/s", forfeits)
            self.assertNotIn("exit 2", forfeits)

    def test_screen_aa_control_voids_on_a_decided_verdict(self):
        with tempfile.TemporaryDirectory() as d:
            def write(b_vals, a_vals=(60000, 61000)):
                rows = block_rows(1, list(a_vals), b_vals)
                for r in rows:
                    r["cell"], r["tier"] = mx.AA_CELL.name, "screen"
                    r.setdefault("flags", {})
                (Path(d) / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            write([60500, 60200])
            self.assertIn("A/A control: passed", mx.summarize(d)[0])
            write([30000, 30500])
            self.assertIn("A/A control: VOID RUN, A/A decided e2e_rate", mx.summarize(d)[0])
            # noisy replicates: judged with the run's pooled noise (UNCLEAR), not the 5% default (WIN)
            write([50000, 70000], a_vals=(60000, 100000))
            self.assertIn("A/A control: passed", mx.summarize(d)[0])


class QuiesceTest(unittest.TestCase):
    def inst(self, topology, cores):
        i = object.__new__(mx.Instance)
        i.topology = topology
        i.cpu_usec = lambda: int(time.monotonic() * 1e6 * cores)
        return i

    def test_threshold_is_per_node(self):
        waited, cores = self.inst("cluster", 0.10).quiesce(limit_s=0.5, poll_s=0.02)
        self.assertLess(waited, 0.3)  # 0.10 cores over 3 nodes is calm
        self.assertAlmostEqual(cores, 0.10, delta=0.03)
        waited, _ = self.inst("single", 0.10).quiesce(limit_s=0.2, poll_s=0.02)
        self.assertGreaterEqual(waited, 0.2)  # 0.10 cores on one node is not
        waited, _ = self.inst("single", 0.02).quiesce(limit_s=0.5, poll_s=0.02)
        self.assertLess(waited, 0.3)


class BoundTest(unittest.TestCase):
    def test_bound_by(self):
        self.assertEqual(mx.bound_by(3.2, 0.5, 4), "broker-bound")
        self.assertEqual(mx.bound_by(3.1, 2.0, 4), "neither (latency/window-bound)")
        self.assertEqual(mx.bound_by(1.9, 1.0, 4), "client-bound?")
        self.assertEqual(mx.bound_by(1.9, 0.9, 4), "neither (latency/window-bound)")
        self.assertEqual(mx.bound_by(2.0, 3.0, 4), "neither (latency/window-bound)")

    def test_idle_neighbour_note(self):
        rows = []
        for side, ncpu in (("a", 0.8), ("a", 1.2), ("b", 0.04)):
            r = seg(side, 1, len(rows) + 1, {"e2e_rate": 1})
            r.update(wall_s=4.0, neighbour_cpu_s=ncpu)
            rows.append(r)
        note = mx.cell_notes(cell("single-amqp-1p1c-1k"), rows)["cell"]
        self.assertIn("idle neighbour while measured a=0.25 cores / b=0.01 cores", note)

    def test_rmq_prometheus(self):
        r = mx.parse_rmq_metrics("rabbitmq_process_resident_memory_bytes 2.5e8\nerlang_vm_memory_bytes_total{kind=\"processes\"} 9\n"
                                 "rabbitmq_queue_messages_ready 12\nrabbitmq_alarms_memory_used_watermark 1\n"
                                 "rabbitmq_alarms_free_disk_space_watermark 0\n")
        self.assertEqual(r, {"rss_bytes": 2.5e8, "erlang_total_bytes": 9, "ready": 12, "alarms": ["memory_used_watermark"],
                             "qos0_dropped": None})
        d = mx.parse_rmq_metrics(
            'rabbitmq_global_messages_dead_lettered_maxlen_total{queue_type="rabbit_quorum_queue",dead_letter_strategy="disabled"} 50\n'
            'rabbitmq_global_messages_dead_lettered_maxlen_total{queue_type="rabbit_mqtt_qos0_queue",dead_letter_strategy="disabled"} 7\n'
            'rabbitmq_global_messages_dead_lettered_maxlen_total{queue_type="rabbit_classic_queue",dead_letter_strategy="at_most_once"} 9\n')
        self.assertEqual(d["qos0_dropped"], 7)  # only the MQTT QoS 0 pseudo-queue's drops
        self.assertIn("rabbitmq_prometheus", mx.rmq_plugins(()))
        self.assertIn("prometheus.tcp.port = 15693", mx.rmq_config(5673, node=2))

    def test_multi_publisher_64k(self):
        c = cell("single-amqp-4p4c-64k")
        a = mx.perftest_args(c, "amqp://x", "q")
        self.assertEqual(a[a.index("-producers") + 1], "4")
        self.assertEqual(a[a.index("-consumers") + 1], "4")
        a = mx.perftest_args(cell("single-amqp-1p1c-64k"), "amqp://x", "q")
        self.assertEqual(a[a.index("-producers") + 1], "1")


class AnalysisTest(unittest.TestCase):
    def test_pairs_by_block_and_failed_attempts_excluded(self):
        rows = block_rows(1, [200, 210], [100, 100], attempt=1, ok=False)
        rows += block_rows(1, [300, 310], [100, 100], attempt=2, seq0=10)
        pairs = mx.metric_pairs(mx.good_segments(rows), "e2e_rate")
        self.assertEqual(pairs, [(300, 100), (310, 100)])
        self.assertEqual(mx.failed_sides(rows), set())

    def test_failed_twice_fails_the_side(self):
        rows = [seg("a", 1, 1, {}, valid=True), seg("b", 1, 2, {}, valid=False),
                {"row": "block", "block": 1, "attempt": 1, "ok": False},
                seg("a", 1, 3, {}, attempt=2), seg("b", 1, 4, {}, valid=False, attempt=2),
                {"row": "block", "block": 1, "attempt": 2, "ok": False}]
        self.assertEqual(mx.failed_sides(rows), {"b"})
        v = mx.cell_verdicts(cell("single-amqp-1p1c-1k"), rows, "98.33", None, True, "paired")
        self.assertEqual(v["e2e_rate"]["verdict"], "WIN (forfeit)")

    def test_forfeit(self):
        rows = block_rows(1, [100, 100], [100, 100])
        rows[0]["decisive"] = ["below 99% of offered 20000/s"]
        v = mx.cell_verdicts(cell("single-amqp-1p1c-1k-at20000"), rows, "98.33", None, True, "paired")
        self.assertEqual(v["p50_ms"]["verdict"], "LOSS (forfeit)")
        rows[2]["decisive"] = ["x"]
        self.assertEqual(mx.forfeit_word({"a"}, {"b": ["x"]}), "FAIL both")

    def test_paired_verdict_over_looks(self):
        c = cell("single-amqp-1p1c-1k")
        rows = block_rows(1, [200, 205], [100, 101]) + block_rows(2, [198, 202], [100, 99], seq0=10)
        rows += [{"row": "rss", "side": "a", "hwm_mib": 60}, {"row": "rss", "side": "b", "hwm_mib": 280}]
        v = mx.cell_verdicts(c, rows, "98.33", None, False, "paired")
        self.assertEqual(v["e2e_rate"]["verdict"], "WIN")
        self.assertEqual(v["e2e_rate"]["n"], 4)
        self.assertEqual(v["rss_mib"]["verdict"], "WIN")
        self.assertTrue(mx.cell_decided(c, rows, "98.33", None, 2))
        near = block_rows(1, [100, 104], [100, 100]) + block_rows(2, [99, 106], [100, 100], seq0=10)
        self.assertFalse(mx.cell_decided(c, near, "98.33", None, 2))
        self.assertEqual(mx.cell_verdicts(c, near, "98.33", None, True, "paired")["e2e_rate"]["verdict"],
                         "UNRESOLVED")

    def test_p99_does_not_extend_past_four_blocks(self):
        c = cell("single-amqp-1p1c-1k-at20000")
        rows = []
        h_a = ([[1000, 98], [2000, 2]], [[1000, 98], [4500, 2]])  # tails vary by segment: p99 near parity
        h_b = ([[1000, 98], [1900, 2]], [[1000, 98], [4600, 2]])
        for b in range(1, 5):
            for k in range(2):
                rows.append(seg("a", b, b * 10 + 2 * k, {"p50_ms": 1.0 + 0.001 * k}, hist=h_a[k]))
                rows.append(seg("b", b, b * 10 + 2 * k + 1, {"p50_ms": 2.0 + 0.001 * k}, hist=h_b[k]))
            rows.append({"row": "block", "block": b, "attempt": 1, "ok": True})
        two = [r for r in rows if r.get("block") in (1, 2)]
        self.assertFalse(mx.cell_decided(c, two, "98.33", None, 2))  # p99 at parity still open at 2 blocks
        self.assertTrue(mx.cell_decided(c, rows, "98.33", None, 4))  # p99 never holds a cell past 4

    def test_screen_noise_pools_the_class(self):
        cells = [cell("single-amqp-1p1c-1k"), cell("single-amqp-1p2c-1k")]
        by = {cells[0].name: block_rows(1, [100, 120], [100, 100]),
              cells[1].name: block_rows(1, [100, 100], [100, 100])}
        cn = mx.screen_class_noise(cells, by, {})
        import math
        expect = (math.log(100 / 120) ** 2 + 0) / 4
        self.assertAlmostEqual(cn[cells[0].name]["e2e_rate"]["sq"], max(expect, 0.0025))
        v = mx.cell_verdicts(cells[0], by[cells[0].name], "98.33", None, True, "screen",
                             class_noise=cn[cells[0].name])
        self.assertIn(v["e2e_rate"]["verdict"], ("WIN", "UNCLEAR"))

    def test_estimate_noise(self):
        c = cell("single-amqp-1p1c-1k")
        est = mx.estimate_noise([c], {c.name: block_rows(1, [100, 110], [100, 100])})
        import math
        m = (math.log(100) + math.log(110)) / 2
        self.assertAlmostEqual(est[mx.noise_class(c, "e2e_rate")]["sq"],
                               (math.log(100) - m) ** 2 + (math.log(110) - m) ** 2)
        self.assertEqual(est[mx.noise_class(c, "e2e_rate")]["rmq"], 0)

    def test_summarize_smoke(self):
        with tempfile.TemporaryDirectory() as d:
            rows = block_rows(1, [200, 205], [100, 101]) + block_rows(2, [198, 202], [100, 99], seq0=10)
            for r in rows:
                r["cell"], r["tier"] = "single-amqp-1p1c-1k", "confirm"
                r.setdefault("flags", {})
                r.setdefault("wall_s", 6)
            (Path(d) / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
            (Path(d) / "meta.json").write_text(json.dumps({"settings": "MQTT window: StrangeQ min(mqtt.prefetch 7, ...)"}))
            text, tally = mx.summarize(d, "98.33", 1.10)
            self.assertIn("- MQTT window: StrangeQ min(mqtt.prefetch 7, ...)", text)  # the run's own tree, from meta
            self.assertIn("| single-amqp-1p1c-1k | e2e_rate |", text)
            self.assertEqual(tally["confirm"]["rows"], {"WIN": 1})


class WatchdogTest(unittest.TestCase):
    def test_kills_a_silent_client(self):
        # a client that keeps printing zero-rate lines is stalled, not alive
        prog = "import time\nwhile True:\n    print('[1s]  sent: 0/s  recv: 0/s', flush=True)\n    time.sleep(0.2)\n"
        t0 = time.monotonic()
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", prog]], None, 5, stall_s=1)
        self.assertEqual(killed, "no progress for 1s")
        self.assertLess(time.monotonic() - t0, 10)

    def test_progress_keeps_it_alive_and_hard_timeout(self):
        prog = ("import time\nfor i in range(1, 4):\n    print(f'[{i}s]  sent: 5/s  recv: 5/s', flush=True)\n"
                "    time.sleep(0.5)\nprint('BENCH_JSON {}', flush=True)\n")
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", prog]], None, 60, stall_s=1)
        self.assertIsNone(killed)
        self.assertEqual(code, 0)
        self.assertEqual(mx.parse_bench_json(out[0]), {})
        prog = "import time\nwhile True:\n    print('[1s]  sent: 5/s  recv: 5/s', flush=True)\n    time.sleep(0.2)\n"
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", prog]], None, 1, stall_s=5)
        self.assertEqual(killed, "outlived 1s")

    def test_one_silent_process_kills_all(self):
        alive = "import time\nwhile True:\n    print('[1s]  sent: 5/s  recv: 5/s', flush=True)\n    time.sleep(0.2)\n"
        silent = "import time\ntime.sleep(60)\n"
        t0 = time.monotonic()
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", alive], [sys.executable, "-c", silent]],
                                                      None, 30, stall_s=1)
        self.assertEqual(killed, "no progress for 1s")
        self.assertLess(time.monotonic() - t0, 10)
        self.assertEqual(len(out), 2)
        self.assertIn("sent: 5/s", out[0])
        self.assertNotEqual(code, 0)

    def test_a_finished_process_is_not_stalled(self):
        quick = "print('BENCH_JSON {\"a\": 1}', flush=True)\n"
        slow = ("import time\nfor i in range(1, 8):\n    print(f'[{i}s]  sent: 5/s  recv: 5/s', flush=True)\n"
                "    time.sleep(0.25)\nprint('BENCH_JSON {\"b\": 2}', flush=True)\n")
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", quick], [sys.executable, "-c", slow]],
                                                      None, 30, stall_s=1)
        self.assertIsNone(killed)
        self.assertEqual(code, 0)
        self.assertEqual([mx.parse_bench_json(o) for o in out], [{"a": 1}, {"b": 2}])
        code, out, err, killed, wall = mx.run_clients([[sys.executable, "-c", quick],
                                                       [sys.executable, "-c", "import sys; sys.exit(3)"]], None, 30)
        self.assertEqual(code, 3)  # the first non-zero exit


class MultiProcessTest(unittest.TestCase):
    def test_cells(self):
        for t in ("1k", "64k"):
            c = cell(f"single-amqp-4x1p1c-{t}")
            self.assertEqual((c.procs, c.producers, c.clients, c.kind, c.group), (4, 1, 1, "sustained", "amqp"))
            a = mx.perftest_args(c, "amqp://x", "q")
            self.assertEqual((a[a.index("-producers") + 1], a[a.index("-consumers") + 1]), ("1", "1"))
            self.assertEqual(a[a.index("-max-lag") + 1], str(c.lag_bound))  # per process
        self.assertEqual(cell("single-amqp-1p1c-1k").procs, 1)  # 1p1c stays as is
        self.assertFalse([c.name for c in mx.build_cells() if c.procs > 1 and c.topology != "single"])

    def test_one_queue_per_process(self):
        self.assertEqual(mx.client_queues(cell("single-amqp-4x1p1c-1k"), "q"), ["q-1", "q-2", "q-3", "q-4"])
        self.assertEqual(mx.client_queues(cell("single-amqp-1p1c-1k"), "q"), ["q"])

    def test_merge(self):
        a = js(consumed=40000, confirmed=41000, measured_ns=4_000_000_000, warmup_ns=1, window_ns=4,
               total={"published": 50000, "lost": 0}, client_cpu_s=3.0, drained=True, drain_ns=5,
               lag={"bound": 20000, "max": 900, "at_window_start": 100, "at_window_end": 200},
               series={"recv": [1, 2, 3], "sent": [4]})
        b = js(consumed=30000, confirmed=31000, measured_ns=3_900_000_000, warmup_ns=1, window_ns=4,
               total={"published": 40000, "lost": 2}, client_cpu_s=2.5, drained=False, drain_ns=9,
               lag={"bound": 20000, "max": 1500, "at_window_start": 50, "at_window_end": 70},
               series={"recv": [10, 20], "sent": [1, 1]}, fail=["lag bound exceeded"],
               lat_sched_us=[[1000, 2], [9000, 1]])
        m = mx.merge_bench_json([a, b])
        self.assertEqual(m["window"], {"published": 72000, "confirmed": 72000, "consumed": 70000})
        self.assertEqual(m["total"], {"published": 90000, "lost": 2})
        self.assertEqual(m["measured_ns"], 3_900_000_000)
        self.assertEqual(m["series"], {"recv": [11, 22, 3], "sent": [5, 1]})
        self.assertEqual(m["lat_sched_us"], [[1000, 100], [5000, 2], [9000, 1]])
        self.assertEqual(m["lat_actual_us"], [[800, 198], [4000, 2]])
        self.assertEqual(m["lag"], {"bound": 20000, "max": 1500, "at_window_start": 150, "at_window_end": 270})
        self.assertEqual((m["client_cpu_s"], m["drained"], m["drain_ns"], m["stalled"]), (5.5, False, 9, False))
        self.assertEqual(m["fail"], ["proc 2: lag bound exceeded"])
        self.assertTrue(mx.merge_bench_json([a, dict(b, stalled=True)])["stalled"])
        self.assertIsNone(mx.merge_bench_json([a, None]))
        self.assertIs(mx.merge_bench_json([a]), a)
        met = mx.segment_metrics(cell("single-amqp-4x1p1c-1k"), m)
        self.assertAlmostEqual(met["e2e_rate"], 70000 / 3.9)
        self.assertEqual(mx.gate(cell("single-amqp-4x1p1c-1k"), 0, m), (["proc 2: lag bound exceeded"], []))

    def test_bound_rule_per_process(self):
        rows = []
        for side, broker, client in (("a", 8.0, 12.0), ("b", 15.0, 6.0)):
            r = seg(side, 1, len(rows) + 1, {"e2e_rate": 1})
            r.update(wall_s=5.0, broker_cpu_s=broker, client_json={"client_cpu_s": client})
            rows.append(r)
        note = mx.cell_notes(cell("single-amqp-4x1p1c-1k"), rows)["cell"]
        # a: 1.6 broker cores, 2.4 client cores over 4 processes = 0.6 each: not client-bound
        self.assertIn("a: broker 1.6/4 cores, client 2.4 (0.6 per process), neither (latency/window-bound).", note)
        self.assertIn("b: broker 3.0/4 cores, client 1.2 (0.3 per process), neither", note)
        note = mx.cell_notes(cell("single-amqp-1p1c-1k"), rows)["cell"]
        self.assertIn("a: broker 1.6/4 cores, client 2.4, client-bound?.", note)


if __name__ == "__main__":
    unittest.main()


def dseg(side, seq, disk, rate, valid=True):
    r = seg(side, 1, seq, {"e2e_rate": rate}, valid=valid)
    r["disk_mbps"] = disk
    return r


def fseg(side, seq, flush, rate):
    r = seg(side, 1, seq, {"e2e_rate": rate})
    r["vm"] = {"secs": 5, "disks": {"vdb": {"w_mbps": 600.0, "flush_await_ms": flush}}}
    return r


IOSTAT = """              disk0 
    KB/t  tps  MB/s 
   15.99 1516 23.68 
  175.58 7327 1256.34 
  173.18 2900 490.52 
"""


class DiskTest(unittest.TestCase):
    def test_parse_iostat_drops_the_since_boot_line(self):
        self.assertEqual(mx.parse_iostat(IOSTAT), [1256.34, 490.52])
        self.assertEqual(mx.parse_iostat("garbage"), [])

    def test_segment_bytes(self):
        c64, c1k = cell("single-amqp-1p1c-64k"), cell("single-amqp-1p1c-1k")
        self.assertEqual(mx.segment_bytes(c64, js(confirmed=100)), 100 * 65536)
        self.assertEqual(mx.segment_bytes(c64, {"total": {"confirmed": 7}, "window": {"confirmed": 1}}), 7 * 65536)
        self.assertEqual(mx.segment_bytes(c1k, None), 0)
        bl = next(c for c in mx.build_cells() if c.kind == "backlog")
        self.assertEqual(mx.segment_bytes(bl, {"backlog": {"n": 10}}), 10 * bl.size)

    def test_cooldown_scales_with_bytes(self):
        gib = 2 ** 30
        self.assertAlmostEqual(mx.cooldown_s(4 * gib), 6.0)  # the evidenced safe gap for ~4 GB
        self.assertAlmostEqual(mx.cooldown_s(8 * gib), 12.0)
        self.assertEqual(mx.cooldown_s(gib // 4), 0.0)  # small segments need none
        self.assertEqual(mx.cooldown_s(4 * gib, 0), 0.0)  # override: 0 disables
        self.assertAlmostEqual(mx.cooldown_s(4 * gib, 3.0), 12.0)
        self.assertEqual(mx.cooldown_s(1000 * gib), mx.COOL_CAP_S)

    def test_cooldown_flag(self):
        p = mx.argparse.ArgumentParser()
        with self.assertRaises(SystemExit):
            mx.main(["screen"])  # --out is required: parser built
        src = Path(mx.__file__).read_text()
        self.assertIn('"--cooldown-s-per-gib", type=float, default=COOL_S_PER_GIB', src)

    def test_sync_latency_flag_needs_latency_up_and_rate_down(self):
        rows = [fseg("a", 1, 1.2, 4000), fseg("a", 2, 1.3, 3900), fseg("a", 3, 2.1, 3000), fseg("a", 4, 1.2, 3000),
                fseg("a", 5, 2.0, 4100), fseg("b", 6, 1.2, 5000), fseg("b", 7, 3.0, 2000)]
        self.assertEqual(list(mx.sync_slow(rows)), [3])  # 4: rate only; 5: latency only; b: under 3 segments
        self.assertEqual(mx.sync_slow([dseg("a", i, 900, 4000 - 900 * i) for i in range(4)]), {})  # no probe rows

    def test_host_noise_names_foreign_processes(self):
        r = fseg("a", 1, 1.2, 4000)
        r["host_cpu"] = {"top": {"OrbStack Helper": 2.0, "kernel_task": 0.6, "mds_stores": 0.68, "mdworker_shared": 0.9}}
        q = fseg("a", 2, 1.2, 4000)
        q["host_cpu"] = {"top": {"OrbStack Helper": 2.0, "WindowServer": 0.2}}
        self.assertEqual(mx.host_noise([r, q]), {1: {"mds_stores": 0.68, "mdworker_shared": 0.9}})
        self.assertIn("host-noise at segments 1 (mdworker_shared=0.9 mds_stores=0.68)", mx.cell_notes(cell("single-amqp-1p1c-64k"), [r, q])["cell"])

    def test_cooldown_uses_the_bytes_on_the_vm_disk(self):
        r = fseg("a", 1, 1.2, 4000)
        r["vm"] = {"secs": 5.0, "disks": {"vdb": {"w_mbps": 1024.0, "flush_await_ms": 1.2}, "vda": {"w_mbps": 0.0, "flush_await_ms": None}}}
        self.assertEqual(mx.device_bytes(r), 5 * 2 ** 30)
        self.assertIsNone(mx.device_bytes(dseg("a", 1, 900, 4000)))

    def blocks(self, a, b, disks):
        rows = []
        for blk in range(1, 5):
            for side, v, d, i in (("a", a, disks[0], 0), ("b", b, disks[1], 1)):
                r = seg(side, blk, blk * 2 + i, {"e2e_rate": v + blk})
                r["disk_mbps"] = d
                rows.append(r)
            rows.append({"row": "block", "cell": "c", "block": blk, "attempt": 1, "ok": True})
        return rows

    def test_a_flagged_segment_is_a_note_not_a_verdict(self):
        c = cell("single-amqp-1p1c-64k")
        rows = self.blocks(10000, 20000, (1100, 1100))
        for r in rows:
            if r.get("row") == "segment":
                r["vm"] = {"secs": 5, "disks": {"vdb": {"w_mbps": 600, "flush_await_ms": 1.2}}}
        rows[0]["vm"]["disks"]["vdb"]["flush_await_ms"], rows[0]["metrics"]["e2e_rate"] = 2.4, 5000
        self.assertIn("sync-latency?", mx.cell_notes(c, rows)["cell"])
        bare = [{k: v for k, v in r.items() if k != "vm"} for r in rows]
        self.assertEqual(mx.cell_verdicts(c, rows, "98.33", None, True, "paired"),
                         mx.cell_verdicts(c, bare, "98.33", None, True, "paired"))

    def test_summary_has_disk_column(self):
        c = cell("single-amqp-1p1c-64k")
        with tempfile.TemporaryDirectory() as d:
            rows = self.blocks(10000, 20000, (1100, 900))
            for r in rows:
                r["tier"], r["cell"] = "screen", c.name
            Path(d, "results.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
            text = mx.summarize(d)[0]
        self.assertIn("| disk MB/s |", text)
        self.assertIn("| 1,100/900 |", text)


class DropRuleTest(unittest.TestCase):
    def test_notes_report_drop_rule_loss(self):
        c = cell("single-sse-16sub-1k")
        a = seg("a", 1, 1, {"e2e_rate": 500000})
        a["drop_rule_loss"] = {"lost": 30, "dropped": 30, "fraction": 0.003}
        b = seg("b", 1, 2, {"e2e_rate": 160000})
        b["drop_rule_loss"] = None
        note = mx.cell_notes(c, [a, b])["cell"]
        self.assertIn("loss reported, not forfeited", note)
        self.assertIn("a=0.30% in 1 segments", note)
        self.assertNotIn("b=", note.split("not forfeited")[1].split(".")[0])
        self.assertNotIn("not forfeited", mx.cell_notes(c, [b]).get("cell", ""))

    def test_drop_delta(self):
        self.assertEqual(mx.drop_delta(100.0, 4196.0), 4096)
        self.assertEqual(mx.drop_delta(0, 0), 0)
        self.assertIsNone(mx.drop_delta(None, 5))
        self.assertIsNone(mx.drop_delta(5, None))

    def test_sum_known(self):
        self.assertEqual(mx.sum_known([None, 3, 4]), 7)
        self.assertEqual(mx.sum_known([0]), 0)
        self.assertIsNone(mx.sum_known([None, None]))
