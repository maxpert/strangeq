import json
import unittest

import matrix

TIMED = """[1s]  sent: 30000/s  recv: 10/s  lat p50=1.00ms p95=2.00ms p99=3.00ms
[2s]  sent: 30000/s  recv: 20/s  lat p50=1.00ms p95=2.00ms p99=3.00ms
[6s]  sent: 30000/s  recv: 300/s  lat p50=1.00ms p95=2.00ms p99=3.00ms
[7s]  sent: 30000/s  recv: 100/s  lat p50=1.00ms p95=2.00ms p99=3.00ms
[8s]  sent: 30000/s  recv: 200/s  lat p50=1.00ms p95=2.00ms p99=3.00ms

=== SUMMARY (20s) ===
Published : 600000 total  |  30000 avg/s
Consumed  : 590000 in window  |  29500 avg/s
Delivered : 600000 total  (after drain)
Lost      : 0 (0.00%)
Confirmed : 600000 total  |  29990 avg/s  (unconfirmed: 0, nacked: 0)
Consumer latency  p50=177µs  p75=200µs  p95=300µs  p99=11.65ms  p99.9=20.00ms  max=1.20s
Confirm latency   p50=1.00ms  p75=1.00ms  p95=1.00ms  p99=1.00ms  p99.9=1.00ms  max=1.00ms
"""

PREFILL = """Prefilled : 1000 messages
[1s]  sent: 0/s  recv: 500/s
[2s]  sent: 0/s  recv: 500/s

Consume-only : 1000 in 2.00s | 500/s
Median recv  : 480/s (per-second, excluding first and last second)
"""

PUBLISH = """[1s]  sent: 900/s  recv: 0/s

=== SUMMARY (1s) ===
Published : 900 total  |  900 avg/s
Confirmed : 900 total  |  880 avg/s  (unconfirmed: 0, nacked: 0)
"""

MQTT = json.dumps({"confirmed_rate": 100.5, "delivered_rate": 99.0, "end_to_end_rate": 98.0, "p50_ms": 1.5,
                   "p99_ms": 6.25, "missing": 0, "duplicates": 0, "reordered": 0, "drained": True})


def stat(values):
    return matrix.describe(values)


class ParseTest(unittest.TestCase):
    def test_durations(self):
        self.assertAlmostEqual(matrix.parse_duration_ms("177µs"), 0.177)
        self.assertAlmostEqual(matrix.parse_duration_ms("11.65ms"), 11.65)
        self.assertAlmostEqual(matrix.parse_duration_ms("1.20s"), 1200.0)
        with self.assertRaises(ValueError):
            matrix.parse_duration_ms("12")

    def test_timed(self):
        p = matrix.parse_perftest(TIMED, skip_s=6)
        self.assertEqual(p["recv_series"], [10, 20, 300, 100, 200])
        self.assertEqual(p["consume_rate"], 200)  # median of [300, 100, 200], seconds 1-2 skipped
        self.assertEqual(p["publish_rate"], 29990)  # confirmed, not published
        self.assertEqual(p["e2e_rate"], 29500)
        self.assertEqual((p["published"], p["delivered"], p["lost"], p["confirmed"]), (600000, 600000, 0, 600000))
        self.assertEqual((p["unconfirmed"], p["nacked"], p["duplicates"]), (0, 0, None))
        self.assertAlmostEqual(p["p50_ms"], 0.177)  # consumer latency, not confirm latency
        self.assertAlmostEqual(p["p99_ms"], 11.65)
        self.assertEqual(p["fail_lines"], [])

    def test_prefill_uses_perftest_median(self):
        p = matrix.parse_perftest(PREFILL, skip_s=6)
        self.assertEqual(p["consume_rate"], 480)
        self.assertEqual(p["e2e_rate"], 500)
        self.assertIsNone(p["publish_rate"])

    def test_publish_only(self):
        p = matrix.parse_perftest(PUBLISH, skip_s=1)
        self.assertEqual(p["publish_rate"], 880)
        self.assertIsNone(p["lost"])
        self.assertIsNone(p["p50_ms"])

    def test_loss_and_failures(self):
        text = TIMED.replace("Lost      : 0 (0.00%)", "Lost      : 7 (0.01%)") + \
            "\nFAIL: 7 of 600000 accepted message(s) lost (not delivered by the drain deadline)\n"
        p = matrix.parse_perftest(text, skip_s=6)
        self.assertEqual(p["lost"], 7)
        self.assertEqual(len(p["fail_lines"]), 1)

    def test_reconcile_duplicates(self):
        text = "Reconcile : confirmed 10, reached DLQ 10, missing 0, duplicates 3, unconfirmed-but-delivered 0, foreign 0\n"
        self.assertEqual(matrix.parse_perftest(text, 6)["duplicates"], 3)

    def test_mqtt(self):
        p = matrix.parse_mqtt("noise\n" + MQTT + "\n")
        self.assertEqual((p["publish_rate"], p["consume_rate"], p["e2e_rate"]), (100.5, 99.0, 98.0))
        self.assertEqual((p["p50_ms"], p["p99_ms"]), (1.5, 6.25))

    def test_mem_block(self):
        b = matrix.parse_mem_block("VmRSS:\t  81920 kB\ncgroup 123456789\n")
        self.assertEqual(b, {"rss_kib": 81920, "cgroup_bytes": 123456789})
        self.assertEqual(matrix.parse_mem_block("cgroup 5\n")["rss_kib"], None)


class GateTest(unittest.TestCase):
    def test_amqp(self):
        ok = matrix.parse_perftest(TIMED, 6)
        self.assertEqual(matrix.gate("amqp", 0, ok), [])
        self.assertEqual(matrix.gate("amqp", 1, ok), ["exit 1"])
        for key in ("lost", "unconfirmed", "nacked", "duplicates"):
            self.assertIn(f"{key} 2", matrix.gate("amqp", 0, dict(ok, **{key: 2})))
        self.assertIn("FAIL: x", matrix.gate("amqp", 0, dict(ok, fail_lines=["FAIL: x"])))
        self.assertEqual(matrix.gate("amqp", 0, None), ["unparseable output"])

    def test_mqtt(self):
        ok = matrix.parse_mqtt(MQTT)
        self.assertEqual(matrix.gate("mqtt", 0, ok), [])
        for key in ("missing", "duplicates", "reordered"):
            self.assertEqual(matrix.gate("mqtt", 0, dict(ok, **{key: 1})), [f"{key} 1"])
        self.assertEqual(matrix.gate("mqtt", 0, dict(ok, drained=False)), ["not drained"])


class AggregateTest(unittest.TestCase):
    def test_describe(self):
        d = stat([3, 1, 2, None])
        self.assertEqual((d["n"], d["median"], d["min"], d["max"]), (3, 2, 1, 3))
        self.assertAlmostEqual(d["cv"], 0.5)
        self.assertIsNone(stat([None]))
        self.assertEqual(stat([5])["cv"], 0.0)

    def rows(self):
        mk = lambda broker, run, valid, rate, rss: {
            "cell": "c", "broker": broker, "run": run, "valid": valid, "reasons": [] if valid else ["lost 3"],
            "metrics": {"publish_rate": rate, "rss_peak_mib": rss}}
        return [mk("sq", 1, True, 200, 50), mk("sq", 2, True, 220, 60), mk("sq", 3, False, 999, 1),
                mk("rmq", 1, True, 100, 300), mk("rmq", 2, True, 110, 280)]

    def test_aggregate_excludes_failed_runs(self):
        agg = matrix.aggregate(self.rows())
        self.assertEqual(agg["c"]["sq"]["ok"], 2)
        self.assertEqual(agg["c"]["sq"]["failed"], ["run 3: lost 3"])
        self.assertEqual(agg["c"]["sq"]["publish_rate"]["max"], 220)
        self.assertIsNone(agg["c"]["sq"]["p50_ms"])

    def test_verdict_direction_and_thresholds(self):
        self.assertEqual(matrix.verdict("publish_rate", 106, 100, True)[1], "WIN")
        self.assertEqual(matrix.verdict("publish_rate", 104, 100, True)[1], "TIE")
        self.assertEqual(matrix.verdict("publish_rate", 94, 100, True)[1], "LOSS")
        self.assertEqual(matrix.verdict("p99_ms", 5, 10, True), (0.5, "WIN"))  # lower is better
        self.assertEqual(matrix.verdict("rss_peak_mib", 300, 100, True)[1], "LOSS")
        self.assertEqual(matrix.verdict("p50_ms", 5, 10, False)[1], "WIN (sat)")
        self.assertEqual(matrix.verdict("publish_rate", 5, 0, True), (None, "n/a"))

    def cells(self, rate=0):
        return [matrix.Cell("c", "single", "amqp", 1024, "timed", 1, rate)]

    def test_compare_marks_failures_and_tallies(self):
        agg = matrix.aggregate(self.rows())
        rows, tally = matrix.compare(self.cells(), agg)
        pub = next(r for r in rows if r["metric"] == "publish_rate")
        self.assertAlmostEqual(pub["ratio"], 210 / 105)
        self.assertEqual(pub["verdict"], "FAIL sq")  # a failed run fails the cell for that broker
        self.assertFalse(pub["overlap"])
        self.assertEqual(tally["FAIL"], len(rows))

    def test_compare_scores_latency_only_when_capped(self):
        rows = [r for r in self.rows() if r["valid"]]
        for r in rows:
            r["metrics"]["p99_ms"] = 1.0 if r["broker"] == "sq" else 10.0
        _, sat = matrix.compare(self.cells(), matrix.aggregate(rows))
        _, capped = matrix.compare(self.cells(rate=1000), matrix.aggregate(rows))
        self.assertEqual(sat["WIN"] + 1, capped["WIN"])  # p99 counts only when capped
        self.assertEqual(sat["LOSS"], 0)

    def test_overlap(self):
        rows = [r for r in self.rows() if r["valid"]]
        rows[-1]["metrics"]["publish_rate"] = 205
        out, _ = matrix.compare(self.cells(), matrix.aggregate(rows))
        self.assertTrue(next(r for r in out if r["metric"] == "publish_rate")["overlap"])
        for r in rows:  # StrangeQ entirely below RabbitMQ: disjoint
            r["metrics"]["publish_rate"] = {"sq": 10, "rmq": 500}[r["broker"]] + r["run"]
        out, _ = matrix.compare(self.cells(), matrix.aggregate(rows))
        self.assertFalse(next(r for r in out if r["metric"] == "publish_rate")["overlap"])

    def test_render(self):
        agg = matrix.aggregate(self.rows())
        rows, tally = matrix.compare(self.cells(), agg)
        md = matrix.render_markdown({"git_sha": "abc", "runs": 3}, rows, tally, agg)
        self.assertIn("| c | publish_rate | 210 [200-220] cv 7% n=2 | 105 [100-110] cv 7% n=2 | 2.00 | FAIL sq |", md)
        self.assertIn("- c sq: run 3: lost 3", md)
        self.assertIn("mqtt.prefetch 10", md)


class CellsTest(unittest.TestCase):
    def test_catalogue(self):
        cells = matrix.build_cells()
        names = [c.name for c in cells]
        self.assertEqual(len(names), len(set(names)))
        single_amqp = [c for c in cells if c.topology == "single" and c.proto == "amqp"]
        self.assertEqual(len(single_amqp), 13)  # 2 sizes x (3 shapes + prefill + publish) + 3 capped
        self.assertEqual(len([c for c in cells if c.proto == "mqtt"]), 8)
        cluster = [c for c in cells if c.topology == "cluster"]
        self.assertEqual({c.size for c in cluster}, {1024})
        self.assertEqual(len(cluster), 6)
        self.assertTrue(all(c.capped for c in cells if "-at" in c.name))

    def test_metrics_per_kind(self):
        cell = lambda kind: matrix.Cell("x", "single", "amqp", 1024, kind)
        self.assertEqual(cell("publish").metrics(), ["publish_rate", "rss_peak_mib"])
        self.assertNotIn("p99_ms", cell("prefill").metrics())
        self.assertIn("p99_ms", cell("timed").metrics())

    def test_perftest_args(self):
        url = "amqp://guest:guest@127.0.0.1:1/"
        by = {c.name: c for c in matrix.build_cells()}
        a = matrix.perftest_args(by["single-amqp-1p4c-64k"], url, 20)
        self.assertEqual(a[:2], ["-url", url])
        for flag, val in (("-size", "65536"), ("-consumers", "4"), ("-duration", "20s"), ("-prefetch", "100"),
                          ("-outstanding", "1000"), ("-body", "random"), ("-multiack", "1")):
            self.assertEqual(a[a.index(flag) + 1], val)
        self.assertIn("-confirm", a)
        self.assertNotIn("-queue-type", a)
        self.assertNotIn("-rate", a)
        capped = matrix.perftest_args(by["single-amqp-1p1c-1k-at20000"], url, 20)
        self.assertEqual(capped[capped.index("-rate") + 1], "20000")
        pub = matrix.perftest_args(by["single-amqp-publish-only-1k"], url, 20)
        self.assertEqual(pub[pub.index("-role") + 1], "producer")
        self.assertNotIn("-consumers", pub)
        pre = matrix.perftest_args(by["single-amqp-consume-only-1k"], url, 20, prefill_scale=0.01)
        self.assertEqual(pre[pre.index("-prefill") + 1], "10000")
        self.assertEqual(pre[pre.index("-duration") + 1], f"{matrix.PREFILL_CAP}s")
        qq = matrix.perftest_args(by["cluster-amqp-1p1c-1k"], url, 20)
        self.assertEqual(qq[qq.index("-queue-type") + 1], "quorum")

    def test_mqtt_args(self):
        cell = next(c for c in matrix.build_cells() if c.name == "single-mqtt-4pub-64k-at1000")
        a = matrix.mqtt_args(cell, "127.0.0.1:9", 12)
        for flag, val in (("-endpoint", "127.0.0.1:9"), ("-publishers", "4"), ("-rate", "1000"),
                          ("-size", "65536"), ("-window", "32"), ("-duration", "12s"), ("-warmup", "2s")):
            self.assertEqual(a[a.index(flag) + 1], val)
        self.assertIn("-random-body", a)

    def test_pass_order_alternates(self):
        self.assertEqual([matrix.pass_order(r) for r in (1, 2, 3)],
                         [("sq", "rmq"), ("rmq", "sq"), ("sq", "rmq")])


class ConfigTest(unittest.TestCase):
    def test_sq_single_is_default_process(self):
        cfg = json.loads(matrix.sq_config("process", 5672, 9419, {"local": True, "shards": 32}, mqtt=True))
        self.assertEqual(cfg["storage"]["durability"], "process")
        self.assertEqual(cfg["cluster"], {"local": True, "shards": 32})  # no experimental flags
        self.assertTrue(cfg["security"]["authenticationenabled"])
        self.assertTrue(cfg["mqtt"]["enabled"])

    def test_sq_cluster_section(self):
        c = matrix.sq_cluster_section(2)
        self.assertEqual(c["peer_address"], "127.0.0.1:7002")
        self.assertEqual(c["seeds"], ["1@127.0.0.1:7001", "2@127.0.0.1:7002", "3@127.0.0.1:7003"])
        self.assertTrue(c["allow_loopback_plaintext"])
        self.assertFalse(any(k.startswith("experimental") for k in c))

    def test_rmq_config(self):
        self.assertEqual(matrix.rmq_config(5672),
                         "listeners.tcp.default = 5672\nvm_memory_high_watermark.absolute = 1228MiB\n")
        mq = matrix.rmq_config(5672, mqtt=True)
        self.assertIn("mqtt.allow_anonymous = false", mq)
        self.assertNotIn("mqtt.prefetch", mq)  # default left untouched
        cl = matrix.rmq_config(5673, cluster_nodes=matrix.rmq_nodes())
        self.assertIn("cluster_formation.classic_config.nodes.3 = rabbit3@localhost", cl)

    def test_acl_script_needs_no_perl_modules(self):
        script = matrix.acl_script()
        self.assertNotIn("MIME::Base64", script)
        self.assertIn("my $a='YmVuY2g6YmVuY2hwdw==';", script)  # bench:benchpw
        self.assertIn('"topic":"strangeq-bench/#"', script)
        self.assertIn("PUT /api/strangeq/auth/users/bench ", script)

    def test_rabbitmqctl_runs_as_rabbitmq(self):
        self.assertEqual(matrix.rabbitmqctl("c", "await_startup")[:5], ["docker", "exec", "-u", "rabbitmq", "c"])

    def test_container_args(self):
        a = matrix.container_args("n", "0-3", "v", "/data", [(1, 2)], netns="owner")
        self.assertEqual(a[:8], ["--platform", "linux/arm64", "--cpuset-cpus", "0-3", "--memory", "2g",
                                 "--memory-swap", "2g"])
        self.assertIn("container:owner", a)
        self.assertIn("127.0.0.1:1:2", a)


if __name__ == "__main__":
    unittest.main()
