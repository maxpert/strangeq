import json
import tempfile
import unittest
from pathlib import Path

import matrix as mx
import native as nt


def cell(name):
    return next(c for c in mx.build_cells() if c.name == name)


class ConfigTest(unittest.TestCase):
    def test_ports_are_distinct_across_brokers_and_nodes(self):
        seen = [nt.port(kind, what, node) for kind in nt.PORTS for what in nt.PORTS[kind] for node in (1, 2, 3)]
        self.assertEqual(len(seen), len(set(seen)))
        self.assertNotIn(nt.EPMD_PORT, seen)

    def test_sq_single_is_process_durability_with_the_absolute_watermark(self):
        cfg = json.loads(nt.sq_native_config("single", 1, Path("/d"), Path("/w"), False))
        self.assertEqual(cfg["storage"], {"path": "/d", "durability": "process"})
        self.assertEqual(cfg["cluster"], {"local": True, "shards": 32})
        self.assertEqual(cfg["resourcealarms"]["memoryhighwatermarkabsolute"], mx.RMQ_WATERMARK)
        self.assertNotIn("memoryhighwatermark", cfg["resourcealarms"])
        self.assertEqual(cfg["network"]["address"], f"127.0.0.1:{nt.port('sq', 'amqp')}")

    def test_sq_cluster_is_barrier_with_three_loopback_seeds(self):
        cfg = json.loads(nt.sq_native_config("cluster", 2, Path("/d"), Path("/w"), True))
        self.assertEqual(cfg["storage"]["durability"], "barrier")
        self.assertEqual(cfg["cluster"]["node_id"], 2)
        self.assertEqual(cfg["cluster"]["peer_address"], f"127.0.0.1:{nt.port('sq', 'peer', 2)}")
        self.assertEqual(len(cfg["cluster"]["seeds"]), 3)
        self.assertEqual(cfg["cluster"]["token_file"], "/w/token")
        self.assertEqual(cfg["mqtt"]["address"], f"127.0.0.1:{nt.port('sq', 'mqtt', 2)}")
        self.assertEqual(cfg["security"]["authenticationfilepath"], "/w/auth.json")

    def test_sq_stage_sample_is_set_only_when_asked(self):
        cfg = json.loads(nt.sq_native_config("single", 1, Path("/d"), Path("/w"), False))
        self.assertNotIn("stagesample", cfg["telemetry"])
        for n in (0, 64):
            cfg = json.loads(nt.sq_native_config("cluster", 1, Path("/d"), Path("/w"), False, n))
            self.assertEqual(cfg["telemetry"]["stagesample"], n)

    def test_stages_reads_every_node_in_order_and_resets_on_request(self):
        with tempfile.TemporaryDirectory() as d:
            inst = nt.Native(nt.Runner(d), "sq", "cluster", ())
        asked = []

        def get(port, path, timeout=2):
            asked.append((port, path))
            if port == nt.port("sq", "telemetry", 3):
                raise OSError("refused")
            return 200, json.dumps({"sample_every": port})
        real, mx.http_get = mx.http_get, get
        try:
            got = inst.stages(reset=True)
        finally:
            mx.http_get = real
        self.assertEqual(asked, [(nt.port("sq", "telemetry", i), "/debug/stages?reset=1") for i in (1, 2, 3)])
        self.assertEqual(got[:2], [{"sample_every": nt.port("sq", "telemetry", i)} for i in (1, 2)])
        self.assertEqual(got[2], {"error": "refused"})

    def test_rmq_config_keeps_matrix_settings_and_swaps_ports(self):
        text = nt.rmq_native_config("cluster", 3, Path("/w"), True)
        self.assertIn(f"listeners.tcp.default = {nt.port('rmq', 'amqp', 3)}", text)
        self.assertIn(f"prometheus.tcp.port = {nt.port('rmq', 'telemetry', 3)}", text)
        self.assertIn(f"mqtt.listeners.tcp.default = {nt.port('rmq', 'mqtt', 3)}", text)
        self.assertIn("load_definitions = /w/rmq-definitions.json", text)
        self.assertIn("mqtt.durable_queue_type = quorum", text)
        self.assertIn(f"vm_memory_high_watermark.absolute = {mx.RMQ_WATERMARK}", text)
        self.assertIn("cluster_formation.classic_config.nodes.3 = rabbit3@localhost", text)
        # every setting the VM matrix writes is still there, only values of the swapped keys differ
        keys = lambda t: [line.split(" = ")[0] for line in t.splitlines()]
        self.assertEqual(keys(text), keys(mx.rmq_config(5674, mqtt=True, cluster_nodes=mx.rmq_nodes(), node=3)))

    def test_rmq_env_keeps_data_and_logs_under_the_node_base(self):
        name, env = nt.rmq_env(2, Path("/b"), Path("/b/c.conf"), Path("/b/p"), "cluster")
        self.assertEqual(name, "rabbit2@localhost")
        self.assertEqual(env["RABBITMQ_MNESIA_BASE"], "/b/mnesia")
        self.assertEqual(env["RABBITMQ_LOG_BASE"], "/b/log")
        self.assertEqual(env["RABBITMQ_DIST_PORT"], str(nt.port("rmq", "dist", 2)))
        self.assertEqual(env["ERL_EPMD_PORT"], str(nt.EPMD_PORT))

    def test_client_flags_are_the_matrix_flags(self):
        c = cell("cluster-amqp-4p4c-64k")
        args = mx.perftest_args(c, "amqp://x/", mx.segment_queue(c, "1-1"))
        for flag in ("-confirm", "-prefetch", "-queue-type", "-max-lag"):
            self.assertIn(flag, args)
        self.assertEqual(args[args.index("-producers") + 1], "4")


class ObservationTest(unittest.TestCase):
    def test_parse_cpu_time(self):
        self.assertAlmostEqual(nt.parse_cpu_time("0:01.23"), 1.23)
        self.assertAlmostEqual(nt.parse_cpu_time("12:03.50"), 723.5)
        self.assertAlmostEqual(nt.parse_cpu_time("1:02:03.00"), 3723.0)
        self.assertAlmostEqual(nt.parse_cpu_time("2-00:00:01.00"), 172801.0)

    def test_cooldown_follows_the_disk_and_its_cap(self):
        self.assertEqual(nt.cooldown_s(0.2 * 2 ** 30), 0.0)
        self.assertAlmostEqual(nt.cooldown_s(5 * 2 ** 30), 8.0)
        self.assertEqual(nt.cooldown_s(40 * 2 ** 30), nt.COOL_CAP_S)
        self.assertAlmostEqual(nt.cooldown_s(16 * 2 ** 30, 3.2, 60), 51.2)

    def test_parse_ps(self):
        self.assertEqual(nt.parse_ps("  412   2048   0:01.50\n 9   1024 1:00.00\n"), {412: (2.0, 1.5), 9: (1.0, 60.0)})

    def test_parse_iostat_total_sums_every_disk(self):
        one = "              disk0 \n    KB/t xfrs   MB \n   16.69 2846207569 46383602.46 \n"
        two = ("              disk0               disk4 \n    KB/t xfrs   MB     KB/t xfrs   MB \n"
               "   16.69 100 1000.50    4.00 10 24.50 \n")
        self.assertAlmostEqual(nt.parse_iostat_total(one), 46383602.46)
        self.assertAlmostEqual(nt.parse_iostat_total(two), 1025.0)
        self.assertIsNone(nt.parse_iostat_total(""))

    TOP = ("Processes: 700 total\nCPU usage: 10.0% user, 5.0% sys, 85.0% idle \n\nPID    COMMAND          %CPU\n"
           "1      first            0.0\n"
           "Processes: 700 total\nCPU usage: 20.0% user, 5.0% sys, 75.0% idle \n\nPID    COMMAND          %CPU\n"
           "100    amqp-server      150.0\n200    perftest         80.0\n300    mds_stores       70.0\n"
           "0      kernel_task      40.0\n400    Google Chrome He 10.0\n")

    def test_host_summary_separates_foreign_processes(self):
        s = nt.host_summary(nt.parse_top(self.TOP), 12, {100})
        self.assertEqual(s["busy_cores"], 3.0)
        self.assertEqual(s["foreign"], {"mds_stores": 0.7, "Google Chrome He": 0.1})
        self.assertEqual(s["foreign_cores"], 0.8)

    def test_host_summary_needs_a_second_sample(self):
        self.assertIsNone(nt.host_summary(nt.parse_top(self.TOP)[:1], 12, set()))


class BlockTest(unittest.TestCase):
    def order(self, name, block, brokers):
        with tempfile.TemporaryDirectory() as d:
            runner = nt.Runner(d, brokers=brokers)
            ran, started = [], []
            runner.start = lambda kind, c: started.append(kind) or kind
            runner.stop = lambda inst: None
            runner.run_segment = lambda c, inst, side, block, pos, seq: ran.append(inst) or {"valid": True}
            self.assertTrue(runner.block(cell(name), block))
            return started, ran

    def test_brokers_keeps_the_block_order_of_the_chosen_brokers(self):
        self.assertEqual(self.order("single-amqp-1p1c-64k", 1, ("sq", "rmq")), (["sq", "rmq"], ["sq", "rmq", "rmq", "sq"]))
        self.assertEqual(self.order("single-amqp-1p1c-64k", 1, ("sq",)), (["sq"], ["sq", "sq"]))
        self.assertEqual(self.order("cluster-amqp-1p1c-64k", 2, ("sq",)), (["sq"], ["sq", "sq"]))
        self.assertEqual(self.order("cluster-amqp-1p1c-64k", 2, ("rmq",)), (["rmq"], ["rmq", "rmq"]))


class SummaryTest(unittest.TestCase):
    def seg(self, kind, rate, block=1, pos=1, noise=False):
        return {"row": "segment", "cell": "single-amqp-1p1c-1k", "broker": kind, "block": block, "pos": pos,
                "valid": True, "decisive": [], "metrics": {"e2e_rate": rate, "p50_ms": 1.0, "p99_ms": 9.0},
                "nodes": [{"cores": 1.5, "peak_rss_mib": 200.0}], "client_cores": 0.5, "dev_mib": 2048.0,
                "host_noise": noise, "host_cpu": {"foreign_cores": 0.9 if noise else 0.1, "foreign": {"x": 0.9}}}

    def test_moved_gib_sums_the_blocks(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(nt.moved_gib(d), 0)
            (Path(d) / "results.jsonl").write_text(json.dumps({"row": "block", "dev_mib": 1024.0}) + "\n" +
                                                   json.dumps({"row": "block", "dev_mib": 512.0}) + "\n")
            self.assertEqual(nt.moved_gib(d), 1.5)

    def test_mean_sd(self):
        self.assertEqual(nt.mean_sd([]), (None, None))
        self.assertEqual(nt.mean_sd([5.0]), (5.0, 0.0))
        m, sd = nt.mean_sd([90.0, 110.0])
        self.assertAlmostEqual(m, 100.0)
        self.assertAlmostEqual(sd, 14.1421356, places=5)

    def test_summarize_lists_every_segment_the_ratio_and_the_noise(self):
        rows = [self.seg("sq", 90000), self.seg("sq", 110000, pos=4, noise=True), self.seg("rmq", 50000, pos=2),
                self.seg("rmq", 50000, pos=3), {"row": "block", "cell": "single-amqp-1p1c-1k", "dev_mib": 5120.0}]
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "results.jsonl").write_text("\n".join(json.dumps(r) for r in rows) + "\n")
            text = nt.summarize(d)
        self.assertIn("90000 110000*", text)
        self.assertIn("| single-amqp-1p1c-1k | 100000 | 50000 | 2.00 |", text)
        self.assertIn("5.0 GiB", text)
        self.assertIn("b1 p4 sq: 0.9 cores", text)


if __name__ == "__main__":
    unittest.main()
