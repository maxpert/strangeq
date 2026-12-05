import json
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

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


PT_LINE = ("id: test-1, time {t} s, sent: {r} msg/s, confirmed: {r} msg/s, nacked: 0 msg/s, received: {rr} msg/s, "
           "min/median/75th/95th/99th/max consumer latency: 100/{p50}/300/400/{p99}/900 µs, "
           "confirm latency: 50/60/70/80/90/100 µs")


class StdTest(unittest.TestCase):
    def lines(self, n, rate=1000, p99=500, recv=None):
        return "\n".join(PT_LINE.format(t=f"{i}.001", r=rate, rr=recv or rate, p50=200, p99=p99) for i in range(1, n + 1))

    def test_perftest_line_is_parsed_with_its_own_percentile_names(self):
        row = nt.parse_perftest_seconds(self.lines(1))[0]
        self.assertEqual((row["t"], row["sent"], row["received"]), (1.001, 1000, 1000))
        self.assertEqual(row["consumer"]["median"], 0.2)
        self.assertEqual(row["consumer"]["99th"], 0.5)
        self.assertEqual(row["confirm"]["max"], 0.1)

    def test_window_excludes_warmup_and_counts_exactly_window_seconds(self):
        st = nt.window_stats(nt.parse_perftest_seconds(self.lines(80)), 15, 60)
        self.assertEqual(st["seconds"], 60)
        self.assertEqual((st["received"], st["p50_ms"], st["p99_ms"], st["backlog_growth"]), (1000, 0.2, 0.5, 0))

    def test_rung_holds_only_at_rate_without_backlog_or_p99_drift(self):
        ok = nt.window_stats(nt.parse_perftest_seconds(self.lines(75)), 15, 60)
        self.assertTrue(nt.sustained(ok, 1000))
        behind = nt.window_stats(nt.parse_perftest_seconds(self.lines(75, recv=950)), 15, 60)
        self.assertFalse(nt.sustained(behind, 1000))
        drift = lambda p99: self.lines(35) + "\n" + "\n".join(
            PT_LINE.format(t=f"{i}.001", r=1000, rr=1000, p50=200, p99=p99) for i in range(36, 76))
        self.assertFalse(nt.sustained(nt.window_stats(nt.parse_perftest_seconds(drift(20000)), 15, 60), 1000))
        self.assertTrue(nt.sustained(nt.window_stats(nt.parse_perftest_seconds(drift(1000)), 15, 60), 1000))

    def test_omq_window_rates_and_quantiles(self):
        text = "\n".join(f"2026/12/03 20:48:{i:02d} published={100 + i}/s consumed=100/s pub_min=1ms" for i in range(10))
        text += '\nomq_messages_published_total 999\nomq_end_to_end_latency_seconds{quantile="0.99"} 0.004\n'
        st = nt.parse_omq(text, 2, 5)
        self.assertEqual((st["seconds"], st["sent"], st["received"]), (5, 104, 100))
        self.assertEqual(st["omq_messages_published_total"], 999)
        self.assertAlmostEqual(st["p99_ms"], 4.0)

    def test_perftest_flags_mirror_the_matrix_cell(self):
        args = nt.java_perftest_args(cell("cluster-amqp-4p4c-64k"), "amqp://h", "q", 75, rate=4000)
        joined = " ".join(args)
        for flag in ("-x 4", "-y 4", "-s 65536", "-f persistent", "-c 1000", "-q 100", "-ad false", "-z 75",
                     "-qa x-queue-type=quorum", "-r 1000"):
            self.assertIn(flag, joined)
        self.assertNotIn("-qa", " ".join(nt.java_perftest_args(cell("single-amqp-1p1c-1k"), "amqp://h", "q", 75)))

    def test_std_configs_use_each_brokers_defaults(self):
        cfg = json.loads(nt.sq_native_config("single", 1, Path("/d"), Path("/w"), False, std=True))
        self.assertNotIn("resourcealarms", cfg)
        text = nt.rmq_native_config("cluster", 1, Path("/w"), True, std=True)
        for key in nt.STD_RMQ_DROP:
            self.assertNotIn(key, text)
        self.assertIn("mqtt.durable_queue_type = quorum", text)


class FakeShell:
    """mx.sh for the RAM-disk path, no hdiutil: attach hands out a device, erasevolume makes its mount under
    volumes, eject is recorded. --initialize-cluster records the node's storage path and fails on node fail."""

    def __init__(self, volumes, fail=None):
        self.volumes, self.fail = volumes, fail
        self.attached, self.names, self.ejected, self.storage = [], [], [], {}

    def __call__(self, *args, check=False, timeout=300, **kw):
        a, out = [str(x) for x in args], ""
        if a[:3] == ["hdiutil", "attach", "-nomount"]:
            out = f"/dev/disk{90 + len(self.attached)}\n"
            self.attached.append((out.strip(), a[3]))
        elif a[:2] == ["diskutil", "erasevolume"]:
            self.names.append(a[3])
            (self.volumes / a[3]).mkdir()
        elif a[:2] == ["diskutil", "eject"]:
            self.ejected.append(a[2])
        elif "--initialize-cluster" in a:
            conf = json.loads(Path(a[2]).read_text())
            self.storage[conf["cluster"]["node_id"]] = conf["storage"]["path"]
            if conf["cluster"]["node_id"] == self.fail:
                raise RuntimeError(f"node {self.fail} failed to start")
        return types.SimpleNamespace(returncode=0, stdout=out, stderr="")


class RamDiskLayoutTest(unittest.TestCase):
    def segment(self, name, layout, fail=None):
        """One std segment whose broker fails to start (cluster: at node fail's init; single: no amqp-server)."""
        with tempfile.TemporaryDirectory() as d:
            volumes = Path(d) / "Volumes"
            volumes.mkdir()
            runner = nt.Runner(Path(d) / "out")
            runner.raw.mkdir(parents=True)
            runner.std, runner.warmup_s, runner.min_free_gib, runner.max_dev_gib = True, 1, 0, None
            runner.ramdisk_gib, runner.ramdisk_layout, runner.stage_sample = 8, layout, None
            fake = FakeShell(volumes, fail)
            with mock.patch.object(nt.mx, "sh", fake), mock.patch.object(nt, "VOLUMES", volumes), \
                    mock.patch.object(nt, "STD_IDLE_S", 0):
                with self.assertRaises((RuntimeError, OSError)):
                    nt.std_segment(runner, cell(name), "sq", "perftest-java", 1)
            self.assertEqual((runner.ramdisks, runner.node_data), ([], {}))
            return fake, volumes

    def test_per_node_cluster_gets_three_disks_of_a_third_one_per_node(self):
        fake, volumes = self.segment("cluster-amqp-1p1c-64k", "per-node", fail=3)
        self.assertEqual([size for _, size in fake.attached], [f"ram://{int(8 / 3 * 2 ** 21)}"] * 3)
        mounts = {i: Path(p).relative_to(volumes).parts[0] for i, p in fake.storage.items()}
        self.assertEqual(sorted(mounts), [1, 2, 3])
        self.assertEqual(len(set(mounts.values())), 3)
        for i, m in mounts.items():
            self.assertTrue(m.endswith(f"-n{i}"), m)
            self.assertIn(m, fake.names)

    def test_every_disk_is_ejected_whichever_node_fails_to_start(self):
        for fail in (1, 2, 3):
            with self.subTest(fail=fail):
                fake, _ = self.segment("cluster-amqp-1p1c-64k", "per-node", fail=fail)
                self.assertEqual(len(fake.attached), 3)
                self.assertEqual(sorted(fake.ejected), sorted(dev for dev, _ in fake.attached))

    def test_shared_is_the_default_and_puts_every_node_on_one_disk_of_the_whole_size(self):
        with mock.patch.object(nt, "std_main", lambda args: args):
            self.assertEqual(nt.main(["std", "--out", "o", "--cell", "c"]).ramdisk_layout, "shared")
        fake, volumes = self.segment("cluster-amqp-1p1c-64k", "shared", fail=3)
        self.assertEqual([size for _, size in fake.attached], [f"ram://{8 * 2 ** 21}"])
        self.assertEqual({Path(p).relative_to(volumes).parts[0] for p in fake.storage.values()}, set(fake.names))
        self.assertEqual(fake.ejected, [fake.attached[0][0]])

    def test_single_node_keeps_one_disk_of_the_whole_size_in_either_layout(self):
        for layout in ("shared", "per-node"):
            with self.subTest(layout=layout):
                fake, _ = self.segment("single-amqp-1p1c-64k", layout)
                self.assertEqual([size for _, size in fake.attached], [f"ram://{8 * 2 ** 21}"])
                self.assertFalse(fake.names[0].endswith("-n1"))
                self.assertEqual(fake.ejected, [fake.attached[0][0]])


if __name__ == "__main__":
    unittest.main()
