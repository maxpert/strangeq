import unittest

from mqtt_bench import delta, latency_bounds, parse_counters


class MetricsTest(unittest.TestCase):
    def test_exposition_and_interval_histogram(self):
        previous = parse_counters('''
# TYPE recv counter
recv 100
irrelevant{label="x"} 50
process_cpu_seconds_total 2.5
e2e_latency_bucket{le="1"} 90
e2e_latency_bucket{le="5"} 99
e2e_latency_bucket{le="+Inf"} 100
e2e_latency_count 100
''')
        current = parse_counters('''
recv 200
e2e_latency_bucket{le="1"} 165
e2e_latency_bucket{le="5"} 197
e2e_latency_bucket{le="+Inf"} 200
e2e_latency_count 200
''')
        self.assertEqual(delta(previous, current, "recv"), 100)
        self.assertNotIn('irrelevant{label="x"}', previous)
        self.assertNotIn("process_cpu_seconds_total", previous)
        self.assertEqual(latency_bounds(previous, current), {
            "p50_upper_ms": 1, "p95_upper_ms": 5, "p99_upper_ms": None,
        })
        self.assertEqual(latency_bounds(current, current), {
            "p50_upper_ms": None, "p95_upper_ms": None, "p99_upper_ms": None,
        })
        with self.assertRaisesRegex(RuntimeError, "counter reset"):
            delta(current, previous, "recv")


if __name__ == "__main__":
    unittest.main()
