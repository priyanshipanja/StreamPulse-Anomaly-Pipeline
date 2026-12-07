"""Tests for partitioned StreamBroker and SlidingWindowAggregator."""

import time
import unittest

from src.broker.stream_bus import StreamBroker
from src.pipeline.aggregator import SlidingWindowAggregator


class TestBrokerAndAggregator(unittest.TestCase):
    def test_broker_partition_routing_is_deterministic(self) -> None:
        broker = StreamBroker(num_partitions=3)
        r1 = broker.publish("telemetry.raw", key="payments-gateway", value={"v": 1})
        r2 = broker.publish("telemetry.raw", key="payments-gateway", value={"v": 2})
        self.assertEqual(r1.partition, r2.partition)
        self.assertEqual(r1.offset, 0)
        self.assertEqual(r2.offset, 1)

    def test_aggregator_dedup_dead_letter_and_sliding_window(self) -> None:
        agg = SlidingWindowAggregator(window_seconds=10)
        now = time.time()

        # Missing required fields -> dead letter
        cleaned_bad, err_bad = agg.validate_and_clean({"event_id": "bad-1"})
        self.assertIsNone(cleaned_bad)
        self.assertIsNotNone(err_bad)
        self.assertEqual(agg.dead_letter_count, 1)

        base_evt = {
            "event_id": "evt-1",
            "timestamp": now,
            "service": "payments-gateway",
            "region": "us-east-1",
            "latency_ms": 50.0,
            "amount_usd": 100.0,
            "requests_per_sec": 400.0,
            "error_rate": 0.01,
            "cpu_pct": 40.0,
        }
        c1, err1 = agg.validate_and_clean(base_evt)
        self.assertIsNone(err1)
        agg.add_event(c1)

        # Duplicate event_id -> dropped
        c_dup, err_dup = agg.validate_and_clean(base_evt)
        self.assertIsNone(c_dup)
        self.assertIn("Duplicate", err_dup)
        self.assertEqual(agg.duplicates_dropped, 1)

        # Second distinct event
        evt2 = dict(base_evt, event_id="evt-2", timestamp=now + 1, latency_ms=150.0)
        c2, _ = agg.validate_and_clean(evt2)
        rollup = agg.add_event(c2)
        self.assertEqual(rollup["event_count"], 2)
        self.assertEqual(rollup["avg_latency_ms"], 100.0)
        self.assertGreaterEqual(rollup["p95_latency_ms"], 140.0)


if __name__ == "__main__":
    unittest.main()
