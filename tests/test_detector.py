"""Tests for Welford online Z-score and IsolationForest anomaly detector."""

import random
import time
import unittest

from src.ml.detector import HybridAnomalyDetector


class TestHybridDetector(unittest.TestCase):
    def test_trains_ml_baseline_and_catches_outliers(self) -> None:
        random.seed(7)
        detector = HybridAnomalyDetector(z_threshold=4.0, min_ml_samples=35)
        now = time.time()

        # Feed 45 clean baseline samples
        for i in range(45):
            evt = {
                "event_id": f"clean-{i}",
                "timestamp": now + i,
                "service": "payments-gateway",
                "region": "us-east-1",
                "latency_ms": random.gauss(50.0, 5.0),
                "amount_usd": random.gauss(80.0, 12.0),
                "requests_per_sec": random.gauss(400.0, 20.0),
                "error_rate": 0.008,
                "cpu_pct": random.gauss(38.0, 3.0),
            }
            res = detector.evaluate(evt)
            self.assertFalse(res["is_anomaly"])

        status = detector.model_status()
        self.assertTrue(status["services"]["payments-gateway"]["ml_model_ready"])

        # Severe latency + CPU anomaly should trigger both detectors and CRITICAL severity
        spike_evt = {
            "event_id": "spike-1",
            "timestamp": now + 50,
            "service": "payments-gateway",
            "region": "us-east-1",
            "latency_ms": 1850.0,
            "amount_usd": 82.0,
            "requests_per_sec": 410.0,
            "error_rate": 0.01,
            "cpu_pct": 95.0,
        }
        spike_res = detector.evaluate(spike_evt)
        self.assertTrue(spike_res["is_anomaly"])
        self.assertEqual(spike_res["severity"], "CRITICAL")
        self.assertEqual(spike_res["top_feature"], "latency_ms")
        self.assertIn("welford_z_score", spike_res["detectors"])
        self.assertIn("isolation_forest", spike_res["detectors"])

        # Anti-poisoning check: baseline sample count must remain 45 after anomaly
        self.assertEqual(
            detector.model_status()["services"]["payments-gateway"]["baseline_samples"], 45
        )


if __name__ == "__main__":
    unittest.main()
