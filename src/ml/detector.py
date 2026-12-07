"""Hybrid real-time anomaly detection: Welford online Z-score + scikit-learn IsolationForest."""

import threading
from collections import defaultdict, deque
from typing import Any, Deque, Dict, List, Optional, Tuple

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

FEATURE_KEYS = (
    "latency_ms",
    "amount_usd",
    "requests_per_sec",
    "error_rate",
    "cpu_pct",
)


class WelfordTracker:
    """Numerically stable single-pass streaming mean and variance per feature."""

    def __init__(self, feature_names: Tuple[str, ...] = FEATURE_KEYS) -> None:
        self.feature_names = feature_names
        self.n = 0
        self.mean = np.zeros(len(feature_names), dtype=float)
        self.m2 = np.zeros(len(feature_names), dtype=float)

    def update(self, vec: np.ndarray) -> None:
        self.n += 1
        delta = vec - self.mean
        self.mean += delta / self.n
        delta2 = vec - self.mean
        self.m2 += delta * delta2

    def z_scores(self, vec: np.ndarray) -> np.ndarray:
        if self.n < 10:
            return np.zeros(len(self.feature_names), dtype=float)
        variance = self.m2 / max(1, self.n - 1)
        std = np.sqrt(np.maximum(variance, 1e-6))
        # Enforce sensible minimum floor std so ultra-stable metrics don't false-positive on tiny noise
        floors = np.array([5.0, 10.0, 20.0, 0.004, 3.0], dtype=float)
        std = np.maximum(std, floors)
        return (vec - self.mean) / std


class HybridAnomalyDetector:
    """Combines streaming Welford Z-scores with multivariate scikit-learn IsolationForest."""

    def __init__(
        self,
        z_threshold: float = 4.0,
        contamination: Any = "auto",
        min_ml_samples: int = 40,
        max_training_buffer: int = 2000,
    ) -> None:
        self.z_threshold = z_threshold
        self.contamination = contamination
        self.min_ml_samples = min_ml_samples
        self._lock = threading.RLock()
        self._trackers: Dict[str, WelfordTracker] = defaultdict(WelfordTracker)
        self._training_buffers: Dict[str, Deque[np.ndarray]] = defaultdict(
            lambda: deque(maxlen=max_training_buffer)
        )
        self._models: Dict[str, Tuple[StandardScaler, IsolationForest]] = {}
        self._last_fit_counts: Dict[str, int] = defaultdict(int)
        self.total_evaluated = 0
        self.total_anomalies = 0

    @staticmethod
    def _extract_vector(evt: Dict[str, Any]) -> np.ndarray:
        return np.array([float(evt[k]) for k in FEATURE_KEYS], dtype=float)

    def evaluate(self, evt: Dict[str, Any]) -> Dict[str, Any]:
        """Score a cleaned telemetry event and update clean baseline statistics."""
        vec = self._extract_vector(evt)
        service = evt["service"]

        with self._lock:
            self.total_evaluated += 1
            tracker = self._trackers[service]
            z_vec = tracker.z_scores(vec)
            abs_z = np.abs(z_vec)
            max_z = float(np.max(abs_z))
            top_idx = int(np.argmax(abs_z))
            top_feature = FEATURE_KEYS[top_idx]

            detectors_triggered: List[str] = []
            if tracker.n >= 15 and max_z >= self.z_threshold:
                detectors_triggered.append("welford_z_score")

            # Multivariate IsolationForest scoring (if trained for this service)
            iso_score = 0.0
            if service in self._models:
                scaler, iso = self._models[service]
                scaled = scaler.transform(vec.reshape(1, -1))
                pred = int(iso.predict(scaled)[0])  # -1 = anomaly, 1 = normal
                # decision_function: negative values indicate anomalies
                raw_df = float(iso.decision_function(scaled)[0])
                iso_score = round(max(0.0, min(1.0, 0.5 - raw_df)), 3)
                if pred == -1 and max_z >= 3.2:
                    detectors_triggered.append("isolation_forest")

            is_anomaly = len(detectors_triggered) > 0

            if is_anomaly:
                self.total_anomalies += 1
            else:
                # Only update baseline stats & training buffer with normal traffic (anti-poisoning)
                tracker.update(vec)
                buf = self._training_buffers[service]
                buf.append(vec)
                if len(buf) >= self.min_ml_samples and (
                    service not in self._models
                    or (len(buf) - self._last_fit_counts[service]) >= 100
                ):
                    self._fit_service_model(service)

            severity = "NORMAL"
            if is_anomaly:
                if max_z >= 8.0 or len(detectors_triggered) == 2:
                    severity = "CRITICAL"
                elif max_z >= 5.0:
                    severity = "HIGH"
                else:
                    severity = "WARNING"

            z_map = {k: round(float(z_vec[i]), 2) for i, k in enumerate(FEATURE_KEYS)}

            return {
                "event_id": evt["event_id"],
                "timestamp": evt["timestamp"],
                "service": service,
                "region": evt["region"],
                "is_anomaly": is_anomaly,
                "severity": severity,
                "max_z_score": round(max_z, 2),
                "isolation_score": iso_score,
                "top_feature": top_feature,
                "z_scores": z_map,
                "detectors": detectors_triggered,
                "metrics": {k: evt[k] for k in FEATURE_KEYS},
                "injected_type": evt.get("injected_type"),
            }

    def _fit_service_model(self, service: str) -> None:
        buf = self._training_buffers[service]
        if len(buf) < self.min_ml_samples:
            return
        X = np.vstack(list(buf))
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)
        iso = IsolationForest(
            n_estimators=100,
            contamination=self.contamination,
            random_state=42,
        )
        iso.fit(X_scaled)
        self._models[service] = (scaler, iso)
        self._last_fit_counts[service] = len(buf)

    def retrain_all(self) -> Dict[str, int]:
        """Force re-fit of all IsolationForest models on buffered clean data."""
        with self._lock:
            trained = {}
            for service, buf in self._training_buffers.items():
                if len(buf) >= self.min_ml_samples:
                    self._fit_service_model(service)
                    trained[service] = len(buf)
            return trained

    def model_status(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "total_evaluated": self.total_evaluated,
                "total_anomalies": self.total_anomalies,
                "z_threshold": self.z_threshold,
                "services": {
                    svc: {
                        "baseline_samples": self._trackers[svc].n,
                        "ml_model_ready": svc in self._models,
                        "last_fit_samples": self._last_fit_counts.get(svc, 0),
                    }
                    for svc in set(list(self._trackers.keys()) + list(self._models.keys()))
                },
            }
