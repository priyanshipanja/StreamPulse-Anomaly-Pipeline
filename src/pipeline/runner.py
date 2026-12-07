"""Orchestrates broker ingestion -> cleaning/windowing -> ML anomaly detection -> storage & broadcast."""

import queue
import threading
import time
from typing import Any, Dict, List, Optional

from src.broker.stream_bus import StreamBroker, StreamRecord
from src.ml.detector import HybridAnomalyDetector
from src.pipeline.aggregator import SlidingWindowAggregator
from src.producer.generator import SERVICES, TelemetryProducer
from src.storage.timeseries_db import TimeSeriesStore


class StreamingPipelineRunner:
    """Connects producer, partitioned broker, aggregator, ML detector, and live subscribers."""

    def __init__(
        self,
        db_path: Optional[str] = None,
        rate_hz: float = 3.0,
        window_seconds: int = 30,
    ) -> None:
        self.store = TimeSeriesStore(db_path=db_path) if db_path else TimeSeriesStore()
        self.broker = StreamBroker(num_partitions=3, max_retention=3000)
        self.producer = TelemetryProducer(self.broker, topic="telemetry.raw", rate_hz=rate_hz)
        self.aggregator = SlidingWindowAggregator(window_seconds=window_seconds)
        self.detector = HybridAnomalyDetector(
            z_threshold=4.0, contamination="auto", min_ml_samples=35
        )
        self._listeners_lock = threading.Lock()
        self._stream_listeners: List[queue.Queue] = []

        self.broker.subscribe("telemetry.raw", self._on_raw_record)

    def register_listener(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=200)
        with self._listeners_lock:
            self._stream_listeners.append(q)
        return q

    def unregister_listener(self, q: queue.Queue) -> None:
        with self._listeners_lock:
            if q in self._stream_listeners:
                self._stream_listeners.remove(q)

    def _broadcast(self, message: Dict[str, Any]) -> None:
        with self._listeners_lock:
            listeners = list(self._stream_listeners)
        for q in listeners:
            try:
                q.put_nowait(message)
            except queue.Full:
                try:
                    q.get_nowait()
                except queue.Empty:
                    pass
                try:
                    q.put_nowait(message)
                except queue.Full:
                    pass

    def _on_raw_record(self, rec: StreamRecord) -> None:
        cleaned, err = self.aggregator.validate_and_clean(rec.value)
        if err or not cleaned:
            self.store.insert_dead_letter(err or "Validation failed", rec.value, time.time())
            return

        rollup = self.aggregator.add_event(cleaned)
        scoring = self.detector.evaluate(cleaned)
        self.store.insert_event(cleaned, is_anomaly=scoring["is_anomaly"])

        alert_id = None
        if scoring["is_anomaly"]:
            alert_id = self.store.insert_anomaly(scoring)
            scoring["alert_id"] = alert_id
            self.broker.publish("anomalies.alerts", key=cleaned["service"], value=scoring)

        self.broker.publish("telemetry.rollups", key=cleaned["service"], value=rollup)

        self._broadcast(
            {
                "type": "telemetry_tick",
                "event": cleaned,
                "scoring": scoring,
                "rollup": rollup,
            }
        )

    def ingest_custom_event(self, payload: Dict[str, Any]) -> StreamRecord:
        """Push an external REST event directly into the broker ingestion topic."""
        key = str(payload.get("service", "external"))
        return self.broker.publish("telemetry.raw", key=key, value=payload)

    def bootstrap_baseline(self, events_per_service: int = 40) -> None:
        """Warm up clean baseline statistics and fit initial IsolationForest models."""
        for svc in SERVICES:
            for _ in range(events_per_service):
                evt = self.producer.generate_event(force_service=svc["name"])
                self.broker.publish("telemetry.raw", key=evt["service"], value=evt)
        self.detector.retrain_all()

    def start(self, bootstrap: bool = True) -> None:
        if bootstrap:
            self.bootstrap_baseline(events_per_service=40)
        self.broker.start()
        self.producer.start()

    def stop(self) -> None:
        self.producer.stop()
        self.broker.stop()

    def overview_snapshot(self) -> Dict[str, Any]:
        return {
            "broker": self.broker.stats(),
            "pipeline": self.aggregator.stats(),
            "detector": self.detector.model_status(),
            "storage": self.store.summary_counts(),
            "rollups": self.aggregator.get_all_rollups(),
        }
