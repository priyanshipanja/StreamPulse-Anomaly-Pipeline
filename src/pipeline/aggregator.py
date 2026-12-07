"""Schema validation, deduplication, and sliding time-window aggregation."""

import threading
import time
from collections import OrderedDict, defaultdict, deque
from typing import Any, Deque, Dict, List, Optional, Tuple

import numpy as np

REQUIRED_FIELDS = (
    "event_id",
    "timestamp",
    "service",
    "region",
    "latency_ms",
    "amount_usd",
    "requests_per_sec",
    "error_rate",
    "cpu_pct",
)


class SlidingWindowAggregator:
    """Cleans incoming stream events and maintains sliding window statistics per service."""

    def __init__(self, window_seconds: int = 30, max_dedup_size: int = 5000) -> None:
        self.window_seconds = window_seconds
        self.max_dedup_size = max_dedup_size
        self._lock = threading.RLock()
        self._seen_ids: OrderedDict[str, float] = OrderedDict()
        self._windows: Dict[str, Deque[Dict[str, Any]]] = defaultdict(deque)
        self.total_ingested = 0
        self.total_cleaned = 0
        self.duplicates_dropped = 0
        self.dead_letter_count = 0

    def validate_and_clean(self, raw: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """Validate schema, clamp physical impossibilities, and drop duplicates."""
        with self._lock:
            self.total_ingested += 1
            if not isinstance(raw, dict):
                self.dead_letter_count += 1
                return None, "Payload is not a JSON object"

            for field in REQUIRED_FIELDS:
                if field not in raw or raw[field] is None:
                    self.dead_letter_count += 1
                    return None, f"Missing required field '{field}'"

            evt_id = str(raw["event_id"]).strip()
            if evt_id in self._seen_ids:
                self.duplicates_dropped += 1
                return None, f"Duplicate event_id '{evt_id}'"

            try:
                cleaned = {
                    "event_id": evt_id,
                    "timestamp": float(raw["timestamp"]),
                    "service": str(raw["service"]).strip(),
                    "region": str(raw["region"]).strip(),
                    "latency_ms": max(0.0, float(raw["latency_ms"])),
                    "amount_usd": max(0.0, float(raw["amount_usd"])),
                    "requests_per_sec": max(0.0, float(raw["requests_per_sec"])),
                    "error_rate": max(0.0, min(1.0, float(raw["error_rate"]))),
                    "cpu_pct": max(0.0, min(100.0, float(raw["cpu_pct"]))),
                    "injected_type": raw.get("injected_type"),
                }
            except (TypeError, ValueError) as exc:
                self.dead_letter_count += 1
                return None, f"Numeric parse failure: {exc}"

            self._seen_ids[evt_id] = cleaned["timestamp"]
            if len(self._seen_ids) > self.max_dedup_size:
                self._seen_ids.popitem(last=False)

            self.total_cleaned += 1
            return cleaned, None

    def add_event(self, cleaned: Dict[str, Any]) -> Dict[str, Any]:
        """Append cleaned event into its service sliding window and return updated rollup."""
        now = cleaned["timestamp"]
        cutoff = now - self.window_seconds
        service = cleaned["service"]

        with self._lock:
            buf = self._windows[service]
            buf.append(cleaned)
            while buf and buf[0]["timestamp"] < cutoff:
                buf.popleft()
            return self._compute_rollup(service, list(buf))

    def get_all_rollups(self, reference_time: Optional[float] = None) -> List[Dict[str, Any]]:
        now = reference_time or time.time()
        cutoff = now - self.window_seconds
        rollups: List[Dict[str, Any]] = []
        with self._lock:
            for service, buf in self._windows.items():
                while buf and buf[0]["timestamp"] < cutoff:
                    buf.popleft()
                if buf:
                    rollups.append(self._compute_rollup(service, list(buf)))
        return rollups

    def _compute_rollup(self, service: str, items: List[Dict[str, Any]]) -> Dict[str, Any]:
        latencies = np.array([e["latency_ms"] for e in items], dtype=float)
        amounts = np.array([e["amount_usd"] for e in items], dtype=float)
        rps = np.array([e["requests_per_sec"] for e in items], dtype=float)
        errors = np.array([e["error_rate"] for e in items], dtype=float)
        cpus = np.array([e["cpu_pct"] for e in items], dtype=float)

        return {
            "service": service,
            "window_seconds": self.window_seconds,
            "event_count": len(items),
            "avg_latency_ms": round(float(np.mean(latencies)), 2),
            "p95_latency_ms": round(float(np.percentile(latencies, 95)), 2),
            "avg_amount_usd": round(float(np.mean(amounts)), 2),
            "avg_rps": round(float(np.mean(rps)), 1),
            "avg_error_rate": round(float(np.mean(errors)), 4),
            "avg_cpu_pct": round(float(np.mean(cpus)), 1),
            "updated_at": items[-1]["timestamp"],
        }

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {
                "total_ingested": self.total_ingested,
                "total_cleaned": self.total_cleaned,
                "duplicates_dropped": self.duplicates_dropped,
                "dead_letter_count": self.dead_letter_count,
            }
