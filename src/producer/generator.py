"""Synthetic real-time payment & API telemetry producer with fault/attack injection."""

import random
import threading
import time
import uuid
from typing import Any, Dict, Optional

from src.broker.stream_bus import StreamBroker

SERVICES = [
    {"name": "payments-gateway", "base_latency": 48.0, "base_amt": 85.0, "base_rps": 420.0},
    {"name": "checkout-engine", "base_latency": 65.0, "base_amt": 120.0, "base_rps": 310.0},
    {"name": "auth-edge", "base_latency": 22.0, "base_amt": 15.0, "base_rps": 880.0},
]
REGIONS = ["us-east-1", "eu-west-1", "ap-south-1"]


class TelemetryProducer:
    """Generates streaming multivariate events and supports on-demand anomaly bursts."""

    def __init__(self, broker: StreamBroker, topic: str = "telemetry.raw", rate_hz: float = 4.0) -> None:
        self.broker = broker
        self.topic = topic
        self.rate_hz = max(0.5, rate_hz)
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._active_anomaly: Optional[Dict[str, Any]] = None

    def inject_anomaly(
        self,
        anomaly_type: str = "latency_spike",
        service: str = "payments-gateway",
        duration_events: int = 8,
    ) -> Dict[str, Any]:
        """Schedule an anomaly burst across the next N generated events."""
        valid = {"latency_spike", "fraud_burst", "error_storm", "ddos_surge"}
        if anomaly_type not in valid:
            raise ValueError(f"Unsupported anomaly_type '{anomaly_type}'. Choose from {sorted(valid)}.")
        with self._lock:
            self._active_anomaly = {
                "type": anomaly_type,
                "service": service,
                "remaining": max(1, duration_events),
            }
            return dict(self._active_anomaly)

    def generate_event(self, force_service: Optional[str] = None) -> Dict[str, Any]:
        """Generate one realistic telemetry + transaction event."""
        svc = next((s for s in SERVICES if s["name"] == force_service), random.choice(SERVICES))
        region = random.choice(REGIONS)

        latency_ms = max(8.0, random.gauss(svc["base_latency"], svc["base_latency"] * 0.14))
        amount_usd = max(5.0, random.gauss(svc["base_amt"], svc["base_amt"] * 0.18))
        rps = max(50.0, random.gauss(svc["base_rps"], svc["base_rps"] * 0.1))
        error_rate = max(0.0, min(1.0, random.gauss(0.008, 0.003)))
        cpu_pct = max(5.0, min(99.0, random.gauss(38.0, 6.5)))

        injected_label = None
        with self._lock:
            if self._active_anomaly and self._active_anomaly["remaining"] > 0:
                if self._active_anomaly["service"] in (svc["name"], "*"):
                    atype = self._active_anomaly["type"]
                    injected_label = atype
                    self._active_anomaly["remaining"] -= 1
                    if atype == "latency_spike":
                        latency_ms = random.uniform(850.0, 2400.0)
                        cpu_pct = random.uniform(82.0, 96.0)
                    elif atype == "fraud_burst":
                        amount_usd = random.uniform(4500.0, 14500.0)
                        error_rate = random.uniform(0.08, 0.18)
                    elif atype == "error_storm":
                        error_rate = random.uniform(0.32, 0.78)
                        latency_ms = random.uniform(350.0, 900.0)
                    elif atype == "ddos_surge":
                        rps = random.uniform(2800.0, 6500.0)
                        cpu_pct = random.uniform(91.0, 99.5)
                        latency_ms = random.uniform(420.0, 1100.0)
                if self._active_anomaly["remaining"] <= 0:
                    self._active_anomaly = None

        return {
            "event_id": f"evt-{uuid.uuid4().hex[:12]}",
            "timestamp": time.time(),
            "service": svc["name"],
            "region": region,
            "latency_ms": round(latency_ms, 2),
            "amount_usd": round(amount_usd, 2),
            "requests_per_sec": round(rps, 1),
            "error_rate": round(error_rate, 4),
            "cpu_pct": round(cpu_pct, 1),
            "injected_type": injected_label,
        }

    def emit_once(self, force_service: Optional[str] = None) -> Dict[str, Any]:
        evt = self.generate_event(force_service=force_service)
        self.broker.publish(self.topic, key=evt["service"], value=evt)
        return evt

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread:
            self._thread.join(timeout=3)
            self._thread = None

    def _loop(self) -> None:
        interval = 1.0 / self.rate_hz
        while self._running:
            self.emit_once()
            time.sleep(interval)
