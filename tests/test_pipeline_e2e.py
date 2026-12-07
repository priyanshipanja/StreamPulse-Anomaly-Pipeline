"""End-to-end integration tests for StreamingPipelineRunner, REST API, SQLite, and WebSockets."""

import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
import urllib.request

import websockets

from src.api.server import WebSocketBroadcaster, create_http_server
from src.pipeline.runner import StreamingPipelineRunner


class TestPipelineEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test_stream.db")
        self.runner = StreamingPipelineRunner(db_path=self.db_path, rate_hz=5.0)
        self.runner.bootstrap_baseline(events_per_service=40)
        self.runner.broker.start()

        self.http_server = create_http_server(self.runner, host="127.0.0.1", port=0)
        self.http_port = self.http_server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.http_port}"
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, daemon=True)
        self.http_thread.start()

    def tearDown(self) -> None:
        self.http_server.shutdown()
        self.http_server.server_close()
        self.runner.stop()
        self.tmp.cleanup()

    def _req(self, path: str, method: str = "GET", payload=None):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_http_ingest_anomaly_detection_and_ack(self) -> None:
        # 1. Ingest custom severe fraud + latency anomaly via HTTP
        status, res = self._req(
            "/api/ingest",
            method="POST",
            payload={
                "event_id": "custom-anom-1",
                "timestamp": time.time(),
                "service": "payments-gateway",
                "region": "us-east-1",
                "latency_ms": 1950.0,
                "amount_usd": 12500.0,
                "requests_per_sec": 430.0,
                "error_rate": 0.45,
                "cpu_pct": 92.0,
            },
        )
        self.assertEqual(status, 202)
        self.assertTrue(res["accepted"])

        # Wait briefly for async broker dispatch
        deadline = time.time() + 3.0
        target_alerts = []
        while time.time() < deadline:
            _, a_res = self._req("/api/anomalies")
            target_alerts = [a for a in a_res["anomalies"] if a["event_id"] == "custom-anom-1"]
            if target_alerts:
                break
            time.sleep(0.05)

        self.assertGreaterEqual(len(target_alerts), 1)
        alert = target_alerts[0]
        self.assertEqual(alert["service"], "payments-gateway")
        self.assertEqual(alert["acknowledged"], 0)

        # 2. Acknowledge alert via API
        ack_status, ack_res = self._req(f"/api/anomalies/{alert['id']}/ack", method="POST", payload={})
        self.assertEqual(ack_status, 200)
        self.assertTrue(ack_res["acknowledged"])

        # 3. Verify Pandas analytical DataFrame query works
        df = self.runner.store.query_service_dataframe(limit=200)
        self.assertGreaterEqual(len(df), 121)

    def test_websocket_live_broadcast(self) -> None:
        ws_port = self.http_port + 100
        ws_server = WebSocketBroadcaster(self.runner, host="127.0.0.1", port=ws_port)
        ws_server.start()
        time.sleep(0.2)

        async def consume_one():
            async with websockets.connect(f"ws://127.0.0.1:{ws_port}") as ws:
                self.runner.producer.emit_once(force_service="auth-edge")
                msg = await asyncio.wait_for(ws.recv(), timeout=3.0)
                return json.loads(msg)

        try:
            frame = asyncio.run(consume_one())
            self.assertEqual(frame["type"], "telemetry_tick")
            self.assertEqual(frame["event"]["service"], "auth-edge")
        finally:
            ws_server.stop()


if __name__ == "__main__":
    unittest.main()
