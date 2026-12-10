"""HTTP REST, Server-Sent Events (SSE), and WebSocket server for StreamPulse."""

import asyncio
import json
import os
import queue
import re
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Set

import websockets

from src.pipeline.runner import StreamingPipelineRunner

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
WEB_DIR = os.path.join(ROOT_DIR, "web")


def make_http_handler(runner: StreamingPipelineRunner, web_dir: str = WEB_DIR):
    """Build an HTTP handler serving dashboard assets, REST API, and SSE stream."""

    class StreamPulseHTTPHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _cors_headers(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")

        def do_OPTIONS(self) -> None:
            self.send_response(204)
            self._cors_headers()
            self.send_header("Content-Length", "0")
            self.end_headers()

        def _read_json(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                return {}

        def _send_json(self, data: Any, status: int = 200) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self._cors_headers()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _serve_static(self, rel_path: str) -> None:
            safe_rel = os.path.normpath(rel_path.lstrip("/"))
            if safe_rel.startswith(".."):
                self.send_error(403, "Forbidden")
                return
            file_path = os.path.join(web_dir, safe_rel)
            if not os.path.isfile(file_path):
                self.send_error(404, "Not Found")
                return

            ctype = "text/plain; charset=utf-8"
            if file_path.endswith(".html"):
                ctype = "text/html; charset=utf-8"
            elif file_path.endswith(".css"):
                ctype = "text/css; charset=utf-8"
            elif file_path.endswith(".js"):
                ctype = "application/javascript; charset=utf-8"
            elif file_path.endswith(".svg"):
                ctype = "image/svg+xml"

            with open(file_path, "rb") as fh:
                content = fh.read()
            self.send_response(200)
            self._cors_headers()
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            self.wfile.write(content)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            query = urllib.parse.parse_qs(parsed.query)

            if path == "/api/overview":
                self._send_json(runner.overview_snapshot())
                return

            if path == "/api/events":
                limit = int(query.get("limit", ["80"])[0])
                svc = query.get("service", [None])[0]
                self._send_json({"events": runner.store.list_recent_events(limit=limit, service=svc)})
                return

            if path == "/api/anomalies":
                limit = int(query.get("limit", ["40"])[0])
                self._send_json({"anomalies": runner.store.list_anomalies(limit=limit)})
                return

            if path == "/api/windows":
                self._send_json({"windows": runner.aggregator.get_all_rollups()})
                return

            if path == "/api/stream":
                self.send_response(200)
                self._cors_headers()
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                listener_q = runner.register_listener()
                try:
                    while True:
                        try:
                            msg = listener_q.get(timeout=5.0)
                            payload = f"data: {json.dumps(msg)}\n\n".encode("utf-8")
                        except queue.Empty:
                            payload = b": keepalive\n\n"
                        self.wfile.write(payload)
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass
                finally:
                    runner.unregister_listener(listener_q)
                return

            if path == "/" or path == "":
                self._serve_static("index.html")
                return

            self._serve_static(path)

        def do_POST(self) -> None:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            body = self._read_json()

            if path == "/api/ingest":
                rec = runner.ingest_custom_event(body)
                self._send_json(
                    {"accepted": True, "partition": rec.partition, "offset": rec.offset},
                    status=202,
                )
                return

            if path == "/api/inject":
                atype = str(body.get("anomaly_type", "latency_spike"))
                service = str(body.get("service", "payments-gateway"))
                count = int(body.get("duration_events", 6))
                try:
                    scheduled = runner.producer.inject_anomaly(
                        anomaly_type=atype, service=service, duration_events=count
                    )
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=400)
                    return
                self._send_json({"scheduled": scheduled}, status=202)
                return

            if path == "/api/pipeline/retrain":
                counts = runner.detector.retrain_all()
                self._send_json({"retrained_services": counts})
                return

            m_ack = re.fullmatch(r"/api/anomalies/(\d+)/ack", path)
            if m_ack:
                ok = runner.store.acknowledge_anomaly(int(m_ack.group(1)))
                self._send_json({"acknowledged": ok}, status=200 if ok else 404)
                return

            self._send_json({"error": "Endpoint not found"}, status=404)

    return StreamPulseHTTPHandler


class WebSocketBroadcaster:
    """Runs an async WebSocket server broadcasting real-time telemetry ticks."""

    def __init__(self, runner: StreamingPipelineRunner, host: str = "127.0.0.1", port: int = 8096) -> None:
        self.runner = runner
        self.host = host
        self.port = port
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._clients: Set[Any] = set()
        self._stop_event: Optional[asyncio.Event] = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._loop and self._stop_event:
            self._loop.call_soon_threadsafe(self._stop_event.set)
        if self._thread:
            self._thread.join(timeout=3)

    def _run(self) -> None:
        asyncio.run(self._serve())

    async def _serve(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        listener_q = self.runner.register_listener()

        async def handler(ws):
            self._clients.add(ws)
            try:
                await ws.wait_closed()
            finally:
                self._clients.discard(ws)

        async def pump():
            while not self._stop_event.is_set():
                try:
                    msg = listener_q.get_nowait()
                    if self._clients:
                        raw = json.dumps(msg)
                        await asyncio.gather(
                            *(c.send(raw) for c in list(self._clients)),
                            return_exceptions=True,
                        )
                except queue.Empty:
                    await asyncio.sleep(0.1)

        try:
            async with websockets.serve(handler, self.host, self.port):
                pump_task = asyncio.create_task(pump())
                await self._stop_event.wait()
                pump_task.cancel()
        finally:
            self.runner.unregister_listener(listener_q)


def create_http_server(
    runner: StreamingPipelineRunner, host: str = "127.0.0.1", port: int = 8095
) -> ThreadingHTTPServer:
    handler = make_http_handler(runner)
    return ThreadingHTTPServer((host, port), handler)
