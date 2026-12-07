"""Application entrypoint launching the streaming pipeline, HTTP/SSE server, and WebSocket broadcaster."""

import os
import sys

from src.api.server import WebSocketBroadcaster, create_http_server
from src.pipeline.runner import StreamingPipelineRunner


def main() -> None:
    host = os.environ.get("STREAMPULSE_HOST", "127.0.0.1")
    http_port = int(os.environ.get("STREAMPULSE_HTTP_PORT", "8095"))
    ws_port = int(os.environ.get("STREAMPULSE_WS_PORT", "8096"))
    rate_hz = float(os.environ.get("STREAMPULSE_RATE_HZ", "3.0"))

    runner = StreamingPipelineRunner(rate_hz=rate_hz, window_seconds=30)
    runner.start(bootstrap=True)

    ws_server = WebSocketBroadcaster(runner, host=host, port=ws_port)
    ws_server.start()

    http_server = create_http_server(runner, host=host, port=http_port)
    print("=" * 68)
    print(f"StreamPulse Live Analytics Dashboard: http://{host}:{http_port}")
    print(f"SSE Stream: http://{host}:{http_port}/api/stream | WS: ws://{host}:{ws_port}")
    print("Press Ctrl+C to shut down.")
    print("=" * 68)
    try:
        http_server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down StreamPulse pipeline...")
        http_server.server_close()
        ws_server.stop()
        runner.stop()
        sys.exit(0)


if __name__ == "__main__":
    main()
