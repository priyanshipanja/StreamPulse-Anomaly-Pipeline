# StreamPulse – Real-Time Streaming Analytics & Anomaly Detection Pipeline

![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.13-3776AB?style=flat-square&logo=python&logoColor=white)
![Scikit-Learn](https://img.shields.io/badge/ML-IsolationForest%20%2B%20Welford%20Z--Score-F7931E?style=flat-square&logo=scikit-learn&logoColor=white)
![Pandas](https://img.shields.io/badge/Analytics-Pandas%20%2B%20NumPy-150458?style=flat-square&logo=pandas&logoColor=white)
![Streaming](https://img.shields.io/badge/Streaming-Partitioned%20Bus%20%2B%20WebSockets%20%2B%20SSE-22d3ee?style=flat-square)
![Docker](https://img.shields.io/badge/Docker-Ready-2496ED?style=flat-square&logo=docker&logoColor=white)

**StreamPulse** is an end-to-end, event-driven **Real-Time Streaming Analytics & Anomaly Detection Pipeline**. It ingests high-velocity payment and API telemetry events through a partitioned pub/sub broker, cleans and deduplicates records, computes 30-second sliding-window aggregations (mean, p95 latency, TPS, error rate), detects multivariate outliers using a hybrid **Welford Online Z-Score + `scikit-learn` IsolationForest** engine, and streams live alerts and time-series metrics over **Server-Sent Events (SSE)** and **WebSockets**.

---

## Architecture

```mermaid
flowchart LR
    P[TelemetryProducer / REST Ingest] -->|Hash Partition by service| B[(Partitioned StreamBroker)]
    B -->|telemetry.raw| AGG[Schema Cleaner, Dedup & 30s Sliding Window]
    AGG -->|Invalid / Duplicate| DLQ[(Dead-Letter Store)]
    AGG -->|Cleaned Vector| ML[Hybrid Detector: Welford Z-Score + IsolationForest]
    ML -->|Persist Events & Alerts| DB[(SQLite WAL TimeSeriesStore + Pandas)]
    ML -->|anomalies.alerts & rollups| STREAM[SSE /api/stream & WebSocket :8096]
    STREAM --> UI[Live HTML5 Canvas Dashboard]
```

---

## Key Features

- **Partitioned Pub/Sub Stream Broker (`src/broker/stream_bus.py`):**
  - MD5-hashed deterministic partitioning by service key, bounded partition retention buffers, consumer dispatch queue, and isolated subscriber error handling.
- **Schema Validation, Deduplication & Sliding Windows (`src/pipeline/aggregator.py`):**
  - Rejects malformed payloads to a SQLite `dead_letters` table, drops duplicate `event_id`s via bounded `OrderedDict` LRU, and computes real-time per-service rollups (`avg_latency_ms`, `p95_latency_ms`, `avg_rps`, `avg_error_rate`, `avg_cpu_pct`).
- **Hybrid Statistical + ML Anomaly Detection (`src/ml/detector.py`):**
  - **Layer 1 (Online Statistical):** Numerically stable Welford single-pass mean/variance Z-scores across 5 features (`latency_ms`, `amount_usd`, `requests_per_sec`, `error_rate`, `cpu_pct`).
  - **Layer 2 (Unsupervised ML):** `StandardScaler` + `IsolationForest` fitted on clean baseline vectors with **anti-poisoning protection** (anomalous points are never folded into baseline training buffers).
  - Emits severity classification (`WARNING`, `HIGH`, `CRITICAL`) and exact root-cause feature attribution (`top_feature`).
- **Dual Real-Time Transports (`src/api/server.py`):**
  - Streams live telemetry ticks and alerts via both **HTTP Server-Sent Events (`GET /api/stream`)** and **async WebSockets (`ws://127.0.0.1:8096`)**.
- **Interactive Live Dashboard & Fault Injector (`web/`):**
  - Real-time scrolling HTML5 Canvas line charts with anomaly markers, 30s window rollup table, alert acknowledgement workflow, and one-click fault injection (*Latency Spike*, *Fraud Burst*, *Error Storm*, *DDoS RPS Surge*).

---

## Project Structure

```
StreamPulse-Anomaly-Pipeline/
├── src/
│   ├── api/
│   │   └── server.py                # HTTP REST API, SSE stream & async WebSocket broadcaster
│   ├── broker/
│   │   └── stream_bus.py            # Partitioned pub/sub broker with offset tracking
│   ├── ml/
│   │   └── detector.py              # Welford online Z-score + IsolationForest detector
│   ├── pipeline/
│   │   ├── aggregator.py            # Validation, deduplication & 30s sliding windows
│   │   └── runner.py                # End-to-end pipeline coordinator & baseline bootstrap
│   ├── producer/
│   │   └── generator.py             # Telemetry generator with fault/attack injection
│   ├── storage/
│   │   └── timeseries_db.py         # SQLite WAL store + Pandas DataFrame query interface
│   └── app.py                       # Application entrypoint
├── web/
│   ├── css/style.css                # Dark-mode streaming observability styles
│   ├── js/app.js                    # SSE client, Canvas charts & fault injector UI
│   └── index.html                   # Live streaming dashboard
├── tests/
│   ├── test_broker_and_aggregator.py
│   ├── test_detector.py
│   └── test_pipeline_e2e.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .github/workflows/ci.yml
```

---

## Getting Started

### 1. Run Locally
```bash
git clone https://github.com/priyanshipanja/StreamPulse-Anomaly-Pipeline.git
cd StreamPulse-Anomaly-Pipeline
pip install -r requirements.txt
python -m src.app
```
Open `http://127.0.0.1:8095` in your browser (WebSocket stream runs on `ws://127.0.0.1:8096`).

### 2. Run via Docker
```bash
docker compose up --build
```

### 3. Run Automated Tests
```bash
python -m unittest discover -s tests -v
```

---

## REST & Streaming API

| Protocol / Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/overview` | Broker, cleaning/DLQ, ML baseline, storage & rollup snapshot |
| `GET` | `/api/windows` | Current 30s sliding-window metrics per service |
| `GET` | `/api/anomalies` | Recent detected anomalies with Z-scores & IsolationForest scores |
| `POST` | `/api/anomalies/<id>/ack` | Acknowledge a triggered anomaly alert |
| `POST` | `/api/ingest` | Push a custom JSON telemetry event into the broker |
| `POST` | `/api/inject` | Inject synthetic anomalies (`latency_spike`, `fraud_burst`, `error_storm`, `ddos_surge`) |
| `POST` | `/api/pipeline/retrain` | Refit IsolationForest models on clean buffered samples |
| `GET` (SSE) | `/api/stream` | Live Server-Sent Events stream of cleaned ticks & alerts |
| `WS` | `ws://127.0.0.1:8096` | Async WebSocket broadcast feed |

---

## License

MIT © [Priyanshi Panja](https://github.com/priyanshipanja)
