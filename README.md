# Stream Anomaly Pipeline

**Local-first real-time anomaly detection** for event streams: sliding-window features → detectors → alerts → API.

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Built for portfolio demos of **streaming MLOps / security monitoring** without requiring Kafka or a cloud stack.

---

## What it does

```
StreamEvent  →  Sliding-window features  →  Detectors  →  Alerts
                      (count/mean/std/rate)   (z-score, rate spike)
```

| Component | Role |
|-----------|------|
| **InMemoryBus** | Event / detection / alert buffers (Redis-ready design) |
| **SlidingWindowAggregator** | Online features per entity |
| **ZScoreDetector** | Value deviation from running baseline |
| **RateSpikeDetector** | Event rate above threshold |
| **AlertManager** | Deduped alerts with cooldown |
| **FastAPI** | Ingest + inspect endpoints |
| **CLI** | Synthetic demo + server |

---

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# synthetic spike demo
sap demo

# API server
sap serve --port 8080
```

### API examples

```bash
curl localhost:8080/health

curl -X POST localhost:8080/events \
  -H 'Content-Type: application/json' \
  -d '{"entity_id":"user_1","event_type":"txn","value":42.5}'

curl localhost:8080/alerts
```

---

## Architecture

```
Client / Producer
       │
       ▼
  POST /events  ──► AnomalyPipeline.ingest()
                         │
                         ├─► publish event to bus
                         ├─► update sliding-window features
                         ├─► run detectors (z-score, rate)
                         └─► alert manager (cooldown / dedup)
       │
       ▼
  GET /alerts  /detections  /health
```

---

## Design notes

- **Local-first:** works fully in-process; no broker required for demos/tests
- **Entity-centric:** features and detections keyed by `entity_id`
- **Honest scope:** teaching/production-shaped skeleton, not a full Flink/Kafka replacement
- **Extensible:** add detectors by implementing `detect(FeatureVector) -> Detection`

---

## Tests

```bash
pytest
```

---

## License

MIT — Copyright (c) 2026 Alireza Hasheminasab
