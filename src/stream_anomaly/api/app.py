"""FastAPI surface for ingest and inspection."""

from __future__ import annotations

from fastapi import FastAPI

from stream_anomaly.core.models import StreamEvent
from stream_anomaly.core.pipeline import AnomalyPipeline

pipeline = AnomalyPipeline()
app = FastAPI(title="Stream Anomaly Pipeline", version="0.1.0")


@app.get("/health")
def health() -> dict:
    return {"status": "ok", **pipeline.snapshot()}


@app.post("/events")
def post_event(event: StreamEvent) -> dict:
    detections = pipeline.ingest(event)
    return {
        "event_id": event.id,
        "detections": [d.model_dump(mode="json") for d in detections],
        "alerts": [a.model_dump(mode="json") for a in pipeline.bus.recent_alerts(5)],
    }


@app.get("/alerts")
def list_alerts(limit: int = 50) -> dict:
    return {"alerts": [a.model_dump(mode="json") for a in pipeline.bus.recent_alerts(limit)]}


@app.get("/detections")
def list_detections(limit: int = 50) -> dict:
    return {
        "detections": [d.model_dump(mode="json") for d in pipeline.bus.recent_detections(limit)]
    }
