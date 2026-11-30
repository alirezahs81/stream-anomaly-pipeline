"""End-to-end pipeline: event → features → detectors → alerts."""

from __future__ import annotations

from stream_anomaly.alerts.manager import AlertManager
from stream_anomaly.core.bus import InMemoryBus
from stream_anomaly.core.models import Detection, StreamEvent
from stream_anomaly.detectors.rate import RateSpikeDetector
from stream_anomaly.detectors.zscore import ZScoreDetector
from stream_anomaly.features.windows import SlidingWindowAggregator


class AnomalyPipeline:
    def __init__(
        self,
        window_seconds: int = 60,
        z_threshold: float = 3.0,
        max_rate: float = 5.0,
        alert_cooldown: int = 30,
    ) -> None:
        self.bus = InMemoryBus()
        self.features = SlidingWindowAggregator(window_seconds=window_seconds)
        self.detectors = [
            ZScoreDetector(threshold=z_threshold),
            RateSpikeDetector(max_rate=max_rate),
        ]
        self.alerts = AlertManager(self.bus, cooldown_seconds=alert_cooldown)

    def ingest(self, event: StreamEvent) -> list[Detection]:
        self.bus.publish_event(event)
        fv = self.features.update(event)
        detections: list[Detection] = []
        for detector in self.detectors:
            det = detector.detect(fv)
            self.bus.publish_detection(det)
            self.alerts.handle(det)
            detections.append(det)
        return detections

    def ingest_many(self, events: list[StreamEvent]) -> list[Detection]:
        out: list[Detection] = []
        for event in events:
            out.extend(self.ingest(event))
        return out

    def snapshot(self) -> dict:
        return {
            "events": len(self.bus.recent_events(10_000)),
            "detections": len(self.bus.recent_detections(10_000)),
            "alerts": len(self.bus.recent_alerts(10_000)),
            "recent_alerts": [a.model_dump(mode="json") for a in self.bus.recent_alerts(10)],
        }
