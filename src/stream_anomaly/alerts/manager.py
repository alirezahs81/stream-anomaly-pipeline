"""Alert manager: turn detections into alerts with simple dedup."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from stream_anomaly.core.bus import InMemoryBus
from stream_anomaly.core.models import Alert, Detection, Severity


class AlertManager:
    def __init__(self, bus: InMemoryBus, cooldown_seconds: int = 30) -> None:
        self.bus = bus
        self.cooldown = timedelta(seconds=cooldown_seconds)
        self._last_alert: dict[tuple[str, str], datetime] = {}

    def handle(self, detection: Detection) -> Alert | None:
        if not detection.is_anomaly:
            return None
        key = (detection.entity_id, detection.detector)
        now = detection.timestamp if detection.timestamp.tzinfo else detection.timestamp.replace(
            tzinfo=timezone.utc
        )
        last = self._last_alert.get(key)
        if last and now - last < self.cooldown:
            return None
        self._last_alert[key] = now
        alert = Alert(
            detection_id=detection.id,
            entity_id=detection.entity_id,
            severity=detection.severity if detection.is_anomaly else Severity.LOW,
            message=(
                f"[{detection.detector}] anomaly on {detection.entity_id}: "
                f"{detection.reason} (score={detection.score})"
            ),
        )
        self.bus.publish_alert(alert)
        return alert
