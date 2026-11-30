"""In-memory stream bus (Redis Streams optional later)."""

from __future__ import annotations

from collections import defaultdict, deque
from threading import Lock
from typing import Deque

from stream_anomaly.core.models import Alert, Detection, StreamEvent


class InMemoryBus:
    def __init__(self, maxlen: int = 10_000) -> None:
        self._events: Deque[StreamEvent] = deque(maxlen=maxlen)
        self._detections: Deque[Detection] = deque(maxlen=maxlen)
        self._alerts: Deque[Alert] = deque(maxlen=maxlen)
        self._by_entity: dict[str, Deque[StreamEvent]] = defaultdict(lambda: deque(maxlen=1000))
        self._lock = Lock()

    def publish_event(self, event: StreamEvent) -> None:
        with self._lock:
            self._events.append(event)
            self._by_entity[event.entity_id].append(event)

    def publish_detection(self, detection: Detection) -> None:
        with self._lock:
            self._detections.append(detection)

    def publish_alert(self, alert: Alert) -> None:
        with self._lock:
            self._alerts.append(alert)

    def recent_events(self, limit: int = 100, entity_id: str | None = None) -> list[StreamEvent]:
        with self._lock:
            if entity_id:
                return list(self._by_entity.get(entity_id, []))[-limit:]
            return list(self._events)[-limit:]

    def recent_detections(self, limit: int = 100) -> list[Detection]:
        with self._lock:
            return list(self._detections)[-limit:]

    def recent_alerts(self, limit: int = 100) -> list[Alert]:
        with self._lock:
            return list(self._alerts)[-limit:]

    def entity_events(self, entity_id: str) -> list[StreamEvent]:
        with self._lock:
            return list(self._by_entity.get(entity_id, []))
