"""Online feature computation over sliding windows."""

from __future__ import annotations

import math
from collections import deque
from datetime import datetime, timezone
from typing import Deque

from stream_anomaly.core.models import FeatureVector, StreamEvent


class SlidingWindowAggregator:
    def __init__(self, window_seconds: int = 60) -> None:
        self.window_seconds = window_seconds
        self._buffers: dict[str, Deque[tuple[datetime, float]]] = {}

    def _now(self) -> datetime:
        return datetime.now(timezone.utc)

    def _prune(self, entity_id: str, now: datetime) -> None:
        buf = self._buffers.setdefault(entity_id, deque())
        cutoff = now.timestamp() - self.window_seconds
        while buf and buf[0][0].timestamp() < cutoff:
            buf.popleft()

    def update(self, event: StreamEvent) -> FeatureVector:
        now = event.timestamp if event.timestamp.tzinfo else event.timestamp.replace(tzinfo=timezone.utc)
        value = float(event.value) if event.value is not None else 0.0
        self._prune(event.entity_id, now)
        self._buffers[event.entity_id].append((now, value))
        return self.features(event.entity_id, now)

    def features(self, entity_id: str, now: datetime | None = None) -> FeatureVector:
        now = now or self._now()
        self._prune(entity_id, now)
        values = [v for _, v in self._buffers.get(entity_id, [])]
        n = len(values)
        if n == 0:
            feats = {"count": 0.0, "sum": 0.0, "mean": 0.0, "std": 0.0, "min": 0.0, "max": 0.0, "rate_per_sec": 0.0}
        else:
            mean = sum(values) / n
            var = sum((x - mean) ** 2 for x in values) / n
            feats = {
                "count": float(n),
                "sum": float(sum(values)),
                "mean": float(mean),
                "std": float(math.sqrt(var)),
                "min": float(min(values)),
                "max": float(max(values)),
                "rate_per_sec": float(n) / max(self.window_seconds, 1),
            }
        return FeatureVector(entity_id=entity_id, timestamp=now, features=feats, window_seconds=self.window_seconds)
