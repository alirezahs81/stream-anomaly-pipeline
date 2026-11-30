"""Spike detector on event rate per second."""

from __future__ import annotations

from stream_anomaly.core.models import Detection, FeatureVector, Severity


class RateSpikeDetector:
    name = "rate_spike"

    def __init__(self, max_rate: float = 5.0) -> None:
        self.max_rate = max_rate

    def detect(self, fv: FeatureVector) -> Detection:
        rate = float(fv.features.get("rate_per_sec", 0.0))
        score = rate / self.max_rate if self.max_rate > 0 else 0.0
        is_anomaly = rate >= self.max_rate
        severity = Severity.HIGH if is_anomaly else Severity.LOW
        return Detection(
            entity_id=fv.entity_id,
            timestamp=fv.timestamp,
            detector=self.name,
            score=round(score, 4),
            threshold=1.0,
            is_anomaly=is_anomaly,
            severity=severity,
            reason=f"rate_per_sec={rate:.3f} (limit={self.max_rate})",
            features=dict(fv.features),
        )
