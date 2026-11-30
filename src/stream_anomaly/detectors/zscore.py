"""Z-score detector over rolling mean/std features."""

from __future__ import annotations

from stream_anomaly.core.models import Detection, FeatureVector, Severity


class ZScoreDetector:
    name = "zscore"

    def __init__(self, threshold: float = 3.0, value_key: str = "mean") -> None:
        self.threshold = threshold
        self.value_key = value_key
        self._global_mean = 0.0
        self._global_m2 = 0.0
        self._n = 0

    def _update_baseline(self, x: float) -> tuple[float, float]:
        self._n += 1
        delta = x - self._global_mean
        self._global_mean += delta / self._n
        delta2 = x - self._global_mean
        self._global_m2 += delta * delta2
        variance = self._global_m2 / self._n if self._n else 0.0
        std = variance**0.5
        return self._global_mean, std

    def detect(self, fv: FeatureVector) -> Detection:
        x = float(fv.features.get(self.value_key, 0.0))
        mean, std = self._update_baseline(x)
        if std < 1e-9 or self._n < 5:
            score = 0.0
            is_anomaly = False
            reason = "Warming up baseline" if self._n < 5 else "Near-zero variance"
        else:
            score = abs(x - mean) / std
            is_anomaly = score >= self.threshold
            reason = f"|z|={score:.2f} (x={x:.3f}, mean={mean:.3f}, std={std:.3f})"

        if score >= self.threshold * 1.5:
            severity = Severity.CRITICAL
        elif score >= self.threshold:
            severity = Severity.HIGH
        elif score >= self.threshold * 0.7:
            severity = Severity.MEDIUM
        else:
            severity = Severity.LOW

        return Detection(
            entity_id=fv.entity_id,
            timestamp=fv.timestamp,
            detector=self.name,
            score=round(score, 4),
            threshold=self.threshold,
            is_anomaly=is_anomaly,
            severity=severity,
            reason=reason,
            features=dict(fv.features),
        )
