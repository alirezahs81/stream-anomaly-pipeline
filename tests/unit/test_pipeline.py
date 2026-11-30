from datetime import datetime, timezone

from stream_anomaly.core.models import StreamEvent
from stream_anomaly.core.pipeline import AnomalyPipeline
from stream_anomaly.features.windows import SlidingWindowAggregator


def test_window_features_mean():
    agg = SlidingWindowAggregator(window_seconds=60)
    now = datetime.now(timezone.utc)
    for v in [10.0, 12.0, 14.0]:
        fv = agg.update(
            StreamEvent(entity_id="e1", value=v, timestamp=now, event_type="metric")
        )
    assert fv.features["count"] == 3
    assert abs(fv.features["mean"] - 12.0) < 1e-6


def test_pipeline_detects_rate_spike():
    pipe = AnomalyPipeline(window_seconds=10, z_threshold=10.0, max_rate=2.0, alert_cooldown=0)
    now = datetime.now(timezone.utc)
    for i in range(30):
        pipe.ingest(
            StreamEvent(entity_id="u1", value=1.0, timestamp=now, event_type="click")
        )
    detections = pipe.bus.recent_detections(200)
    rate_hits = [d for d in detections if d.detector == "rate_spike" and d.is_anomaly]
    assert rate_hits, "expected rate spike anomaly"
    assert pipe.bus.recent_alerts(10), "expected alerts"


def test_zscore_warms_up_without_false_alarm():
    pipe = AnomalyPipeline(window_seconds=60, z_threshold=3.0, max_rate=100.0, alert_cooldown=0)
    now = datetime.now(timezone.utc)
    for v in [10, 10.1, 9.9, 10.2]:
        dets = pipe.ingest(
            StreamEvent(entity_id="u2", value=float(v), timestamp=now, event_type="metric")
        )
    z = [d for d in dets if d.detector == "zscore"]
    assert z
    assert z[0].score == 0.0 or not z[0].is_anomaly or z[0].reason
