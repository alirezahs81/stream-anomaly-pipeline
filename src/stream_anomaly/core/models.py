"""Domain models for events, features, detections, and alerts."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Severity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class StreamEvent(BaseModel):
    id: str = Field(default_factory=lambda: f"evt_{uuid4().hex[:12]}")
    timestamp: datetime = Field(default_factory=utcnow)
    entity_id: str
    event_type: str = "metric"
    value: float | None = None
    payload: dict[str, Any] = Field(default_factory=dict)


class FeatureVector(BaseModel):
    entity_id: str
    timestamp: datetime
    features: dict[str, float]
    window_seconds: int = 60


class Detection(BaseModel):
    id: str = Field(default_factory=lambda: f"det_{uuid4().hex[:12]}")
    entity_id: str
    timestamp: datetime = Field(default_factory=utcnow)
    detector: str
    score: float
    threshold: float
    is_anomaly: bool
    severity: Severity = Severity.MEDIUM
    reason: str = ""
    features: dict[str, float] = Field(default_factory=dict)


class Alert(BaseModel):
    id: str = Field(default_factory=lambda: f"alr_{uuid4().hex[:12]}")
    detection_id: str
    entity_id: str
    severity: Severity
    message: str
    created_at: datetime = Field(default_factory=utcnow)
    acknowledged: bool = False
