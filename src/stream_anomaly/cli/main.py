"""CLI for demo and local runs."""

from __future__ import annotations

import random
import time
from datetime import datetime, timezone

import typer
from rich.console import Console
from rich.table import Table

from stream_anomaly.core.models import StreamEvent
from stream_anomaly.core.pipeline import AnomalyPipeline

app = typer.Typer(help="Stream Anomaly Pipeline CLI")
console = Console()


@app.command()
def demo(
    n: int = typer.Option(80, help="Number of events"),
    anomaly_at: int = typer.Option(50, help="Inject spike starting at this event index"),
) -> None:
    """Run a synthetic demo with a rate/value spike."""
    pipe = AnomalyPipeline(window_seconds=30, z_threshold=2.5, max_rate=2.0, alert_cooldown=5)
    entity = "user_42"
    for i in range(n):
        if i >= anomaly_at:
            value = random.uniform(50, 80)
            for _ in range(4):
                evt = StreamEvent(
                    entity_id=entity,
                    event_type="transaction",
                    value=value,
                    timestamp=datetime.now(timezone.utc),
                )
                pipe.ingest(evt)
        else:
            evt = StreamEvent(
                entity_id=entity,
                event_type="transaction",
                value=random.uniform(8, 12),
                timestamp=datetime.now(timezone.utc),
            )
            pipe.ingest(evt)
        time.sleep(0.01)

    snap = pipe.snapshot()
    table = Table(title="Demo Summary")
    table.add_column("Metric")
    table.add_column("Value")
    table.add_row("Events", str(snap["events"]))
    table.add_row("Detections", str(snap["detections"]))
    table.add_row("Alerts", str(snap["alerts"]))
    console.print(table)
    for alert in pipe.bus.recent_alerts(10):
        console.print(f"[red]ALERT[/red] {alert.message}")


@app.command()
def serve(host: str = "127.0.0.1", port: int = 8080) -> None:
    """Start the FastAPI server."""
    import uvicorn

    uvicorn.run("stream_anomaly.api.app:app", host=host, port=port, reload=False)


if __name__ == "__main__":
    app()
