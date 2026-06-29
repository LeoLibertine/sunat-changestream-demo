"""Demo 05: Monitoreo en vivo en terminal con rich.live.

Arquitectura: usa el consumer del dashboard vía HTTP API. Este demo se enfoca
en mostrar las métricas del consumer como un operador las vería en un NOC.
"""
from __future__ import annotations

import threading
import time

from rich.console import Console
from rich.live import Live
from rich.table import Table

from demos._common import (
    api_metrics,
    api_reset,
    banner,
    require_dashboard,
    smoke_test,
)
from src.config import config
from src.data_generator import DataGenerator

console = Console()


def _table(snap: dict) -> Table:
    t = Table(title="SUNAT Consumer · Live Metrics", header_style="bold green")
    t.add_column("Métrica")
    t.add_column("Valor", justify="right")
    t.add_row("Status", str(snap.get("status", "?")))
    t.add_row("Events/sec (60s avg)", str(snap.get("events_per_second", 0)))
    t.add_row("Total events", str(snap.get("events_processed", 0)))
    t.add_row("Inserts", str(snap.get("inserts_processed", 0)))
    t.add_row("Updates", str(snap.get("updates_processed", 0)))
    t.add_row("Deletes", str(snap.get("deletes_processed", 0)))
    t.add_row("Mongo docs", str(snap.get("mongo_doc_count") or 0))
    t.add_row("Lag (s)", str(snap.get("lag_seconds", 0)))
    t.add_row("Kafka success rate", f"{snap.get('kafka_success_rate', 0)}%")
    t.add_row("Kafka delivered", str(snap.get("kafka_success", 0)))
    t.add_row("Kafka failures", str(snap.get("kafka_failures", 0)))
    t.add_row("Kafka avg latency (ms)", str(snap.get("kafka_avg_latency_ms", 0)))
    t.add_row("Resume token age (s)", str(snap.get("resume_token_age_seconds", "—")))
    t.add_row("Retries", str(snap.get("retry_count", 0)))
    t.add_row("Uptime (s)", str(snap.get("uptime_seconds", 0)))
    return t


def main() -> None:
    banner("Demo 5: Live Monitoring", "Dashboard de métricas en terminal")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    console.print("\n[dim]Reset inicial...[/dim]")
    api_reset()
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]
    gen = DataGenerator(db, config.mongodb_collection)

    # Background writer: 20 inserts/s durante 60s
    bg = threading.Thread(
        target=lambda: gen.stream_inserts(rate=20, total=20 * 60),
        daemon=True,
    )
    bg.start()

    console.print("[dim]Monitoreando 60s (20 inserts/s en background)...[/dim]\n")
    with Live(_table(api_metrics()), refresh_per_second=1, console=console) as live:
        for _ in range(60):
            time.sleep(1)
            live.update(_table(api_metrics()))

    gen.stop()
    time.sleep(3)
    final = api_metrics()
    console.print(
        f"\n[green]Health report:[/green]  "
        f"Mongo={final.get('mongo_doc_count') or 0}  "
        f"Consumer={final.get('events_processed', 0)}  "
        f"Kafka={final.get('kafka_success', 0)}  "
        f"success_rate={final.get('kafka_success_rate', 0)}%  "
        f"lag={final.get('lag_seconds', 0)}s"
    )


if __name__ == "__main__":
    main()
