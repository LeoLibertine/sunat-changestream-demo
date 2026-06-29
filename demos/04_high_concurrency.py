"""Demo 04: Alta concurrencia — baseline, spike, burst, concurrent writers.

Arquitectura: usa el consumer del dashboard vía HTTP API. El dashboard muestra
throughput y lag en vivo mientras cada fase corre.
"""
from __future__ import annotations

import threading
import time

from rich.console import Console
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


def _phase(label: str, fn) -> dict:
    pre = api_metrics()
    pre_events = pre.get("events_processed", 0)
    pre_kafka = pre.get("kafka_success", 0)

    t0 = time.time()
    fn()
    elapsed = time.time() - t0

    # Drenar: esperar a que kafka_success alcance events_processed
    for _ in range(20):
        time.sleep(0.5)
        m = api_metrics()
        if m.get("kafka_success", 0) >= m.get("events_processed", 0):
            break

    post = api_metrics()
    return {
        "phase": label,
        "elapsed_s": round(elapsed, 1),
        "events_delta": post.get("events_processed", 0) - pre_events,
        "kafka_delta": post.get("kafka_success", 0) - pre_kafka,
        "lag_s": post.get("lag_seconds", 0),
        "eps": post.get("events_per_second", 0),
    }


def main() -> None:
    banner("Demo 4: High Concurrency", "Carga simulada vs. lag y throughput")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    console.print("\n[dim]Reset inicial...[/dim]")
    api_reset()
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]
    gen = DataGenerator(db, config.mongodb_collection)
    results = []

    console.print("[bold cyan]Fase 1: Baseline 100/s × 15s[/bold cyan]")
    results.append(_phase(
        "Baseline 100/s × 15s",
        lambda: gen.stream_inserts(100, total=1500),
    ))

    console.print("[bold cyan]Fase 2: Spike 500/s × 10s[/bold cyan]")
    results.append(_phase(
        "Spike 500/s × 10s",
        lambda: gen.stream_inserts(500, total=5000),
    ))

    console.print("[bold cyan]Fase 3: Burst 5000 bulk[/bold cyan]")
    results.append(_phase(
        "Burst 5000 bulk",
        lambda: gen.bulk_insert(5000),
    ))

    console.print("[bold cyan]Fase 4: Concurrent 4×60/s × 10s[/bold cyan]")

    def concurrent():
        threads = [
            threading.Thread(target=lambda: gen.stream_inserts(60, total=600))
            for _ in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    results.append(_phase("Concurrent 4×60/s × 10s", concurrent))

    t = Table(title="Resultados por fase", header_style="bold green")
    t.add_column("Fase")
    t.add_column("Tiempo", justify="right")
    t.add_column("Eventos", justify="right")
    t.add_column("Kafka OK", justify="right")
    t.add_column("Lag (s)", justify="right")
    t.add_column("EPS", justify="right")
    for r in results:
        t.add_row(
            r["phase"],
            f"{r['elapsed_s']}s",
            str(r["events_delta"]),
            str(r["kafka_delta"]),
            str(r["lag_s"]),
            str(r["eps"]),
        )
    console.print(t)

    final = api_metrics()
    console.print(
        f"\n[bold]Totales:[/bold]  "
        f"Mongo={final.get('mongo_doc_count') or 0}  "
        f"Consumer={final.get('events_processed', 0)}  "
        f"Kafka={final.get('kafka_success', 0)}"
    )
    console.print(
        "[dim]Producción SUNAT: ~12,440 ops/s en 3×16vCPU/128GB. "
        "Este demo valida los patrones a 25× menor escala.[/dim]"
    )


if __name__ == "__main__":
    main()
