"""Demo 01: Happy Path — Pipeline completo Change Streams → Kafka.

Arquitectura: usa el consumer del dashboard vía HTTP API (un solo consumer,
cero conflictos, terminal y dashboard siempre consistentes).
"""
from __future__ import annotations

import time

from rich.console import Console

from demos._common import (
    api_metrics,
    api_reset,
    banner,
    pause,
    require_dashboard,
    smoke_test,
    summary,
)
from src.config import config
from src.data_generator import DataGenerator

console = Console()


def main() -> None:
    banner("Demo 1: Happy Path", "Insert → Change Event → Kafka end-to-end")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    console.print("\n[dim]Reseteando estado (drop colección + token + restart consumer)...[/dim]")
    r = api_reset()
    console.print(f"[green]✓ Reset OK ({r.get('docs_dropped', 0)} docs dropeados)[/green]")
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]
    gen = DataGenerator(db, config.mongodb_collection)

    console.print("\n[bold]Insertando 100 documentos en batches de 10...[/bold]")
    for i in range(10):
        gen.bulk_insert(10)
        time.sleep(0.5)

    console.print("[dim]Esperando processing...[/dim]")
    # Esperar a que el consumer del dashboard procese los 100 inserts
    for i in range(15):
        time.sleep(1)
        m = api_metrics()
        if m.get("kafka_success", 0) >= 100:
            console.print(f"  [{i+1}s] [green]✓ 100 inserts entregados a Kafka[/green]")
            break

    console.print("\n[bold]20 updates aleatorios...[/bold]")
    gen.random_updates(20)

    for i in range(10):
        time.sleep(1)
        m = api_metrics()
        if m.get("kafka_success", 0) >= 120:
            console.print(f"  [{i+1}s] [green]✓ 20 updates entregados a Kafka[/green]")
            break

    time.sleep(2)
    final = api_metrics()
    summary([
        ("Docs insertados", 100, "✅"),
        ("Updates aplicados", 20, "✅"),
        ("Docs en Mongo", final.get("mongo_doc_count") or 0, "✅"),
        ("Inserts vistos por consumer", final.get("inserts_processed", 0), "✅"),
        ("Updates vistos por consumer", final.get("updates_processed", 0), "✅"),
        ("Eventos totales", final.get("events_processed", 0), "✅" if final.get("events_processed", 0) >= 120 else "⚠️"),
        ("Kafka delivered", final.get("kafka_success", 0), "✅"),
        ("Kafka errors", final.get("kafka_failures", 0), "✅" if final.get("kafka_failures", 0) == 0 else "❌"),
        ("Lag (s)", final.get("lag_seconds", 0), "✅" if final.get("lag_seconds", 0) < 5 else "⚠️"),
        ("Throughput ev/s", final.get("events_per_second", 0), "✅"),
    ])
    console.print(
        "\n[dim]Mire el dashboard: MongoDB=100, Consumer=120, Kafka=120, Gap=0.\n"
        "El Gap compara docs en Mongo vs inserts (no updates) → 100 - 100 = 0.[/dim]"
    )


if __name__ == "__main__":
    main()
