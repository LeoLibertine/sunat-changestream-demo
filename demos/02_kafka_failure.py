"""Demo 02: Kafka Failure — Resume token rescata eventos no entregados.

Patrón demostrado:
1. Consumer corre normal, entrega eventos a Kafka, persiste resume token.
2. "Kafka cae" (simulado deteniendo el consumer). Los writes a Mongo siguen.
3. Restauración: arranca nuevo consumer (fresh), lee el resume token persistido
   y reproduce automáticamente los eventos perdidos. Cero pérdida.

Arquitectura: este demo NO crea su propio consumer — usa el del dashboard
vía HTTP API. Así hay un único consumer, cero conflictos, y el dashboard
refleja la realidad en todo momento.
"""
from __future__ import annotations

import time

from rich.console import Console
from rich.panel import Panel

from demos._common import (
    api_metrics,
    api_reset,
    api_start_consumer,
    api_stop_consumer,
    banner,
    pause,
    require_dashboard,
    smoke_test,
    summary,
)
from src.config import config
from src.data_generator import DataGenerator

console = Console()


def api_start_fresh() -> dict:
    return api_start_consumer(fresh=True)


_pause = pause


def _print_counts(label: str) -> None:
    m = api_metrics()
    mongo_n = m.get("mongo_doc_count") or 0
    cs_n = m.get("events_processed", 0)
    kafka_n = m.get("kafka_success", 0)
    gap = mongo_n - kafka_n
    color = "red" if gap > 0 else "green"
    console.print(
        f"  [bold]{label}[/bold]  "
        f"MongoDB=[cyan]{mongo_n}[/cyan]  "
        f"Consumer=[cyan]{cs_n}[/cyan]  "
        f"Kafka=[cyan]{kafka_n}[/cyan]  "
        f"Gap=[{color}]{gap:+d}[/{color}]  "
        f"status=[dim]{m.get('status','?')}[/dim]"
    )


def main() -> None:
    banner("Demo 2: Kafka Failure", "Resume token al rescate cuando Kafka falla")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    console.print(Panel.fit(
        "Este demo prueba la garantía at-least-once del patrón.\n\n"
        "[bold]Plan:[/bold]\n"
        "  Fase 1 → Consumer corriendo, 50 inserts a MongoDB.\n"
        "  Fase 2 → Detenemos el consumer ('Kafka cae'). 50 inserts más a MongoDB.\n"
        "  Fase 3 → Arrancamos consumer nuevo. Debe catchear los 50 eventos perdidos\n"
        "           usando el resume token persistido en MongoDB con w=majority.\n\n"
        "[dim]Mire el dashboard en vivo: el card 'Pipeline Counts' muestra\n"
        "MongoDB / Consumer / Kafka, y el 'Gap' debería irse a 0 al final.[/dim]\n\n"
        "[yellow]El demo controla el consumer del dashboard vía HTTP API.[/yellow]",
        title="[bold cyan]Demo 02 — Kafka Failure[/bold cyan]",
        border_style="cyan",
    ))
    _pause("Listo? Enter para resetear estado y arrancar Fase 1")

    # ─────────── Reset inicial ───────────
    console.print("\n[dim]Reseteando estado (drop colección, drop token, restart consumer)...[/dim]")
    r = api_reset()
    console.print(f"[green]✓ Reset OK ({r.get('docs_dropped', 0)} docs dropeados)[/green]")
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]
    gen = DataGenerator(db, config.mongodb_collection)

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Fase 1: Kafka OK
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    console.print("\n[bold cyan]━━━ Fase 1: Kafka OK ━━━[/bold cyan]")
    console.print("Consumer del dashboard corriendo. Va a leer change events y publicarlos a Kafka.")
    _print_counts("Estado inicial:")

    console.print("\nInsertando 50 documentos a MongoDB...")
    gen.bulk_insert(50)
    console.print("[green]✓ 50 docs insertados[/green]")
    console.print("[dim]  Esperando que el consumer procese y Kafka confirme acks...[/dim]")

    # Polling activo hasta que kafka_success llegue a 50 (o timeout)
    for i in range(20):
        time.sleep(1)
        m = api_metrics()
        if m.get("kafka_success", 0) >= 50:
            console.print(f"  [{i+1}s] [green]✓ todos confirmados por Kafka[/green]")
            break
    _print_counts("Después de Fase 1:")
    console.print("[green]✓ Resume token avanzó al evento #50.[/green]")
    _pause("Mire el dashboard: MongoDB=50, Kafka=50, Gap=0. Enter para Fase 2.")

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Fase 2: "Kafka cae" — detenemos el consumer
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    console.print("\n[bold yellow]━━━ Fase 2: Kafka 'cae' ━━━[/bold yellow]")
    console.print("Simulamos la caída deteniendo el consumer (equivalente operativo:")
    console.print("Kafka inalcanzable, broker en mantenimiento, network partition).")
    api_stop_consumer()
    time.sleep(2)
    console.print("[red]✗ Consumer detenido. Kafka NO está recibiendo nada.[/red]")
    console.print("[dim]  Importante: el resume token quedó guardado en MongoDB.[/dim]")
    _print_counts("Consumer detenido:")
    _pause("Enter para insertar 50 docs MIENTRAS el consumer está caído.")

    console.print("\nInsertando 50 docs adicionales a MongoDB...")
    console.print("[yellow]  (estos eventos quedan en el oplog, NO llegan a Kafka)[/yellow]")
    gen.bulk_insert(50)
    time.sleep(3)
    _print_counts("Después de inserts en Fase 2:")
    console.print(
        "[yellow]✗ Hay 50 eventos en el oplog que Kafka no vio. "
        "En un sistema sin resume token, esto sería pérdida silenciosa.[/yellow]"
    )
    _pause("Mire el dashboard: el GAP saltó a +50 (en rojo). Enter para Fase 3.")

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Fase 3: Restauración con consumer nuevo (fresh)
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    console.print("\n[bold green]━━━ Fase 3: Restauración ━━━[/bold green]")
    console.print("Arrancamos un consumer NUEVO (instancia fresca, simula proceso reiniciado).")
    console.print("Lo único que comparte con el anterior: el resume token en MongoDB.")
    api_start_fresh()
    console.print("[green]✓ Consumer nuevo arrancado. Reanudando desde el último token...[/green]")
    console.print("[dim]  Catchup en vivo de los 50 eventos pendientes...[/dim]\n")

    # Polling visible
    last_kafka = -1
    for i in range(25):
        time.sleep(1)
        m = api_metrics()
        kafka_n = m.get("kafka_success", 0)
        cs_n = m.get("events_processed", 0)
        mongo_n = m.get("mongo_doc_count", 0) or 0
        gap = mongo_n - kafka_n
        if kafka_n != last_kafka:
            color = "green" if gap == 0 else "yellow"
            console.print(
                f"  [{i+1:2d}s]  Mongo={mongo_n}  Consumer={cs_n}  Kafka={kafka_n}  "
                f"Gap=[{color}]{gap:+d}[/{color}]"
            )
            last_kafka = kafka_n
        if kafka_n >= 100:
            console.print(f"  [{i+1}s] [bold green]✓ catchup completo, Gap=0[/bold green]")
            break

    time.sleep(2)
    _print_counts("Después de Fase 3:")

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Resumen
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    final = api_metrics()
    final_mongo = final.get("mongo_doc_count", 0) or 0
    final_kafka = final.get("kafka_success", 0)
    perdidos = final_mongo - final_kafka
    summary([
        ("Docs en MongoDB (final)", final_mongo, "✅"),
        ("Eventos procesados por consumer", final.get("events_processed", 0), "✅"),
        ("Total entregados a Kafka", final_kafka, "✅" if perdidos == 0 else "⚠️"),
        ("Eventos perdidos", perdidos, "✅" if perdidos == 0 else "❌"),
        ("Resume token age (s)", final.get("resume_token_age_seconds") or 0, "✅"),
    ])
    console.print(Panel.fit(
        "[bold green]Lección:[/bold green] el resume token persistido en MongoDB con [bold]w=majority[/bold]\n"
        "permite que un consumer NUEVO retome exactamente donde quedó el anterior,\n"
        "incluso después de una caída total del pipeline Kafka.\n\n"
        "[bold]Cero pérdida.[/bold] Garantía at-least-once.\n\n"
        "[dim]Los consumidores downstream deben ser idempotentes (deduplicar por document_id).[/dim]",
        border_style="green",
    ))


if __name__ == "__main__":
    main()
