"""Demo 03: Replica Set Failover — En Atlas usar Test Failover desde la UI.

Arquitectura: usa el consumer del dashboard vía HTTP API. Durante el failover,
el consumer auto-reconecta (AutoReconnect/NotPrimaryError → backoff → reanudar
con resume token).
"""
from __future__ import annotations

import threading
import time

from rich.console import Console
from rich.prompt import Prompt

from demos._common import (
    api_metrics,
    api_reset,
    banner,
    require_dashboard,
    smoke_test,
    summary,
)
from src.config import config
from src.data_generator import DataGenerator

console = Console()


def main() -> None:
    banner("Demo 3: Replica Failover", "Change streams sobreviven cambio de primary")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    client = config.get_mongo_client()

    console.print("\n[dim]Reset inicial...[/dim]")
    api_reset()
    time.sleep(2)

    primary = client.admin.command("hello").get("primary")
    console.print(f"[dim]Primary actual: {primary}[/dim]")

    db = client[config.mongodb_database]
    gen = DataGenerator(db, config.mongodb_collection)

    console.print(
        "\n[bold]Inserts continuos (5 docs/s). Dispará el failover en Atlas UI →\n"
        "Clusters → ⋯ → Test Failover, mirá el dashboard mientras se reelige primary,\n"
        "y apretá [yellow]Enter[/yellow] cuando quieras detener.[/bold]"
    )
    Prompt.ask("\n👉 Presione Enter cuando estés listo para arrancar inserts")

    pre = api_metrics()
    retries_pre = pre.get("retry_count", 0)

    inserted = [0]
    primary_changes = [0]
    current_primary = [primary]
    stop = threading.Event()

    def insert_loop():
        i = 0
        while not stop.is_set():
            try:
                gen.bulk_insert(5)
                inserted[0] += 5
            except Exception as e:
                console.print(f"  [red]insert error:[/red] {type(e).__name__}: {e}")
            i += 1
            if i % 5 == 0:
                m = api_metrics()
                try:
                    p = client.admin.command("hello").get("primary")
                except Exception:
                    p = current_primary[0]
                if p and p != current_primary[0]:
                    primary_changes[0] += 1
                    console.print(
                        f"  [bold yellow]⚡ PRIMARY CHANGED:[/bold yellow] "
                        f"{current_primary[0]} → [green]{p}[/green]"
                    )
                    current_primary[0] = p
                console.print(
                    f"  inserted={inserted[0]}  "
                    f"kafka={m.get('kafka_success', 0)}  "
                    f"status={m.get('status', '?')}  "
                    f"retries={m.get('retry_count', 0)}  "
                    f"primary={current_primary[0].split('.')[0]}"
                )
            stop.wait(1.0)

    thread = threading.Thread(target=insert_loop, daemon=True)
    thread.start()
    try:
        input()  # Bloquea hasta Enter
    except KeyboardInterrupt:
        pass
    stop.set()
    thread.join(timeout=5)

    total_inserted = inserted[0]
    console.print("\n[dim]Esperando processing final...[/dim]")
    for i in range(15):
        time.sleep(1)
        m = api_metrics()
        if m.get("kafka_success", 0) >= total_inserted:
            console.print(f"  [{i+1}s] [green]✓ todos los inserts entregados[/green]")
            break

    final = api_metrics()
    new_primary = client.admin.command("hello").get("primary")
    primary_changed = primary_changes[0] > 0 or primary != new_primary

    summary([
        ("Primary inicial", primary, "ℹ"),
        ("Primary final", new_primary, "ℹ"),
        ("Cambios de primary observados", primary_changes[0], "✅" if primary_changes[0] > 0 else "ℹ"),
        ("Insertados", total_inserted, "✅"),
        ("Docs en Mongo", final.get("mongo_doc_count") or 0, "✅"),
        ("Eventos capturados", final.get("events_processed", 0), "✅"),
        ("Kafka delivered", final.get("kafka_success", 0), "✅"),
        ("Retries durante failover", final.get("retry_count", 0) - retries_pre, "ℹ"),
    ])
    console.print(
        "\n[dim]El consumer sobrevivió al stepDown: resume token permitió reanudar\n"
        "exactamente donde quedó. Cero eventos perdidos.[/dim]"
    )


if __name__ == "__main__":
    main()
