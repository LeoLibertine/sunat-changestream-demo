"""Demo 06: Pre/Post images — fullDocumentBeforeChange (v6.0+).

Arquitectura: usa el consumer del dashboard vía HTTP API. El consumer del
dashboard ya está configurado con full_document_before_change='whenAvailable'
por defecto.

Flujo:
1. Reset (drop colección + token).
2. Recrear colección con changeStreamPreAndPostImages enabled.
3. Insert + update.
4. Leer /api/events/recent para ver el full_document_before_change vs full_document.
"""
from __future__ import annotations

import json
import time

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from demos._common import (
    api_recent_events,
    api_reset,
    banner,
    require_dashboard,
    smoke_test,
)
from src.config import config
from src.data_generator import DataGenerator

console = Console()


def _fmt(v) -> str:
    if v is None:
        return "—"
    s = json.dumps(v, default=str, ensure_ascii=False)
    return s if len(s) <= 80 else s[:77] + "..."


def main() -> None:
    banner("Demo 6: Pre/Post Images", "fullDocumentBeforeChange para auditoría")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    console.print("\n[dim]Reset inicial...[/dim]")
    api_reset()
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]
    coll_name = config.mongodb_collection

    # Re-crear la colección con pre/post images habilitado.
    # (Reset ya la dropeó; el consumer del dashboard seguirá watch() sobre
    # el namespace y verá los eventos nuevos sin reiniciarse.)
    if coll_name in db.list_collection_names():
        db.drop_collection(coll_name)
    db.create_collection(coll_name, changeStreamPreAndPostImages={"enabled": True})
    console.print("[green]✓[/green] Colección recreada con changeStreamPreAndPostImages enabled")
    time.sleep(3)

    gen = DataGenerator(db, coll_name)

    console.print("\n[bold]1. Insertando 1 contribuyente...[/bold]")
    gen.bulk_insert(1)
    time.sleep(3)

    console.print("[bold]2. Actualizando estado del contribuyente...[/bold]")
    doc = db[coll_name].find_one()
    if not doc:
        console.print("[red]No se encontró el doc insertado[/red]")
        return
    db[coll_name].update_one(
        {"_id": doc["_id"]},
        {"$set": {"estado": "BAJA", "condicion": "NO HABIDO"}},
    )
    time.sleep(4)

    events = api_recent_events(limit=20)
    update_ev = next(
        (e for e in reversed(events) if e.get("operation") == "update"),
        None,
    )

    if not update_ev:
        console.print("[red]No se encontró el evento update en /api/events/recent[/red]")
        return

    pre = update_ev.get("full_document_before_change")
    post = update_ev.get("full_document")

    t = Table(title="Campo · Pre-image vs Post-image", header_style="bold green")
    t.add_column("Campo")
    t.add_column("Pre (antes)")
    t.add_column("Post (después)")
    for field in ("estado", "condicion", "razon_social", "ruc"):
        t.add_row(field, _fmt((pre or {}).get(field)), _fmt((post or {}).get(field)))
    console.print(t)

    upd_desc = update_ev.get("update_description") or {}
    console.print(
        Panel.fit(
            f"[bold]updateDescription[/bold]\n"
            f"updatedFields: {_fmt(upd_desc.get('updatedFields'))}\n"
            f"removedFields: {_fmt(upd_desc.get('removedFields'))}",
            border_style="green",
        )
    )

    console.print(
        "\n[dim]Los consumers downstream reciben ambas imágenes en el payload de Kafka,\n"
        "permitiendo auditoría completa sin consultar MongoDB.[/dim]"
    )


if __name__ == "__main__":
    main()
