"""Demo 07: mongoimport insert vs upsert — qué eventos ve el change stream.

Pedido explícito de [cliente líder técnico] (SUNAT, correo del cliente).

Demuestra:
1. mongoimport --mode insert    → genera operationType: "insert"
2. mongoimport --mode upsert    → genera "insert" para nuevos, "replace" para existentes
3. update con $set vs replace_one → operationType distinto

Arquitectura: usa el consumer del dashboard vía HTTP API. Lee los eventos
capturados desde /api/events/recent para reportar el operationType observado.
"""
from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time

from rich.console import Console
from rich.table import Table

from demos._common import (
    api_recent_events,
    api_reset,
    banner,
    require_dashboard,
    smoke_test,
)
from src.config import config
from src.data_generator import _random_contribuyente

console = Console()


def _write_jsonl(docs: list[dict], path: str) -> None:
    with open(path, "w") as f:
        for d in docs:
            f.write(json.dumps(d, default=str) + "\n")


def _mongoimport(file_path: str, mode: str, upsert_fields: str | None = None) -> int:
    cmd = [
        "mongoimport",
        f"--uri={config.mongodb_uri}",
        f"--db={config.mongodb_database}",
        f"--collection={config.mongodb_collection}",
        f"--mode={mode}",
        f"--file={file_path}",
        "--type=json",
    ]
    if upsert_fields:
        cmd.append(f"--upsertFields={upsert_fields}")
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        console.print(f"[red]mongoimport falló:[/red] {res.stderr}")
        return 0
    for line in res.stderr.splitlines():
        if "document(s) imported" in line:
            try:
                return int(line.split()[0])
            except Exception:
                pass
    return len(open(file_path).readlines())


def _new_events_since(marker_count: int) -> list:
    """Devuelve eventos capturados DESPUÉS del evento en índice `marker_count`."""
    events = api_recent_events(limit=200)
    return events[marker_count:]


def _ops_summary(events: list) -> dict:
    ops = [e.get("operation") for e in events]
    return {op: ops.count(op) for op in sorted(set(ops)) if op}


def main() -> None:
    banner("Demo 7: mongoimport insert vs upsert", "Qué eventos ve el change stream según el modo")
    if not smoke_test():
        return
    if not require_dashboard():
        return

    if subprocess.run(["which", "mongoimport"], capture_output=True).returncode != 0:
        console.print("[red]mongoimport no está en PATH. Instalar mongodb-database-tools.[/red]")
        return

    console.print("\n[dim]Reset inicial...[/dim]")
    api_reset()
    time.sleep(2)

    db = config.get_mongo_client()[config.mongodb_database]

    # Generar 10 contribuyentes únicos
    base_docs = [_random_contribuyente().to_mongo_dict() for _ in range(10)]
    rucs = [d["ruc"] for d in base_docs]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        f1 = f.name
    _write_jsonl(base_docs, f1)

    # ─────────────── Fase 1: mongoimport --mode insert ───────────────
    console.print("[bold cyan]Fase 1: mongoimport --mode insert (10 docs nuevos)[/bold cyan]")
    marker = len(api_recent_events(limit=200))
    n1 = _mongoimport(f1, mode="insert")
    time.sleep(4)
    ops1 = _ops_summary(_new_events_since(marker))
    console.print(f"  → {n1} docs importados, ops: {ops1}")

    # ─────────────── Fase 2: mongoimport --mode upsert MISMO archivo ───────────────
    console.print("[bold cyan]Fase 2: mongoimport --mode upsert MISMO archivo (existen ya)[/bold cyan]")
    marker = len(api_recent_events(limit=200))
    n2 = _mongoimport(f1, mode="upsert", upsert_fields="ruc")
    time.sleep(4)
    ops2 = _ops_summary(_new_events_since(marker))
    console.print(f"  → {n2} docs procesados, ops: {ops2}")
    console.print("  [yellow]Nota:[/yellow] aunque pediste 'upsert', los docs ya existen → genera 'replace', no 'insert'.")

    # ─────────────── Fase 3: mongoimport --mode upsert con docs NUEVOS ───────────────
    console.print("[bold cyan]Fase 3: mongoimport --mode upsert docs NUEVOS[/bold cyan]")
    new_docs = [_random_contribuyente().to_mongo_dict() for _ in range(5)]
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        f2 = f.name
    _write_jsonl(new_docs, f2)
    marker = len(api_recent_events(limit=200))
    n3 = _mongoimport(f2, mode="upsert", upsert_fields="ruc")
    time.sleep(4)
    ops3 = _ops_summary(_new_events_since(marker))
    console.print(f"  → {n3} docs nuevos, ops: {ops3}")
    console.print("  [green]Nota:[/green] como no existían, 'upsert' genera 'insert'.")

    # ─────────────── Fase 4: update $set vs replace_one ───────────────
    console.print("[bold cyan]Fase 4: update con $set vs replace_one()[/bold cyan]")
    marker = len(api_recent_events(limit=200))
    # $inc garantiza un cambio aunque el doc ya tenga el estado objetivo
    # (un $set no-op no produce change event)
    db[config.mongodb_collection].update_one(
        {"ruc": rucs[0]}, {"$inc": {"version": 1}, "$set": {"estado": "BAJA"}}
    )
    db[config.mongodb_collection].replace_one(
        {"ruc": rucs[1]}, {**base_docs[1], "estado": "SUSPENSION"}
    )
    time.sleep(4)
    ops4 = _ops_summary(_new_events_since(marker))
    console.print(f"  → 2 cambios, ops: {ops4}")
    console.print("  [yellow]Lección:[/yellow] $set produce 'update', replace_one produce 'replace'.")

    # ─────────────── Resumen ───────────────
    t = Table(title="Resumen — Operación que genera cada tipo de evento", header_style="bold green")
    t.add_column("Acción"); t.add_column("operationType")
    t.add_row("mongoimport --mode insert", "insert")
    t.add_row("mongoimport --mode upsert (doc nuevo)", "insert")
    t.add_row("mongoimport --mode upsert (doc existente)", "replace")
    t.add_row("collection.update_one({$set: ...})", "update")
    t.add_row("collection.replace_one({...})", "replace")
    t.add_row("collection.delete_one({...})", "delete")
    console.print(t)
    console.print(
        "\n[bold]Implicación para SUNAT:[/bold] el consumer downstream "
        "debe escuchar [green]insert + update + replace + delete[/green] "
        "y deduplicar por document_id. Filtrar solo por 'insert' pierde cargas via mongoimport upsert."
    )

    os.unlink(f1)
    os.unlink(f2)


if __name__ == "__main__":
    main()
