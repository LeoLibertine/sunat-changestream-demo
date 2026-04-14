"""Helpers compartidos por los demos.

IMPORTANTE: todos los demos usan el consumer del dashboard vía HTTP API.
Esto evita el antipatrón de múltiples consumers leyendo el mismo change stream
(eventos duplicados en Kafka, métricas divergentes entre terminal y dashboard).
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from typing import Any, Optional

from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from src.config import config

console = Console()

API_BASE = "http://localhost:8800"


def _api(method: str, path: str, timeout: float = 60.0) -> dict:
    """Llamada HTTP simple al dashboard. Devuelve {} ante error."""
    req = urllib.request.Request(f"{API_BASE}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read().decode()
            return json.loads(data) if data else {}
    except urllib.error.URLError as e:
        console.print(f"[red]API error en {method} {path}: {e}[/red]")
        return {}
    except Exception as e:
        console.print(f"[red]API error en {method} {path}: {e}[/red]")
        return {}


def api_metrics() -> dict:
    return _api("GET", "/api/metrics")


def api_recent_events(limit: int = 20) -> list:
    data = _api("GET", f"/api/events/recent?limit={limit}")
    return data if isinstance(data, list) else []


def api_reset() -> dict:
    """Full reset: drop colección, drop resume token, reset métricas, restart consumer."""
    return _api("POST", "/api/metrics/reset")


def api_stop_consumer() -> dict:
    return _api("POST", "/api/consumer/stop")


def api_start_consumer(fresh: bool = False) -> dict:
    q = "?fresh=true" if fresh else ""
    return _api("POST", f"/api/consumer/start{q}")


def require_dashboard() -> bool:
    """Verifica que el dashboard esté corriendo antes de arrancar el demo."""
    m = api_metrics()
    if not m:
        console.print(
            "[red]El dashboard no responde en http://localhost:8800[/red]\n"
            "[yellow]Arráncalo con: sudo systemctl start sunat-dashboard[/yellow]"
        )
        return False
    return True


def wait_for_kafka(target: int, timeout: int = 30, label: str = "Kafka") -> bool:
    """Polling activo hasta que kafka_success llegue a `target` o timeout."""
    for i in range(timeout):
        time.sleep(1)
        m = api_metrics()
        if m.get("kafka_success", 0) >= target:
            console.print(f"  [{i+1}s] [green]✓ {label} alcanzó {target}[/green]")
            return True
    console.print(f"  [yellow]⚠ timeout esperando {label}={target} (actual={m.get('kafka_success', 0)})[/yellow]")
    return False


def pause(label: str = "Presione Enter para continuar...") -> None:
    try:
        input(f"\n  ⏸  {label} ")
    except (EOFError, KeyboardInterrupt):
        pass


def banner(title: str, description: str) -> None:
    console.print(
        Panel.fit(
            f"[bold green]{title}[/bold green]\n[dim]{description}[/dim]",
            border_style="green",
        )
    )


def smoke_test() -> bool:
    h = config.health_check()
    if not (h["mongodb"] and h["kafka"]):
        console.print(f"[red]Smoke test FAIL[/red]: {h}")
        return False
    console.print("[green]✓[/green] MongoDB Atlas y Confluent Kafka conectados")
    return True


def summary(rows: list[tuple]) -> None:
    t = Table(title="Resumen", show_header=True, header_style="bold green")
    t.add_column("Métrica")
    t.add_column("Valor", justify="right")
    t.add_column("Status", justify="center")
    for r in rows:
        t.add_row(*[str(x) for x in r])
    console.print(t)


@contextmanager
def timed(label: str):
    t0 = time.time()
    yield
    console.print(f"[dim]{label}: {(time.time()-t0):.2f}s[/dim]")
