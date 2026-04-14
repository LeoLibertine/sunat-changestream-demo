"""FastAPI server: dashboard + SSE endpoints."""
from __future__ import annotations

import asyncio
import json
import logging
import sys
import threading

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stderr,
    force=True,
)
from collections import deque
from pathlib import Path
from typing import Deque, Optional

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from sse_starlette.sse import EventSourceResponse

from src.change_stream_consumer import ChangeStreamConsumer
from src.config import config

logger = logging.getLogger("sunat.server")

app = FastAPI(title="SUNAT Change Streams Demo")
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)

DASHBOARD_HTML = Path(__file__).resolve().parent.parent / "dashboard" / "index.html"

_event_log: Deque[dict] = deque(maxlen=200)
_consumer: Optional[ChangeStreamConsumer] = None
_consumer_lock = threading.Lock()


def _sanitize_bson(obj):
    """Convierte tipos BSON/datetime a JSON-safe para el SSE y /api/events/recent."""
    from datetime import datetime as _dt
    from bson import ObjectId
    from bson.decimal128 import Decimal128
    if isinstance(obj, dict):
        return {k: _sanitize_bson(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_bson(x) for x in obj]
    if isinstance(obj, ObjectId):
        return str(obj)
    if isinstance(obj, Decimal128):
        return str(obj)
    if isinstance(obj, _dt):
        return obj.isoformat()
    return obj


def _on_event(ev: dict) -> None:
    from datetime import datetime, timezone
    ev["received_at"] = datetime.now(timezone.utc).isoformat()
    ev = _sanitize_bson(ev)
    _event_log.append(ev)


def get_consumer() -> ChangeStreamConsumer:
    global _consumer
    with _consumer_lock:
        if _consumer is None:
            _consumer = ChangeStreamConsumer(
                client=config.get_mongo_client(),
                database=config.mongodb_database,
                collection=config.mongodb_collection,
                kafka_topic=config.kafka_topic,
                kafka_producer_config=config.get_kafka_producer_config(),
                resume_token_collection=config.mongodb_resume_token_collection,
                on_event=_on_event,
            )
        return _consumer


@app.on_event("startup")
def _startup() -> None:
    logger.info("Server startup: arrancando consumer en thread")
    get_consumer().start(in_thread=True)


@app.on_event("shutdown")
def _shutdown() -> None:
    if _consumer:
        _consumer.stop()


@app.get("/")
def root():
    if DASHBOARD_HTML.exists():
        return FileResponse(str(DASHBOARD_HTML))
    return JSONResponse({"error": "dashboard/index.html no encontrado"})


@app.get("/api/health")
def health():
    return config.health_check()


@app.get("/api/metrics")
def get_metrics():
    snap = get_consumer().metrics.snapshot()
    try:
        snap["mongo_doc_count"] = config.get_mongo_client()[config.mongodb_database][
            config.mongodb_collection
        ].count_documents({})
    except Exception:
        snap["mongo_doc_count"] = None
    return snap


@app.get("/api/resume-token")
def get_resume_token():
    c = get_consumer()
    stats = c.token_manager.get_stats(c.stream_name)
    if not stats:
        return {"present": False}
    return {
        "present": True,
        "stream_name": stats.get("_id"),
        "token_preview": str(stats.get("token"))[:80],
        "updated_at": stats.get("updated_at").isoformat() if stats.get("updated_at") else None,
        "events_processed": stats.get("events_processed"),
        "consumer_host": stats.get("consumer_host"),
    }


@app.get("/api/events/recent")
def recent_events(limit: int = 20):
    return list(_event_log)[-limit:]


@app.get("/api/metrics/stream")
async def metrics_stream():
    async def gen():
        while True:
            snap = get_consumer().metrics.snapshot()
            try:
                snap["mongo_doc_count"] = config.get_mongo_client()[
                    config.mongodb_database
                ][config.mongodb_collection].count_documents({})
            except Exception:
                snap["mongo_doc_count"] = None
            yield {"event": "metrics", "data": json.dumps(snap)}
            await asyncio.sleep(1.0)

    return EventSourceResponse(gen())


@app.get("/api/events/stream")
async def events_stream():
    async def gen():
        sent = 0
        while True:
            evs = list(_event_log)
            new = evs[sent:]
            for ev in new:
                yield {"event": "change_event", "data": json.dumps(ev, default=str)}
            sent = len(evs)
            await asyncio.sleep(0.5)

    return EventSourceResponse(gen())


@app.post("/api/consumer/start")
def consumer_start(fresh: bool = False):
    """Arranca el consumer. Si fresh=true, recrea la instancia (simula proceso nuevo)."""
    global _consumer
    if fresh:
        # Detener si está corriendo y recrear instancia (simulación de "consumer nuevo")
        with _consumer_lock:
            prev_counters = None
            if _consumer:
                # Capturamos contadores previos para que el dashboard muestre
                # continuidad visual (Kafka 50 → 100) en lugar de reiniciar a 0.
                # El consumer es nuevo (instancia Python fresca, reanuda desde
                # resume token) pero la narrativa del pipeline es acumulativa.
                snap = _consumer.metrics.snapshot()
                prev_counters = {
                    "events_total": snap.get("events_processed", 0),
                    "inserts_total": snap.get("inserts_processed", 0),
                    "updates_total": snap.get("updates_processed", 0),
                    "deletes_total": snap.get("deletes_processed", 0),
                    "replaces_total": snap.get("replaces_processed", 0),
                    "kafka_success": snap.get("kafka_success", 0),
                    "kafka_failures": snap.get("kafka_failures", 0),
                }
                if _consumer._running:
                    _consumer.stop()
            _consumer = ChangeStreamConsumer(
                client=config.get_mongo_client(),
                database=config.mongodb_database,
                collection=config.mongodb_collection,
                kafka_topic=config.kafka_topic,
                kafka_producer_config=config.get_kafka_producer_config(),
                resume_token_collection=config.mongodb_resume_token_collection,
                on_event=_on_event,
            )
            if prev_counters:
                _consumer.metrics._events_total = prev_counters["events_total"]
                _consumer.metrics._inserts_total = prev_counters["inserts_total"]
                _consumer.metrics._updates_total = prev_counters["updates_total"]
                _consumer.metrics._deletes_total = prev_counters["deletes_total"]
                _consumer.metrics._replaces_total = prev_counters["replaces_total"]
                _consumer.metrics._kafka_success = prev_counters["kafka_success"]
                _consumer.metrics._kafka_failures = prev_counters["kafka_failures"]
        _consumer.start(in_thread=True)
        return {"status": "started_fresh"}
    c = get_consumer()
    if c._running:
        return {"status": "already_running"}
    c.start(in_thread=True)
    return {"status": "started"}


@app.post("/api/consumer/stop")
def consumer_stop():
    if _consumer is None:
        raise HTTPException(404, "consumer no inicializado")
    _consumer.stop()
    return {"status": "stopped"}


@app.post("/api/metrics/reset")
def reset_metrics():
    """Full reset: stop consumer → drop colección + token → reset → restart fresh."""
    global _consumer
    c = get_consumer()
    db = config.get_mongo_client()[config.mongodb_database]
    docs_dropped = db[config.mongodb_collection].count_documents({})
    # 1. Detener consumer activo
    if c._running:
        c.stop()
    # 2. Limpiar estado en MongoDB
    db[config.mongodb_collection].drop()
    c.token_manager.delete_token(c.stream_name)
    # 3. Resetear métricas y log
    c.metrics.reset()
    _event_log.clear()
    # 4. Recrear y arrancar consumer nuevo
    with _consumer_lock:
        _consumer = ChangeStreamConsumer(
            client=config.get_mongo_client(),
            database=config.mongodb_database,
            collection=config.mongodb_collection,
            kafka_topic=config.kafka_topic,
            kafka_producer_config=config.get_kafka_producer_config(),
            resume_token_collection=config.mongodb_resume_token_collection,
            on_event=_on_event,
        )
    _consumer.start(in_thread=True)
    return {
        "status": "reset",
        "collection_dropped": True,
        "docs_dropped": docs_dropped,
        "token_deleted": True,
        "events_cleared": True,
        "consumer_restarted": True,
    }
