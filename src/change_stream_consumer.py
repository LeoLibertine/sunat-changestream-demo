"""ChangeStreamConsumer: orquesta change stream → Kafka con resume tokens.

Este es el patrón que SUNAT debe replicar en su ambiente Enterprise Advanced.
Maneja:
- Resume tokens persistidos en MongoDB w=majority
- Reintentos con exponential backoff en errores recuperables
- Detección de stream invalidado (oplog rolled, token expirado)
- Graceful shutdown con SIGINT/SIGTERM
- Métricas thread-safe vía MetricsCollector
"""
from __future__ import annotations

import logging
import signal
import threading
import time
from typing import Callable, List, Optional

import pymongo
from pymongo import MongoClient

from .kafka_producer import KafkaProducerWrapper
from .monitoring import MetricsCollector
from .resume_token_manager import ResumeTokenManager

logger = logging.getLogger("sunat.consumer")

RECOVERABLE_ERRORS = (
    pymongo.errors.AutoReconnect,
    pymongo.errors.NetworkTimeout,
    pymongo.errors.NotPrimaryError,
    pymongo.errors.ConnectionFailure,
)

INVALIDATED_CODES = {136, 260, 280, 286}

DEFAULT_PIPELINE = [
    {"$match": {"operationType": {"$in": ["insert", "update", "replace", "delete"]}}},
]


class ChangeStreamConsumer:
    def __init__(
        self,
        client: MongoClient,
        database: str,
        collection: str,
        kafka_topic: str,
        kafka_producer_config: dict,
        stream_name: Optional[str] = None,
        resume_token_collection: str = "_change_stream_tokens",
        pipeline: Optional[List[dict]] = None,
        full_document: str = "updateLookup",
        full_document_before_change: str = "whenAvailable",
        batch_size: int = 100,
        max_await_time_ms: int = 1000,
        max_retries: int = 10,
        on_event: Optional[Callable[[dict], None]] = None,
    ) -> None:
        self.client = client
        self.db = client[database]
        self.collection = self.db[collection]
        self.kafka_topic = kafka_topic
        self.stream_name = stream_name or f"{database}.{collection}"
        self.pipeline = pipeline or DEFAULT_PIPELINE
        self.full_document = full_document
        self.full_document_before_change = full_document_before_change
        self.batch_size = batch_size
        self.max_await_time_ms = max_await_time_ms
        self.max_retries = max_retries
        self.on_event = on_event

        self.metrics = MetricsCollector()
        self.token_manager = ResumeTokenManager(self.db, resume_token_collection)
        self.producer = KafkaProducerWrapper(
            kafka_producer_config, on_metric=self._on_kafka_metric
        )

        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._retry_count = 0
        self._last_success_time = time.time()
        # Signaled tras establecer el primer change stream watch() exitosamente.
        # Permite a callers (ej. /api/consumer/start) esperar a que el stream
        # esté REALMENTE listo antes de retornar — evita race con inserts tempranos.
        self._stream_ready = threading.Event()

    def _on_kafka_metric(self, success: bool, latency_ms: float, err_msg: Optional[str]) -> None:
        self.metrics.record_kafka_delivery(success, latency_ms)
        if not success and err_msg:
            self.metrics.record_error("kafka_delivery", err_msg)

    def _build_watch_kwargs(self, resume_token: Optional[dict]) -> dict:
        kw: dict = {
            "pipeline": self.pipeline,
            "full_document": self.full_document,
            "batch_size": self.batch_size,
            "max_await_time_ms": self.max_await_time_ms,
        }
        try:
            kw["full_document_before_change"] = self.full_document_before_change
        except Exception:
            pass
        if resume_token:
            kw["resume_after"] = resume_token
        return kw

    def _process_event(self, change: dict) -> None:
        op = change.get("operationType")
        doc_id = str(change.get("documentKey", {}).get("_id", ""))
        cluster_time = change.get("clusterTime")
        cluster_time_seconds = cluster_time.time if cluster_time else None
        ns = change.get("ns", {})
        namespace = f"{ns.get('db','')}.{ns.get('coll','')}"

        kafka_payload = {
            "schema_version": 1,
            "source": "mongodb-change-stream",
            "operation": op,
            "namespace": namespace,
            "document_id": doc_id,
            "cluster_time": cluster_time_seconds,
            "full_document": change.get("fullDocument"),
            "full_document_before_change": change.get("fullDocumentBeforeChange"),
            "update_description": change.get("updateDescription"),
        }

        self.producer.produce(self.kafka_topic, key=doc_id, value=kafka_payload)
        self.producer.producer.poll(0)
        self.metrics.record_event(cluster_time_seconds, op_type=op)

        token = change.get("_id")
        if token:
            self.token_manager.save_token(
                self.stream_name,
                token,
                cluster_time_seconds=cluster_time_seconds,
                events_processed=self.metrics.snapshot()["events_processed"],
            )
            self.metrics.set_resume_token_updated()

        if self.on_event:
            try:
                self.on_event(
                    {
                        "operation": op,
                        "document_id": doc_id,
                        "namespace": namespace,
                        "cluster_time": cluster_time_seconds,
                        "full_document": change.get("fullDocument"),
                        "full_document_before_change": change.get("fullDocumentBeforeChange"),
                        "update_description": change.get("updateDescription"),
                    }
                )
            except Exception:
                pass

        if time.time() - self._last_success_time > 60:
            self._retry_count = 0
            self.metrics.set_retry_count(0)
        self._last_success_time = time.time()

    def _handle_recoverable_error(self, error: Exception) -> bool:
        self._retry_count += 1
        self.metrics.set_retry_count(self._retry_count)
        self.metrics.record_error("recoverable", str(error))
        if self._retry_count > self.max_retries:
            logger.error("Max retries (%d) excedido. Saliendo.", self.max_retries)
            return False
        backoff = min(60, 2 ** (self._retry_count - 1))
        logger.warning(
            "Error recuperable (%s). Retry %d/%d en %ds",
            type(error).__name__, self._retry_count, self.max_retries, backoff,
        )
        self.metrics.set_status("retrying")
        time.sleep(backoff)
        return True

    def _run_loop(self) -> None:
        self.metrics.set_status("running")
        while self._running:
            try:
                self._stream_ready.clear()
                resume_token = self.token_manager.get_token(self.stream_name)
                if resume_token:
                    logger.info("Reanudando change stream con token guardado")
                else:
                    logger.info("Iniciando change stream desde el final del oplog")

                with self.collection.watch(**self._build_watch_kwargs(resume_token)) as stream:
                    self.metrics.set_status("running")
                    self._stream_ready.set()
                    # try_next() en vez de `for change in stream` para que el
                    # loop chequee self._running en cada iteración. Sin esto,
                    # stop() no puede desbloquear el thread (el for-loop queda
                    # pegado en getMore indefinido) y el viejo consumer sigue
                    # procesando eventos en paralelo con el nuevo (fresh),
                    # adelantando el resume token y rompiendo demo2/failover.
                    while self._running:
                        change = stream.try_next()
                        if change is None:
                            continue
                        self._process_event(change)
            except RECOVERABLE_ERRORS as e:
                if not self._handle_recoverable_error(e):
                    break
            except pymongo.errors.OperationFailure as e:
                if e.code in INVALIDATED_CODES:
                    logger.warning("Stream invalidado (code=%s). Borrando token y reiniciando desde 'ahora'.", e.code)
                    self.metrics.record_error("invalidated", f"code={e.code}")
                    self.token_manager.delete_token(self.stream_name)
                    # No contamos invalidación contra retries — es operación intencional
                    # (drop colección, oplog roll). Backoff corto y seguir.
                    self.metrics.set_status("retrying")
                    time.sleep(1)
                    continue
                else:
                    logger.exception("Error fatal en change stream")
                    self.metrics.record_error("fatal", str(e))
                    self.metrics.set_status("error")
                    break
            except Exception as e:
                logger.exception("Error inesperado en change stream")
                self.metrics.record_error("fatal", str(e))
                if not self._running:
                    break
                if not self._handle_recoverable_error(e):
                    break
        self.metrics.set_status("stopped")

    def start(self, in_thread: bool = False, wait_ready_timeout: float = 10.0) -> bool:
        """Arranca el consumer. Si in_thread=True, bloquea hasta que el change
        stream esté ACTIVO (evita race con inserts inmediatos) o hasta
        wait_ready_timeout segundos. Devuelve True si el stream está listo."""
        if self._running:
            return self._stream_ready.is_set()
        self._stream_ready.clear()
        self._running = True
        if in_thread:
            self._thread = threading.Thread(target=self._run_loop, daemon=True, name="cs-consumer")
            self._thread.start()
            return self._stream_ready.wait(timeout=wait_ready_timeout)
        else:
            self._install_signal_handlers()
            self._run_loop()
            return True

    def stop(self, timeout: float = 5.0) -> None:
        logger.info("Shutdown solicitado, drenando producer...")
        self._running = False
        if self._thread:
            # Esperamos que el thread salga del for-change-in-stream ANTES de
            # cerrar el producer, sino el producer puede estar ocupado aún.
            self._thread.join(timeout)
        try:
            self.producer.flush(timeout)
        except Exception:
            logger.exception("Error en flush de Kafka")
        try:
            # CRÍTICO: cerrar el producer termina su poll thread y los threads
            # internos de librdkafka (rdk:main, rdk:broker-*). Sin esto cada
            # reset/fresh deja zombies que siguen leyendo el change stream en
            # paralelo y avanzando el resume token fuera de sincronía.
            self.producer.close()
        except Exception:
            logger.exception("Error al cerrar producer")
        self.metrics.set_status("stopped")
        logger.info("Consumer detenido. Stats: %s", self.metrics.snapshot())

    def _install_signal_handlers(self) -> None:
        def handler(signum, frame):
            logger.info("Señal %s recibida", signum)
            self.stop()
        try:
            signal.signal(signal.SIGINT, handler)
            signal.signal(signal.SIGTERM, handler)
        except ValueError:
            pass
