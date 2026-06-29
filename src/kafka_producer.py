"""Wrapper sobre confluent-kafka con serialización BSON-aware."""
from __future__ import annotations

import base64
import json
import logging
import threading
import time
from datetime import datetime
from typing import Optional

from bson import Decimal128, ObjectId
from bson.binary import Binary
from bson.timestamp import Timestamp
from confluent_kafka import KafkaError, Producer

logger = logging.getLogger("sunat.kafka")


class BSONJSONEncoder(json.JSONEncoder):
    """Encoder JSON que maneja todos los tipos BSON especiales."""

    def default(self, o):
        if isinstance(o, ObjectId):
            return str(o)
        if isinstance(o, datetime):
            return o.isoformat()
        if isinstance(o, Timestamp):
            return {"t": o.time, "i": o.inc}
        if isinstance(o, Decimal128):
            return str(o)
        if isinstance(o, Binary):
            return base64.b64encode(bytes(o)).decode("ascii")
        if isinstance(o, bytes):
            return base64.b64encode(o).decode("ascii")
        return super().default(o)


def serialize_event(event: dict) -> bytes:
    return json.dumps(event, cls=BSONJSONEncoder, ensure_ascii=False).encode("utf-8")


class KafkaProducerWrapper:
    def __init__(self, config: dict, on_metric=None) -> None:
        self.producer = Producer(config)
        self.sent = 0
        self.errors = 0
        self._inflight_start: dict = {}
        self._on_metric = on_metric
        # Background poll thread: drena delivery callbacks aún cuando no hay
        # nuevos produces. Sin esto, los acks quedan en cola si el flujo
        # de change events se detiene.
        self._poll_stop = threading.Event()
        self._poll_thread = threading.Thread(target=self._poll_loop, daemon=True, name="kafka-poll")
        self._poll_thread.start()

    def _poll_loop(self) -> None:
        while not self._poll_stop.is_set():
            try:
                self.producer.poll(0.1)
            except Exception:
                pass

    def _delivery_callback(self, err: Optional[KafkaError], msg) -> None:
        key = (msg.topic(), msg.partition(), msg.offset())
        start = self._inflight_start.pop(id(msg), None)
        latency_ms = (time.time() - start) * 1000 if start else 0.0
        if err is not None:
            self.errors += 1
            logger.error("Kafka delivery failed: %s", err)
            if self._on_metric:
                self._on_metric(False, latency_ms, str(err))
        else:
            self.sent += 1
            if self._on_metric:
                self._on_metric(True, latency_ms, None)

    def produce(self, topic: str, key: Optional[str], value: dict) -> None:
        payload = serialize_event(value)
        msg_id = object()
        self._inflight_start[id(msg_id)] = time.time()
        try:
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8") if key else None,
                value=payload,
                on_delivery=self._delivery_callback,
            )
        except BufferError:
            logger.warning("Kafka producer buffer full, polling para drenar...")
            self.producer.poll(1)
            self.producer.produce(
                topic=topic,
                key=key.encode("utf-8") if key else None,
                value=payload,
                on_delivery=self._delivery_callback,
            )
        self.producer.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self.producer.flush(timeout)

    def close(self) -> None:
        self._poll_stop.set()
        try:
            self._poll_thread.join(timeout=2)
        except Exception:
            pass
