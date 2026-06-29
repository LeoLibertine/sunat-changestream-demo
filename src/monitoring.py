"""Recolector thread-safe de métricas del consumer."""
from __future__ import annotations

import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Deque, Optional


class MetricsCollector:
    """Métricas rolling de los últimos 60 segundos para el consumer."""

    WINDOW_SECONDS = 60

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events_ts: Deque[float] = deque()
        self._kafka_latencies: Deque[float] = deque()
        self._kafka_success = 0
        self._kafka_failures = 0
        self._events_total = 0
        self._inserts_total = 0
        self._updates_total = 0
        self._deletes_total = 0
        self._replaces_total = 0
        self._errors_total = 0
        self._errors_recent: Deque[dict] = deque(maxlen=10)
        self._last_event_time: Optional[datetime] = None
        self._last_cluster_time: Optional[int] = None
        self._start_time = time.time()
        self._status = "starting"
        self._retry_count = 0
        self._resume_token_updated_at: Optional[float] = None

    def _trim(self, dq: Deque[float], now: float) -> None:
        while dq and now - dq[0] > self.WINDOW_SECONDS:
            dq.popleft()

    def record_event(
        self,
        cluster_time_seconds: Optional[int] = None,
        op_type: Optional[str] = None,
    ) -> None:
        with self._lock:
            now = time.time()
            self._events_ts.append(now)
            self._trim(self._events_ts, now)
            self._events_total += 1
            if op_type == "insert":
                self._inserts_total += 1
            elif op_type == "update":
                self._updates_total += 1
            elif op_type == "delete":
                self._deletes_total += 1
            elif op_type == "replace":
                self._replaces_total += 1
            self._last_event_time = datetime.now(timezone.utc)
            self._last_cluster_time = cluster_time_seconds

    def record_kafka_delivery(self, success: bool, latency_ms: float) -> None:
        with self._lock:
            now = time.time()
            self._kafka_latencies.append(latency_ms)
            if len(self._kafka_latencies) > 200:
                self._kafka_latencies.popleft()
            if success:
                self._kafka_success += 1
            else:
                self._kafka_failures += 1
            self._trim(self._events_ts, now)

    def record_error(self, error_type: str, message: str = "") -> None:
        with self._lock:
            self._errors_total += 1
            self._errors_recent.append(
                {
                    "type": error_type,
                    "message": message[:200],
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )

    def set_status(self, status: str) -> None:
        with self._lock:
            self._status = status

    def set_retry_count(self, n: int) -> None:
        with self._lock:
            self._retry_count = n

    def set_resume_token_updated(self) -> None:
        with self._lock:
            self._resume_token_updated_at = time.time()

    def reset(self) -> None:
        with self._lock:
            self._events_ts.clear()
            self._kafka_latencies.clear()
            self._kafka_success = 0
            self._kafka_failures = 0
            self._events_total = 0
            self._inserts_total = 0
            self._updates_total = 0
            self._deletes_total = 0
            self._replaces_total = 0
            self._errors_total = 0
            self._errors_recent.clear()
            self._last_event_time = None
            self._last_cluster_time = None
            self._retry_count = 0
            self._resume_token_updated_at = None
            self._start_time = time.time()

    def snapshot(self) -> dict:
        with self._lock:
            now = time.time()
            self._trim(self._events_ts, now)
            eps = len(self._events_ts) / self.WINDOW_SECONDS
            avg_latency = (
                sum(self._kafka_latencies) / len(self._kafka_latencies)
                if self._kafka_latencies
                else 0.0
            )
            total_kafka = self._kafka_success + self._kafka_failures
            success_rate = (self._kafka_success / total_kafka * 100) if total_kafka else 100.0
            lag_seconds = 0.0
            if self._last_cluster_time:
                lag_seconds = max(0.0, time.time() - self._last_cluster_time)
            token_age = (
                now - self._resume_token_updated_at if self._resume_token_updated_at else None
            )
            return {
                "status": self._status,
                "events_processed": self._events_total,
                "inserts_processed": self._inserts_total,
                "updates_processed": self._updates_total,
                "deletes_processed": self._deletes_total,
                "replaces_processed": self._replaces_total,
                "events_per_second": round(eps, 2),
                "kafka_success": self._kafka_success,
                "kafka_failures": self._kafka_failures,
                "kafka_success_rate": round(success_rate, 2),
                "kafka_avg_latency_ms": round(avg_latency, 2),
                "errors_total": self._errors_total,
                "errors_recent": list(self._errors_recent),
                "last_event_time": self._last_event_time.isoformat()
                if self._last_event_time
                else None,
                "lag_seconds": round(lag_seconds, 2),
                "resume_token_age_seconds": round(token_age, 2) if token_age is not None else None,
                "retry_count": self._retry_count,
                "uptime_seconds": round(now - self._start_time, 1),
            }
