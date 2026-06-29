"""Persistencia de resume tokens en MongoDB con write concern majority.

Patrón crítico: el token se guarda DESPUÉS de confirmar delivery a Kafka.
Esto garantiza at-least-once delivery (puede haber duplicados, nunca pérdida).
"""
from __future__ import annotations

import logging
import socket
from datetime import datetime, timezone
from typing import List, Optional

from pymongo.collection import Collection
from pymongo.database import Database
from pymongo.write_concern import WriteConcern

logger = logging.getLogger("sunat.resume_token")


class ResumeTokenManager:
    def __init__(self, db: Database, collection_name: str = "_change_stream_tokens") -> None:
        self.db = db
        self.collection_name = collection_name
        self.collection: Collection = db.get_collection(
            collection_name, write_concern=WriteConcern(w="majority")
        )
        self._ensure_index()

    def _ensure_index(self) -> None:
        try:
            self.collection.create_index("updated_at", expireAfterSeconds=7 * 24 * 3600)
        except Exception as e:
            logger.warning("No se pudo crear índice TTL: %s", e)

    def save_token(
        self,
        stream_name: str,
        token: dict,
        cluster_time_seconds: Optional[int] = None,
        kafka_offset: Optional[int] = None,
        events_processed: int = 0,
    ) -> None:
        self.collection.update_one(
            {"_id": stream_name},
            {
                "$set": {
                    "token": token,
                    "cluster_time": cluster_time_seconds,
                    "kafka_offset": kafka_offset,
                    "updated_at": datetime.now(timezone.utc),
                    "consumer_host": socket.gethostname(),
                    "events_processed": events_processed,
                }
            },
            upsert=True,
        )

    def get_token(self, stream_name: str) -> Optional[dict]:
        doc = self.collection.find_one({"_id": stream_name})
        return doc["token"] if doc and "token" in doc else None

    def get_stats(self, stream_name: str) -> Optional[dict]:
        return self.collection.find_one({"_id": stream_name})

    def delete_token(self, stream_name: str) -> None:
        logger.warning("Eliminando resume token para stream '%s' (reset manual)", stream_name)
        self.collection.delete_one({"_id": stream_name})

    def list_all(self) -> List[dict]:
        return list(self.collection.find({}))
