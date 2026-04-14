"""Carga y validación de configuración desde .env.

Expone un singleton `config` con conexiones a MongoDB Atlas y Confluent Kafka.
"""
from __future__ import annotations

import logging
import os
import sys
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import PyMongoError
from rich.console import Console
from rich.logging import RichHandler
from rich.table import Table

load_dotenv()

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(message)s",
    datefmt="[%X]",
    handlers=[RichHandler(rich_tracebacks=True, show_path=False)],
)
logger = logging.getLogger("sunat")

_console = Console()


REQUIRED_VARS = [
    "MONGODB_URI",
    "MONGODB_DATABASE",
    "MONGODB_COLLECTION",
    "MONGODB_RESUME_TOKEN_COLLECTION",
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_TOPIC",
]


@dataclass
class Config:
    mongodb_uri: str
    mongodb_database: str
    mongodb_collection: str
    mongodb_resume_token_collection: str
    kafka_bootstrap_servers: str
    kafka_sasl_username: str
    kafka_sasl_password: str
    kafka_topic: str
    demo_docs_per_second: int
    demo_burst_rate: int
    demo_batch_size: int
    demo_total_docs: int
    dashboard_host: str
    dashboard_port: int

    _mongo_client: Optional[MongoClient] = None

    @classmethod
    def load(cls) -> "Config":
        missing = [v for v in REQUIRED_VARS if not os.environ.get(v)]
        if missing:
            logger.error("Variables de entorno faltantes: %s", missing)
            sys.exit(1)
        return cls(
            mongodb_uri=os.environ["MONGODB_URI"],
            mongodb_database=os.environ["MONGODB_DATABASE"],
            mongodb_collection=os.environ["MONGODB_COLLECTION"],
            mongodb_resume_token_collection=os.environ["MONGODB_RESUME_TOKEN_COLLECTION"],
            kafka_bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            kafka_sasl_username=os.environ["KAFKA_SASL_USERNAME"],
            kafka_sasl_password=os.environ["KAFKA_SASL_PASSWORD"],
            kafka_topic=os.environ["KAFKA_TOPIC"],
            demo_docs_per_second=int(os.environ.get("DEMO_DOCS_PER_SECOND", "100")),
            demo_burst_rate=int(os.environ.get("DEMO_BURST_RATE", "500")),
            demo_batch_size=int(os.environ.get("DEMO_BATCH_SIZE", "100")),
            demo_total_docs=int(os.environ.get("DEMO_TOTAL_DOCS", "10000")),
            dashboard_host=os.environ.get("DASHBOARD_HOST", "0.0.0.0"),
            dashboard_port=int(os.environ.get("DASHBOARD_PORT", "8000")),
        )

    def get_mongo_client(self) -> MongoClient:
        if self._mongo_client is None:
            self._mongo_client = MongoClient(
                self.mongodb_uri, serverSelectionTimeoutMS=10000, appname="sunat-changestream-demo"
            )
        return self._mongo_client

    def get_kafka_producer_config(self) -> dict:
        return {
            "bootstrap.servers": self.kafka_bootstrap_servers,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": self.kafka_sasl_username,
            "sasl.password": self.kafka_sasl_password,
            "linger.ms": 50,
            "batch.size": 65536,
            "compression.type": "snappy",
            "acks": "all",
            "retries": 5,
            "retry.backoff.ms": 500,
            "enable.idempotence": True,
            "client.id": "sunat-cs-producer",
        }

    def health_check(self) -> dict:
        """Verifica conectividad a MongoDB y Kafka. Retorna dict status."""
        from confluent_kafka.admin import AdminClient

        result = {"mongodb": False, "kafka": False, "details": {}}
        try:
            self.get_mongo_client().admin.command("ping")
            result["mongodb"] = True
        except PyMongoError as e:
            result["details"]["mongodb_error"] = str(e)
        try:
            md = AdminClient(self.get_kafka_producer_config()).list_topics(timeout=10)
            result["kafka"] = True
            result["details"]["kafka_brokers"] = len(md.brokers)
            result["details"]["kafka_topic_exists"] = self.kafka_topic in md.topics
        except Exception as e:
            result["details"]["kafka_error"] = str(e)
        return result

    def print_status(self) -> None:
        h = self.health_check()
        table = Table(title="SUNAT CS Demo — Conexiones", show_header=True, header_style="bold green")
        table.add_column("Componente")
        table.add_column("Estado")
        table.add_column("Detalle")
        table.add_row(
            "MongoDB Atlas",
            "[green]✓ OK[/green]" if h["mongodb"] else "[red]✗ FAIL[/red]",
            self.mongodb_uri.split("@")[-1].split("/")[0],
        )
        table.add_row(
            "Confluent Kafka",
            "[green]✓ OK[/green]" if h["kafka"] else "[red]✗ FAIL[/red]",
            f"{h['details'].get('kafka_brokers', '?')} brokers, topic '{self.kafka_topic}' "
            f"{'existe' if h['details'].get('kafka_topic_exists') else 'NO existe'}",
        )
        _console.print(table)
        if not (h["mongodb"] and h["kafka"]):
            _console.print(f"[red]Errores:[/red] {h['details']}")


config = Config.load()


if __name__ == "__main__":
    config.print_status()
