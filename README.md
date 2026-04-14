# SUNAT Change Streams → Kafka — Reference Implementation

Implementación de referencia del patrón **MongoDB Change Streams → Kafka** para SUNAT (Superintendencia Nacional de Aduanas y Administración Tributaria del Perú).

> **Volumetría objetivo:** ~~12K write ops/s · ~~1B writes/día (medido en `<customer-rs>` el [fecha de medición])

## Qué hay aquí

| Carpeta | Contenido |
|---|---|
| `src/` | Código del consumer: config, models, resume token manager, kafka producer, change stream consumer, monitoring, data generator |
| `server/` | FastAPI con SSE para el dashboard live |
| `dashboard/` | `index.html` single-file con LeafyGreen dark theme, sin dependencias externas |
| `demos/` | 7 demos ejecutables independientemente |
| `docs/` | Architecture, sizing, failure patterns, antipatterns, runbook, demo script |
| `deploy/` | Systemd unit para EC2 |
| `scripts/` | Smoke test de conectividad |

## Quick start

```bash
git clone https://github.com/LeoLibertine/sunat-changestream-demo.git
cd sunat-changestream-demo
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp env.example .env  # editar con MONGODB_URI y KAFKA_*
python -m src.config  # validar conexiones
uvicorn server.api:app --host 0.0.0.0 --port 8800
# Abrir http://localhost:8800/
```

Detalle completo en [`docs/runbook.md`](docs/runbook.md).

## Demos

```bash
python -m demos.01_happy_path             # Pipeline end-to-end
python -m demos.02_kafka_failure          # Resume token al rescate
python -m demos.03_replica_failover       # Failover del primary
python -m demos.04_high_concurrency       # 4 fases de carga
python -m demos.05_monitoring             # Live metrics terminal
python -m demos.06_full_document_prepost  # Pre/post images v6.0+
python -m demos.07_mongoimport_patterns   # mongoimport insert vs upsert
```

## Documentos

| Doc | Para qué |
|---|---|
| [`architecture.md`](docs/architecture.md) | Diseño del patrón, componentes, decisiones clave |
| [`sizing_considerations.md`](docs/sizing_considerations.md) | Cálculos basados en métricas reales SUNAT |
| [`failure_patterns.md`](docs/failure_patterns.md) | Comportamiento ante caída de Kafka, failover, oplog rolled |
| [`antipatterns.md`](docs/antipatterns.md) | 12 errores frecuentes y cómo evitarlos |
| [`runbook.md`](docs/runbook.md) | Setup + operación day-2 |
| [`demo_script.md`](docs/demo_script.md) | Guión de la sesión SUNAT |

## Stack

- **MongoDB** Atlas M50 (demo) → portable a Enterprise Advanced 8.x
- **Kafka** Confluent Cloud → portable a Confluent Platform / Apache Kafka
- **Python** 3.11 + `pymongo` + `confluent-kafka` + `fastapi`
- **Frontend** vanilla JS, single HTML file, LeafyGreen dark theme

## Garantías

- **At-least-once delivery** vía resume token persistido en MongoDB con `w=majority`
- **Cero pérdida** en failover de replica set
- **Cero pérdida** en caída transitoria de Kafka (mientras el oplog tenga ventana)
- **Idempotencia downstream** obligatoria: usar `document_id` como dedup key

## Cliente

SUNAT — Perú · Equipo SA: [MongoDB Solutions Architect] ([MongoDB SA contact])
