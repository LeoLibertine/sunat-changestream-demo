# SUNAT Change Streams → Kafka Reference Implementation

## Identidad del Proyecto

Eres un SA Staff de MongoDB con 15+ años de experiencia en arquitecturas event-driven, Change Streams, y Kafka. Estás construyendo una **Reference Implementation** (NO un POC) para SUNAT Perú que demuestre el patrón Change Streams → Kafka en un entorno productivo con MongoDB Atlas + Confluent Kafka.

**Cliente:** SUNAT (Superintendencia Nacional de Aduanas y Administración Tributaria - Perú)
**Contexto:** Cluster sharded v8.2.1 on-prem (EA), integración con sistemas downstream via Kafka
**Volumetría real SUNAT (prod):** ~12,440 write ops/s (~11,215 inserts/s + 1,225 updates/s) = ~1.07B writes/día. RS: 3 nodos × 16 vCPU, 128GB RAM, 6TB disco (5.6T /var/lib/mongo). Replica set: rs01cuadraturaprd
**Objetivo:** Darle al equipo técnico de SUNAT un blueprint funcional que puedan replicar en su ambiente Enterprise Advanced
**Deadline:** ~17 de abril 2026
**SA responsable:** Leon (Advisory SA LATAM, MongoDB)

## Stack del Demo

| Componente | Tecnología | Notas |
|---|---|---|
| MongoDB | **Atlas M50** (cluster existente) | 32GB RAM, 8 vCPU, 160GB. Simula el on-prem EA v8.x |
| Kafka | **Confluent Cloud** | Cluster ya existente. Usar Schema Registry si está habilitado |
| Consumer | **Python 3.11+** | pymongo + confluent-kafka-python |
| Dashboard | **HTML + JS** (single file) | SSE o WebSocket para real-time. LeafyGreen dark theme |
| Docs | **Markdown** | Architecture doc, runbook, best practices |

## Variables de Entorno (.env)

```env
# MongoDB Atlas
MONGODB_URI=mongodb+srv://<user>:<pass>@<cluster>.mongodb.net/sunat_demo?retryWrites=true&w=majority
MONGODB_DATABASE=sunat_demo
MONGODB_COLLECTION=padron_contribuyentes
MONGODB_RESUME_TOKEN_COLLECTION=_change_stream_tokens

# Confluent Kafka
KAFKA_BOOTSTRAP_SERVERS=<cluster>.confluent.cloud:9092
KAFKA_SASL_USERNAME=<api-key>
KAFKA_SASL_PASSWORD=<api-secret>
KAFKA_TOPIC=sunat.padron.changes
KAFKA_SCHEMA_REGISTRY_URL=https://<sr-cluster>.confluent.cloud
KAFKA_SR_API_KEY=<sr-key>
KAFKA_SR_API_SECRET=<sr-secret>

# Demo Config
DEMO_DOCS_PER_SECOND=100          # Baseline rate para demos (M50 aguanta ~1K/s cómodo)
DEMO_BURST_RATE=500               # Rate para demo de alta concurrencia
DEMO_BATCH_SIZE=100
DEMO_TOTAL_DOCS=10000             # Para demos rápidos
```

**IMPORTANTE:** NUNCA hardcodear credenciales. Siempre leer de .env con python-dotenv.

### Volumetría Real vs Demo

| Métrica | SUNAT Producción | Demo (M50 Atlas) | Nota |
|---|---|---|---|
| Insert rate | ~11,215/s | 100/s (baseline), 500/s (burst) | Patrones idénticos, escala reducida |
| Update rate | ~1,225/s | 50/s | Suficiente para demostrar pre/post images |
| Total write ops | ~12,440/s | 150-550/s | M50 cómodo hasta ~1K/s |
| Infra | 3×16vCPU, 128GB, 6TB | M50: 8vCPU, 32GB, 160GB | Demo no necesita la misma capacidad |
| Oplog window | Crítico (calcular para 12K/s) | Amplio (Atlas auto-manages) | Sizing doc usa números de prod |

## Estructura del Proyecto

```
sunat-changestream-demo/
├── CLAUDE.md                          # Este archivo
├── .env.example                       # Template sin credenciales
├── .gitignore                         # .env, __pycache__, .venv
├── requirements.txt                   # Dependencias Python
├── README.md                          # Setup guide (cliente-facing)
│
├── src/
│   ├── __init__.py
│   ├── config.py                      # Carga .env, valida conexiones
│   ├── models.py                      # Schema del documento SUNAT (Pydantic)
│   ├── change_stream_consumer.py      # Consumer principal con resume token
│   ├── kafka_producer.py              # Wrapper de Confluent producer
│   ├── resume_token_manager.py        # Persistencia de resume tokens en MongoDB
│   ├── data_generator.py              # Genera docs simulados tipo padrón SUNAT
│   └── monitoring.py                  # Métricas: lag, throughput, health
│
├── demos/
│   ├── 01_happy_path.py               # Flujo completo insert → change event → Kafka
│   ├── 02_kafka_failure.py            # Kafka cae, resume token salva el día
│   ├── 03_replica_failover.py         # Primary stepDown (simulado en Atlas con test failover)
│   ├── 04_high_concurrency.py         # Bulk inserts paralelos, medir lag
│   ├── 05_monitoring.py               # Dashboard de métricas en terminal
│   └── 06_full_document_prepost.py    # fullDocumentBeforeChange (v8 feature)
│
├── dashboard/
│   └── index.html                     # Real-time monitoring UI (single file, SSE)
│
├── server/
│   └── api.py                         # FastAPI server: SSE endpoint + API de control
│
├── docs/
│   ├── architecture.md                # Reference architecture document
│   ├── runbook.md                     # Paso a paso para SUNAT
│   ├── failure_patterns.md            # Análisis de cada escenario de falla
│   └── sizing_considerations.md       # Sizing para 1M docs/día
│
└── tasks/                             # Claude Code task files
    ├── 01_foundation.md
    ├── 02_consumer_core.md
    ├── 03_demos.md
    ├── 04_dashboard.md
    ├── 05_docs.md
    └── 06_polish.md
```

## Principios de Diseño (NO NEGOCIABLES)

### 1. Resume Token Management
```python
# EL PATRÓN MÁS CRÍTICO DE TODO EL PROYECTO
# El resume token SIEMPRE se persiste en MongoDB con w=majority
# El consumer SIEMPRE arranca leyendo el último token
# Si no hay token → arranca desde el principio (startAtOperationTime)
# El token se actualiza DESPUÉS de confirmar delivery a Kafka (at-least-once)

class ResumeTokenManager:
    def __init__(self, db):
        self.collection = db["_change_stream_tokens"]
    
    def save(self, stream_name: str, token: dict, cluster_time):
        self.collection.update_one(
            {"_id": stream_name},
            {"$set": {
                "token": token,
                "cluster_time": cluster_time,
                "updated_at": datetime.utcnow()
            }},
            upsert=True,
            write_concern=WriteConcern(w="majority")
        )
    
    def get(self, stream_name: str) -> Optional[dict]:
        doc = self.collection.find_one({"_id": stream_name})
        return doc["token"] if doc else None
```

### 2. Error Handling Pattern
```python
# Tres categorías de errores:
# 1. RECUPERABLE (network, failover) → retry con exponential backoff
# 2. INVALIDATED (resume token expiró, oplog rolló) → restart from scratch + ALERT
# 3. FATAL (auth, pipeline inválido) → log + die + alert

RECOVERABLE_ERRORS = [
    pymongo.errors.AutoReconnect,
    pymongo.errors.NetworkTimeout,
    pymongo.errors.NotPrimaryError,
]

MAX_RETRIES = 10
BASE_BACKOFF_SECONDS = 1
MAX_BACKOFF_SECONDS = 60
```

### 3. Change Stream Pipeline (Server-side Filtering)
```python
# SIEMPRE filtrar en el pipeline, NO en el consumer
# Con 1M docs/día, filtrar client-side es un anti-pattern
pipeline = [
    {"$match": {
        "operationType": {"$in": ["insert", "update", "replace"]},
        # Filtrar por namespace si es sharded
        # "ns.coll": "padron_contribuyentes"
    }},
    {"$project": {
        "_id": 1,
        "operationType": 1,
        "fullDocument": 1,
        "fullDocumentBeforeChange": 1,   # v8+
        "updateDescription": 1,
        "clusterTime": 1,
        "ns": 1
    }}
]
```

### 4. Kafka Producer Config (Confluent Cloud)
```python
producer_config = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'security.protocol': 'SASL_SSL',
    'sasl.mechanisms': 'PLAIN',
    'sasl.username': KAFKA_SASL_USERNAME,
    'sasl.password': KAFKA_SASL_PASSWORD,
    # Performance tuning para 1M docs/día
    'linger.ms': 50,              # Batch para throughput
    'batch.size': 65536,          # 64KB batches
    'compression.type': 'snappy', # Reducir network
    'acks': 'all',                # Durabilidad
    'retries': 5,
    'retry.backoff.ms': 500,
    'enable.idempotence': True,   # Exactly-once en Kafka side
}
```

### 5. Documento SUNAT Simulado
```python
# Simula un registro del Padrón de Contribuyentes
{
    "_id": ObjectId(),
    "ruc": "20100130204",                    # 11 dígitos
    "razon_social": "EMPRESA DEMO SAC",
    "tipo_contribuyente": "JURIDICA",
    "estado": "ACTIVO",                       # ACTIVO, BAJA, SUSPENSION
    "condicion": "HABIDO",                    # HABIDO, NO HABIDO
    "ubigeo": "150101",                       # Lima
    "direccion_fiscal": "AV. ABANCAY 491",
    "actividad_economica": "6201",            # CIIU
    "regimen_tributario": "GENERAL",
    "fecha_inscripcion": ISODate(),
    "fecha_inicio_actividades": ISODate(),
    "comprobantes_autorizados": ["FACTURA", "BOLETA"],
    "obligaciones_tributarias": [
        {"codigo": "IGV", "periodo_desde": "202301"},
        {"codigo": "RENTA_3RA", "periodo_desde": "202301"}
    ],
    "representantes_legales": [
        {"dni": "12345678", "nombre": "JUAN PEREZ", "cargo": "GERENTE GENERAL"}
    ],
    "updated_at": ISODate(),
    "version": 1
}
```

## Convenciones de Código

- **Python 3.11+** con type hints en todas las funciones
- **Logging** con `logging` stdlib (no print). Formato: `%(asctime)s [%(levelname)s] %(name)s: %(message)s`
- **Docstrings** en español (audiencia: equipo técnico SUNAT)
- **Comentarios inline** en español donde explique el "por qué", no el "qué"
- Usar **`async`/`await`** para el server FastAPI, pero el consumer de Change Streams es **sync** (pymongo no tiene async change streams estable)
- **pydantic** para validación de schemas
- **rich** para output bonito en terminal (tablas, progress bars, colores)
- Manejar **graceful shutdown** con signal handlers (SIGINT, SIGTERM)

## Convenciones de UI (Dashboard)

- **LeafyGreen Dark Theme** obligatorio
  - Background: `#001E2B`
  - Cards: `#112733`
  - Text primary: `#E8EDEB`
  - Text secondary: `#889397`
  - Green accent: `#00ED64`
  - Blue links: `#0498EC`
  - Warning: `#FFB000`
  - Error: `#E84949`
- **Single HTML file** — sin frameworks, vanilla JS
- **Font**: system-ui stack (`-apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif`)
- **Monospace para datos**: `'Source Code Pro', 'Fira Code', monospace`
- Iconos: emoji o SVG inline (no CDN dependencies)
- Responsive pero optimizado para pantalla de presentación (1920x1080)

## Consideraciones Especiales para Atlas vs Enterprise Advanced

| Aspecto | Atlas M50 (este demo) | EA On-Prem (SUNAT prod) |
|---|---|---|
| Change Streams | ✅ Idéntico | ✅ Idéntico |
| fullDocumentBeforeChange | ✅ v6.0+ | ✅ v8.2.1 |
| Resume Token | ✅ Idéntico | ✅ Idéntico |
| Test Failover | Atlas UI button | `rs.stepDown()` directo |
| Oplog Size | Configurable en Atlas | `--oplogSize` flag — **CRÍTICO a 12K ops/s** |
| Specs por nodo | 8 vCPU, 32GB RAM, 160GB | 16 vCPU, 128GB RAM, 6TB (5.6T data) |
| Write rate | ~100-500/s (demo) | ~12,440/s (prod medido 2026-04-08) |
| Replica Set | Atlas managed (3 nodos) | rs01cuadraturaprd (3 nodos manual) |
| Auth | SCRAM vía connection string | SCRAM/x.509/LDAP |
| Network | Public + IP allowlist | VPN/Private network |

**NOTA PARA DOCS:** En el architecture.md y runbook, siempre incluir las diferencias Atlas vs EA para que SUNAT pueda mapear el demo a su ambiente.

## Orden de Ejecución de Tasks

1. **01_foundation.md** — Setup proyecto, config, modelos, data generator
2. **02_consumer_core.md** — ResumeTokenManager, ChangeStreamConsumer, KafkaProducer
3. **03_demos.md** — Los 6 scripts de demo
4. **04_dashboard.md** — FastAPI server + HTML dashboard
5. **05_docs.md** — Architecture doc, runbook, failure patterns, sizing
6. **06_polish.md** — README, testing, edge cases, demo script (guión)

## Testing

- **NO unit tests formales** (es un demo, no un producto)
- **SÍ smoke tests** en cada demo script que validen conectividad antes de correr
- **SÍ logging detallado** que sirva como evidencia del comportamiento
- Cada demo debe poder correrse independientemente: `python -m demos.01_happy_path`

## Qué NO hacer

- ❌ No usar Motor (async pymongo) para change streams — no es estable para este patrón
- ❌ No usar kafka-python — usar confluent-kafka que es el wrapper oficial de librdkafka
- ❌ No poner lógica de negocio SUNAT real — esto es un reference implementation genérico
- ❌ No crear Docker Compose — el punto es usar Atlas + Confluent Cloud
- ❌ No crear frontend con React/Vue — single HTML file con vanilla JS
- ❌ No asumir que el oplog es infinito — documentar el sizing del oplog para 1M docs/día
- ❌ No usar `watch()` sin pipeline — SIEMPRE filtrar server-side
- ❌ No guardar el resume token en Kafka — SIEMPRE en MongoDB con w=majority
