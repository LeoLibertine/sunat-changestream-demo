# Task 02: Consumer Core

## Objetivo
Construir las tres piezas centrales del pipeline: ResumeTokenManager, KafkaProducer wrapper, y el ChangeStreamConsumer que las orquesta.

## Entregables

### 1. `src/resume_token_manager.py`

**El componente más crítico del proyecto.** Si esto falla, se pierden eventos.

```python
class ResumeTokenManager:
    """
    Persiste resume tokens en MongoDB con WriteConcern majority.
    
    Patrón: El token se guarda DESPUÉS de confirmar delivery a Kafka.
    Esto garantiza at-least-once delivery (puede haber duplicados,
    nunca pérdida).
    
    Colección: _change_stream_tokens
    Schema del documento:
    {
        "_id": "stream_name",          # Identificador único del consumer
        "token": { resume token },     # El token opaco de MongoDB
        "cluster_time": Timestamp,     # Para diagnóstico
        "kafka_offset": int,           # Último offset confirmado en Kafka
        "updated_at": datetime,        # Para monitoreo de lag
        "consumer_host": str,          # Hostname del consumer (para debug multi-instance)
        "events_processed": int        # Counter total
    }
    """
```

Debe implementar:
- `save_token(stream_name, token, cluster_time, kafka_offset)` — upsert con w=majority
- `get_token(stream_name)` → Optional[dict] — recuperar último token
- `get_stats(stream_name)` → dict con metadata de monitoreo
- `delete_token(stream_name)` — para reset manual (con confirmación en logs)
- `list_all()` → lista de todos los streams registrados
- **Index TTL**: Crear un índice TTL en `updated_at` de 7 días para auto-cleanup de tokens huérfanos

### 2. `src/kafka_producer.py`

Wrapper sobre confluent-kafka que:
- Configura SASL_SSL para Confluent Cloud
- Implementa delivery callback con logging
- Serializa change events a JSON (con manejo de ObjectId, datetime, Timestamp)
- Método `produce(topic, key, value)` que:
  - Serializa el value
  - Usa el `_id` del documento como key (partition affinity)
  - Llama `poll(0)` después de cada produce para procesar callbacks
  - Retorna el offset si delivery fue exitoso
- Método `flush(timeout)` para garantizar delivery antes de shutdown
- Métricas: mensajes enviados, errores, latencia promedio de delivery
- **Custom JSON Encoder** que maneje:
  - `ObjectId` → string
  - `datetime` → ISO format string  
  - `Timestamp` → dict con `t` y `i`
  - `Decimal128` → string
  - `Binary` → base64 string

```python
class ChangeEventSerializer:
    """Serializa change events de MongoDB a JSON para Kafka."""
    
    @staticmethod
    def serialize(change_event: dict) -> bytes:
        """
        Convierte un change event a bytes JSON.
        Maneja todos los tipos BSON especiales.
        """
```

### 3. `src/change_stream_consumer.py`

El orquestador principal. Este es el componente que SUNAT va a replicar.

```python
class ChangeStreamConsumer:
    """
    Consumer de Change Streams con resume token management y Kafka delivery.
    
    Ciclo de vida:
    1. Inicializa → Lee último resume token
    2. Abre change stream (con o sin token)
    3. Por cada evento:
       a. Filtra/transforma
       b. Produce a Kafka
       c. Espera delivery confirmation
       d. Persiste resume token
    4. En error recuperable → retry con backoff
    5. En error fatal → log + shutdown graceful
    """
```

Debe implementar:

**Inicialización:**
- Recibe: MongoClient, database name, collection name, Kafka topic
- Crea ResumeTokenManager y KafkaProducer internamente
- Configura pipeline de change stream (del CLAUDE.md)
- Registra signal handlers para SIGINT/SIGTERM

**Pipeline configurable:**
```python
def __init__(self, ..., 
             pipeline: list = None,          # Custom pipeline
             full_document: str = "updateLookup",  # o "whenAvailable"
             full_document_before_change: str = "whenAvailable",  # v6.0+
             batch_size: int = 100,          # Cursor batch size
             max_await_time_ms: int = 1000): # Polling interval
```

**Loop principal:**
```python
def start(self):
    """
    Loop principal del consumer. Maneja tres niveles de error:
    - Nivel 1 (evento individual): Log + skip + continue
    - Nivel 2 (stream interrumpido, recuperable): Retry con backoff
    - Nivel 3 (fatal): Shutdown
    """
    while self._running:
        try:
            resume_token = self.token_manager.get_token(self.stream_name)
            watch_kwargs = self._build_watch_kwargs(resume_token)
            
            with self.collection.watch(**watch_kwargs) as stream:
                for change in stream:
                    self._process_event(change)
                    
        except RECOVERABLE_ERRORS as e:
            self._handle_recoverable_error(e)
        except pymongo.errors.OperationFailure as e:
            if e.code in INVALIDATED_CODES:
                self._handle_invalidated_stream(e)
            else:
                self._handle_fatal_error(e)
        except Exception as e:
            self._handle_fatal_error(e)
```

**Exponential backoff:**
```python
def _handle_recoverable_error(self, error):
    """
    Retry con exponential backoff: 1s, 2s, 4s, 8s, ..., max 60s
    Después de MAX_RETRIES consecutivos sin éxito → fatal
    Reset retry counter después de 60s de operación exitosa
    """
```

**Graceful shutdown:**
```python
def stop(self):
    """
    1. Set _running = False
    2. Flush Kafka producer (timeout 30s)
    3. Guardar último resume token
    4. Log estadísticas finales
    5. Cerrar conexiones
    """
```

**Métricas (expuestas para monitoring):**
```python
@property
def metrics(self) -> dict:
    return {
        "status": "running|stopped|error",
        "events_processed": int,
        "events_per_second": float,       # Rolling average últimos 60s
        "kafka_delivery_errors": int,
        "retry_count": int,
        "last_event_time": datetime,
        "lag_seconds": float,             # clusterTime del evento vs now()
        "resume_token_age_seconds": float,
        "uptime_seconds": float,
    }
```

### 4. `src/monitoring.py`

Módulo de métricas que:
- Calcula lag del change stream (diferencia entre `clusterTime` del último evento y `datetime.utcnow()`)
- Mantiene rolling averages de throughput (ventana de 60s)
- Expone métricas como dict (para FastAPI) y como tabla rich (para terminal)
- Thread-safe (las demos van a leer métricas desde otro thread)

```python
class MetricsCollector:
    """Recolector thread-safe de métricas del consumer."""
    
    def record_event(self, cluster_time: Timestamp):
        """Registra un evento procesado."""
    
    def record_kafka_delivery(self, success: bool, latency_ms: float):
        """Registra un delivery a Kafka."""
    
    def record_error(self, error_type: str):
        """Registra un error."""
    
    def snapshot(self) -> dict:
        """Retorna snapshot actual de todas las métricas."""
    
    def print_table(self):
        """Imprime tabla de métricas con rich."""
```

## Criterios de Aceptación

- [ ] ResumeTokenManager persiste con w=majority y recupera tokens correctamente
- [ ] KafkaProducer serializa todos los tipos BSON sin error
- [ ] ChangeStreamConsumer arranca, procesa eventos, y se detiene gracefully con Ctrl+C
- [ ] Si mato el consumer y lo reinicio, retoma desde el último token (zero event loss)
- [ ] Logging claro en cada paso del ciclo de vida
- [ ] Métricas se actualizan en real-time
- [ ] El consumer puede correr por 10+ minutos sin memory leaks obvios

## Test Manual

```bash
# Terminal 1: Arrancar consumer
python -c "
from src.config import config
from src.change_stream_consumer import ChangeStreamConsumer

consumer = ChangeStreamConsumer(
    client=config.get_mongo_client(),
    database='sunat_demo',
    collection='padron_contribuyentes',
    kafka_topic='sunat.padron.changes'
)
consumer.start()
"

# Terminal 2: Insertar documentos
python -c "
from src.config import config
from src.data_generator import DataGenerator

gen = DataGenerator(config.get_mongo_client()['sunat_demo'])
gen.stream_inserts(rate=5)
"

# Esperado: Terminal 1 muestra eventos siendo procesados y enviados a Kafka
# Ctrl+C en Terminal 1: Shutdown graceful, último token guardado
# Reiniciar Terminal 1: Retoma desde el último evento procesado
```
