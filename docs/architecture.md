# Arquitectura — Change Streams → Kafka

**Audiencia:** Equipo técnico SUNAT
**Versión MongoDB objetivo:** Enterprise Advanced 8.2.1 (replica set `rs01cuadraturaprd`)
**Volumetría real medida (2026-04-08):** ~12 351 write ops/s · ~1.07 B writes/día

---

## 1. Diagrama lógico

```
┌────────────────┐    change      ┌──────────────────┐   produce    ┌──────────────────┐    consume    ┌──────────────┐
│  Aplicaciones  │  ───────────▶  │  MongoDB Replica │  ──────────▶ │   Confluent /    │  ───────────▶ │  Sistemas    │
│   SUNAT        │   inserts /    │  Set v8.2.1      │  change      │   Apache Kafka   │   topic       │  downstream  │
│  (writers)     │   updates /    │                  │  events JSON │                  │   sunat.*     │  SUNAT       │
└────────────────┘   deletes      └────────┬─────────┘              └──────────────────┘               └──────────────┘
                                            │
                                            │ collection.watch(pipeline)
                                            ▼
                                    ┌──────────────────┐
                                    │   Python CS      │   ← Resume token persistido en MongoDB
                                    │   Consumer       │     (colección _change_stream_tokens, w=majority)
                                    │   (Kafka prod.)  │
                                    └──────────────────┘
```

## 2. Componentes

| # | Componente | Responsabilidad | Tecnología en el demo | Equivalente SUNAT EA |
|---|---|---|---|---|
| 1 | **Replica Set fuente** | Origen de verdad. Genera oplog. Sirve change streams | Atlas M50 (3 nodos) | `rs01cuadraturaprd` (3×16vCPU/128GB/6TB) |
| 2 | **Change Stream Consumer** | Abre cursor `watch()`, lee eventos, los publica en Kafka, persiste resume token | Python 3.11 + `pymongo` + `confluent-kafka` | Idéntico (corre on-prem cerca del replica set) |
| 3 | **Token Store** | Persistencia at-least-once del resume token | Colección `_change_stream_tokens` con `w=majority` y TTL 7 días | Idéntico (misma DB o una dedicada) |
| 4 | **Kafka cluster** | Buffer durable downstream, disociación productor/consumidores | Confluent Cloud | Confluent Platform / Apache Kafka on-prem |
| 5 | **Consumidores downstream** | Sistemas SUNAT que reaccionan a cambios del padrón | (no en scope del demo) | Servicios SUNAT existentes |

## 3. El patrón de "at-least-once" — por qué funciona

El componente más crítico es **el orden** de tres operaciones por cada evento:

```
1. consumer.collection.watch() entrega un change event
2. producer.produce(topic, key=doc_id, value=event)   ← envía a Kafka
3. producer.poll(0)                                    ← drena callbacks; si Kafka acepta, sigue
4. token_manager.save_token(stream_name, change["_id"], w=majority)  ← persiste DESPUÉS
```

- Si el consumer cae **entre 2 y 4**, al reiniciar lee el último token (el del evento ANTERIOR) y reprocesa el evento → posible duplicado en Kafka, **cero pérdida**.
- Si el consumer cae **antes de 2**, no pasa nada: Kafka no recibió el evento, el token sigue apuntando al anterior, al reiniciar se entrega.
- Si Kafka rechaza el `produce` (broker down, timeout), el delivery callback marca error y el token **NO se actualiza** → al reintentar se vuelve a enviar.

**Garantía:** *at-least-once*. Los consumidores downstream deben ser idempotentes (usar `documentKey._id` como key de deduplicación es trivial).

> **¿Por qué no exactly-once?** Sería posible con un sink connector y transacciones Kafka, pero a costa de complejidad operativa significativa. En la práctica, idempotencia downstream usando `document_id` es más simple y suficiente para SUNAT.

## 4. Pipeline de Change Stream (filtrado server-side)

**Anti-pattern:** abrir `watch()` sin pipeline y filtrar en el cliente. A 12 351 ops/s eso desperdicia CPU del consumer y ancho de banda del replica set.

**Pattern correcto:**
```python
pipeline = [
    {"$match": {
        "operationType": {"$in": ["insert", "update", "replace", "delete"]},
        # Si solo interesa una colección específica:
        # "ns.coll": "padron_contribuyentes"
    }},
    {"$project": {
        "_id": 1,                              # resume token
        "operationType": 1,
        "documentKey": 1,
        "fullDocument": 1,
        "fullDocumentBeforeChange": 1,         # v6.0+
        "updateDescription": 1,
        "clusterTime": 1,
        "ns": 1
    }}
]
```

El filtrado y proyección ocurren en `mongod` antes de cruzar la red.

## 5. Decisiones clave del diseño

| Decisión | Recomendación SUNAT | Justificación |
|---|---|---|
| ¿Leer desde primary o secondary dedicado? | **Conectar al RS completo** + `readPreference=secondaryPreferred` con tag `role:changestream` | A 12 351 writes/s el primary ya está cerca de su techo. La conexión al RS completo permite que el driver rebindee solo en failover; el tag es **preferencia** (no requisito), así que si el secondary tagueado cae, el driver elige otro secondary; y si caen todos, `secondaryPreferred` cae al primary en vez de bloquear. Ver §5.1. |
| ¿Cuántos consumers? | **1 por replica set** (active/standby con failover) | Múltiples consumers leyendo la misma colección duplican trabajo. Si necesitan paralelismo, partitionar por filtro de pipeline (ej: por rango de RUC). |
| ¿`fullDocument: updateLookup` o `whenAvailable`? | **`updateLookup`** para inserts/updates si el downstream necesita el documento completo. Cuesta una lectura extra al primary. | Para auditoría completa, usar `whenAvailable` + habilitar `changeStreamPreAndPostImages` en la colección. |
| ¿Resume token en Kafka o Mongo? | **Mongo con `w=majority`** | Kafka offsets son del consumidor de Kafka, no del consumer de change stream. Atomicidad solo se logra persistiendo en Mongo. |
| ¿Batch size del cursor? | `batch_size=100`, `max_await_time_ms=1000` | Equilibra latencia vs. round trips. A mayor rate, conviene `batch_size` mayor (500-1000). |
| ¿Ordering en Kafka? | Key = `document_id` (`_id` del doc) | Garantiza que todos los eventos del mismo documento caen en la misma partición → orden preservado por entidad. |
| Compresión Kafka | `snappy` (ya configurado) | Mejor ratio CPU/tamaño para JSON. `lz4` es alternativa. |

### 5.1 Read preference: por qué conectar al RS completo

**Regla:** la connection string del consumer **siempre** lista los 3 miembros del replica set (o usa SRV), nunca apunta a un solo host:

```python
# CORRECTO — el driver descubre la topología y rebindea en failover
uri = (
    "mongodb://host1:27017,host2:27017,host3:27017/"
    "?replicaSet=rs01cuadraturaprd"
    "&readPreference=secondaryPreferred"
    "&readPreferenceTags=role:changestream"
    "&readPreferenceTags="              # fallback: cualquier secondary
)
```

**Cómo se comporta ante fallas:**

| Escenario | Comportamiento |
|---|---|
| El secondary tagueado (`S2`) cae | Driver elige otro secondary (`S1`). El cursor se rebindea, el resume token retoma desde el último evento confirmado. |
| Caen **todos** los secondaries | `secondaryPreferred` cae al primary. El consumer sigue funcionando (con la advertencia de carga extra al primary, que debe estar monitoreada). |
| Failover del primary | Irrelevante para el consumer si lee de secondary. Si estaba leyendo del primary por fallback, el driver detecta el stepDown y rebindea al nuevo secondary cuando aparezca. |

**Tradeoff de `secondary` (estricto) vs `secondaryPreferred`:**

- `readPreference=secondary` → **bloquea** si no queda ningún secondary vivo. Más estricto, evita cargar al primary, pero el pipeline se detiene.
- `readPreference=secondaryPreferred` → **resiliente**: cae al primary como último recurso. Recomendado para SUNAT porque el resume token + idempotencia downstream toleran el caso degradado, y mantener el pipeline corriendo es más valioso que proteger al primary unos minutos.

> En el RS hay que taguear el secondary con `rs.conf().members[i].tags = {"role": "changestream"}` y aplicar `rs.reconfig(...)`. La línea vacía `readPreferenceTags=` al final de la URI le dice al driver "si no hay match con el tag, acepta cualquier secondary".

## 6. Topología de despliegue recomendada para SUNAT

```
            ┌─────────────────────────────────────────────┐
            │   rs01cuadraturaprd (16vCPU/128GB c/u)      │
            │  ┌────────┐  ┌──────────┐  ┌──────────┐    │
            │  │Primary │  │Secondary │  │Secondary │    │
            │  │  (P)   │  │   (S1)   │  │   (S2)   │ ◀──┼──── change stream conector lee desde S2
            │  └────────┘  └──────────┘  └──────────┘    │     (RS completo, secondaryPreferred + tag)
            └─────────────────────────────────────────────┘
                                  │
                                  ▼
                       ┌──────────────────────┐
                       │  CS Consumer Active  │   ◀── failover hot/warm con segundo nodo
                       │  (Python, on-prem)   │
                       └──────────┬───────────┘
                                  │
                                  ▼
                       ┌──────────────────────┐
                       │  Kafka cluster       │
                       │  topic: sunat.padron │
                       │  partitions: 24      │
                       │  replication: 3      │
                       └──────────────────────┘
```

**Por qué un nodo dedicado para el consumer:** aísla del primary, reinicia rápido, y permite update sin afectar el cluster. Si el host del consumer cae, el resume token persiste en Mongo → el segundo nodo arranca y retoma.

## 7. Diferencias Atlas (este demo) vs. Enterprise Advanced (SUNAT prod)

| Aspecto | Atlas M50 (demo) | SUNAT EA on-prem |
|---|---|---|
| Versión | 8.x managed | 8.2.1 EA |
| Specs por nodo | 8 vCPU / 32 GB / 160 GB | 16 vCPU / 128 GB / 6 TB |
| Failover | Botón "Test Failover" en UI | `rs.stepDown()` en mongo shell |
| Oplog | Auto-managed por Atlas | `--oplogSize` (ver doc de sizing) |
| Auth | SCRAM via connection string | SCRAM / x.509 / LDAP |
| Network | Pública + IP allowlist | VPN / red privada |
| Backup | Atlas snapshots | mongodump / Ops Manager |

**Lo que es idéntico:** API de change streams, formato del resume token, semántica de `fullDocumentBeforeChange`, comportamiento ante failover. El código del consumer es portable 1:1.
