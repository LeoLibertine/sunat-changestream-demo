# Antipatrones de Change Streams + Kafka

**Audiencia:** Equipo técnico SUNAT
**Pedido explícito de Miguel Oliveros:** "Antipatrones" (correo del 7 de abril)

Los siguientes son errores frecuentes que vemos en implementaciones de change streams en producción. Cada uno incluye qué pasa cuando se hace mal, cómo se ve en el código, y la versión correcta.

---

## ❌ #1 — `watch()` sin pipeline (filtrado client-side)

### Mal

```python
# Trae TODOS los eventos del cluster, filtra en Python
for change in db.padron_contribuyentes.watch():
    if change["operationType"] == "insert":
        send_to_kafka(change)
    # los updates/deletes/replaces igual cruzaron la red
```

### Por qué es malo

A 12 351 ops/s, esto manda **todos** los eventos por la red al consumer aunque solo necesite los `insert`. Desperdicia bandwidth, CPU del consumer, y aumenta el lag.

### Bien

```python
pipeline = [
    {"$match": {"operationType": "insert"}}  # filtra en mongod
]
for change in db.padron_contribuyentes.watch(pipeline):
    send_to_kafka(change)
```

El filtro se ejecuta en el servidor, sólo los eventos relevantes cruzan la red.

---

## ❌ #2 — Resume token en Kafka (o en disco local del consumer)

### Mal

```python
# Persistir el token como metadata del último mensaje Kafka enviado
producer.produce(topic, key=doc_id, value=json.dumps({
    "event": change,
    "resume_token": change["_id"]   # ← antipatron
}))
```

O peor:

```python
# Guardar en archivo local
with open("/tmp/last_token.json", "w") as f:
    json.dump(change["_id"], f)
```

### Por qué es malo

- **Kafka:** el token vive como payload del mensaje. Para recuperarlo hay que re-leer Kafka (que es exactamente lo que falló).
- **Archivo local:** si el host del consumer cae y el failover sube en otro host, el token no migra → se pierde.

### Bien

```python
# Persistir en MongoDB con w=majority en una colección dedicada
self.db._change_stream_tokens.update_one(
    {"_id": "stream_name"},
    {"$set": {"token": change["_id"], "updated_at": now}},
    upsert=True,
    write_concern=WriteConcern(w="majority")
)
```

Mongo es ya una dependencia del pipeline. El token vive con el dato. `w=majority` garantiza que sobrevive un failover del replica set.

---

## ❌ #3 — Guardar el resume token ANTES de confirmar delivery a Kafka

### Mal

```python
for change in stream:
    save_resume_token(change["_id"])      # ← se guarda primero
    producer.produce(topic, key, value)   # ← y aquí Kafka rechaza
```

### Por qué es malo

Si Kafka rechaza/falla, el token ya avanzó. Al reiniciar, el consumer salta el evento → **pérdida silenciosa**.

### Bien

```python
for change in stream:
    producer.produce(topic, key, value)
    producer.poll(0)                      # drena callbacks
    # Si llegamos aquí sin error, ahora sí:
    save_resume_token(change["_id"])
```

Orden correcto: **producir → confirmar → token**. Garantiza at-least-once.

---

## ❌ #4 — `acks=1` o `acks=0` en el producer

### Mal

```python
producer_config = {
    ...,
    "acks": "1",  # solo el leader confirma
}
```

### Por qué es malo

Si el leader recibe el mensaje y cae **antes** de replicar a las réplicas, el mensaje se pierde aunque el callback diga "delivered". A 12 351 ev/s, las probabilidades suman.

### Bien

```python
{
    "acks": "all",                # todos los ISR
    "enable.idempotence": True,   # exactly-once en Kafka side
    "min.insync.replicas": 2,     # configurar en el topic
}
```

---

## ❌ #5 — Multiple consumers leyendo el mismo change stream

### Mal

```python
# Nodo A
ChangeStreamConsumer(stream_name="padron").start()
# Nodo B (¡simultáneamente!)
ChangeStreamConsumer(stream_name="padron").start()
```

### Por qué es malo

Ambos consumers comparten el mismo resume token. Trabajan en pisada constante: race condition al guardar token, eventos duplicados en Kafka, métricas confusas.

### Bien — opción A: active/standby

```python
# Solo uno corre a la vez. El segundo está warm, listo para tomar el control.
# Coordinación con un lock distribuido o con un health check.
```

### Bien — opción B: particionamiento por filtro

```python
# Consumer 1: RUCs que empiezan con 10/15
pipeline1 = [{"$match": {"fullDocument.ruc": {"$regex": "^(10|15)"}}}]
# Consumer 2: RUCs que empiezan con 20
pipeline2 = [{"$match": {"fullDocument.ruc": {"$regex": "^20"}}}]
```

Cada consumer tiene su propio `stream_name` y resume token. Trabajos disjuntos.

---

## ❌ #6 — Leer change streams desde el primary cuando el primary está saturado

### Mal

```python
client = MongoClient(uri, readPreference="primary")
client.padron.contribuyentes.watch(...)
```

### Por qué es malo

A 12 351 writes/s el primary ya está cerca de su techo (CPU, disk I/O, network). Agregarle un cursor que lee oplog + hace `updateLookup` puede empujarlo al límite y degradar las escrituras de la aplicación.

### Bien

```python
client = MongoClient(
    uri,
    readPreference="secondary",
    readPreferenceTags=[{"role": "changestream"}]
)
```

Y en el RS:

```js
rs.conf().members[1].tags = {"role": "changestream"}
rs.reconfig(...)
```

El cursor lee del oplog del secondary. El primary no se entera.

---

## ❌ #7 — Ignorar `OperationFailure` en lugar de distinguir códigos

### Mal

```python
try:
    for change in stream:
        ...
except pymongo.errors.OperationFailure:
    pass  # ← lo dejamos pasar y seguimos
```

### Por qué es malo

Códigos como `286` (resume token expirado) requieren **borrar el token y reiniciar desde 'ahora'**, no reintentar el mismo cursor. Otros códigos son fatales (auth, pipeline syntax). Tratarlos todos igual oculta bugs reales.

### Bien

```python
INVALIDATED = {136, 280, 286}
try:
    ...
except pymongo.errors.OperationFailure as e:
    if e.code in INVALIDATED:
        delete_resume_token()
        time.sleep(2)
        continue   # reinicia el watch desde "ahora"
    elif e.code in RECOVERABLE_CODES:
        backoff_and_retry()
    else:
        log_fatal(e)
        sys.exit(1)
```

---

## ❌ #8 — `fullDocument: "updateLookup"` cuando no se necesita

### Mal

```python
collection.watch(pipeline, full_document="updateLookup")
```

…cuando los consumidores downstream solo necesitan saber **qué cambió**, no el estado completo del documento.

### Por qué es malo

`updateLookup` hace una consulta extra al primary por **cada update**. A 1 217 updates/s eso son 1 217 lookups/s adicionales en el primary. Suma carga innecesaria.

### Bien

```python
# Si solo necesitas qué cambió:
collection.watch(pipeline, full_document="whenAvailable")
# El consumer recibe updateDescription con campos modificados.
```

```python
# Si necesitas pre/post images para auditoría:
db.command("collMod", "padron_contribuyentes",
           changeStreamPreAndPostImages={"enabled": True})
collection.watch(pipeline,
    full_document="whenAvailable",
    full_document_before_change="whenAvailable")
```

Pre/post images vienen del oplog directamente, no requieren lookup adicional.

---

## ❌ #9 — `mongoimport --mode upsert` sin entender qué eventos genera

### Mal

```bash
mongoimport --uri="..." --collection padron_contribuyentes \
    --mode upsert --upsertFields ruc \
    --file padron.json
```

…esperando que el change stream genere eventos `insert`.

### Por qué es malo

`mode upsert` con `upsertFields ruc` ejecuta internamente un `update` con `upsert: true`. Para los documentos **nuevos**, el change stream genera `operationType: "insert"`. Para los **existentes**, genera `operationType: "update"` o `"replace"` dependiendo de si el doc se modificó.

Si el downstream solo escucha `insert`, los registros que ya existían **no llegan** aunque el archivo los traía.

### Bien

**Opción 1:** elegir el modo correcto
```bash
# Solo nuevos, falla si el RUC ya existe
mongoimport --mode insert ...

# Reemplaza el documento entero por el del archivo
mongoimport --mode upsert --upsertFields ruc ...
```

**Opción 2:** el consumer downstream debe escuchar `insert + update + replace` y manejar idempotencia con `document_id`.

> Ver el demo `07_mongoimport_patterns.py` para una demostración del comportamiento real.

---

## ❌ #10 — No persistir métricas y solo ver "está corriendo"

### Mal

```python
while True:
    for change in stream:
        send(change)
    print("ok")
```

### Por qué es malo

Sin métricas no hay forma de saber:
- ¿El consumer está vivo pero atascado? (lag creciente, throughput cero)
- ¿Kafka rechaza el 50% de los mensajes? (success rate baja)
- ¿El oplog está a punto de rolar más allá del token? (token age > N minutos)

### Bien

Exponer al menos:
- `events_per_second` (rolling 60s)
- `lag_seconds` (clusterTime del último evento vs. now)
- `kafka_success_rate`
- `resume_token_age_seconds`
- `retry_count`
- `status` (running / retrying / error / stopped)

Y conectarlas a alertas. Ver `src/monitoring.py` y el dashboard SSE como referencia.

---

## ❌ #11 — Alertas solo de "el proceso está caído"

### Mal

```
alert: process_alive == 0
```

### Por qué es malo

El consumer puede estar **vivo pero atrasado**. Procesando eventos del año pasado mientras la realidad le saca cada vez más ventaja. Detectar esto solo con "process alive" deja pasar el problema durante horas.

### Bien

```
alert: lag_seconds > 1800 for 5min   → warn
alert: lag_seconds > 7200 for 5min   → critical (oplog roll inminente)
alert: kafka_success_rate < 99 for 1min → warn
alert: kafka_success_rate < 95 for 5min → critical
alert: resume_token_age > 600 → warn (token no avanza)
alert: retry_count > 5 → warn
```

---

## ❌ #12 — Pensar que el resume token es exactly-once

El resume token garantiza **at-least-once**, no exactly-once. Los consumidores downstream **deben** ser idempotentes. Usar `document_id` como dedup key es trivial y efectivo. No diseñar el sistema asumiendo "el evento llega exactamente una vez" — eventualmente llegará dos.
