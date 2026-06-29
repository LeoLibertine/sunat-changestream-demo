# Sizing — Change Streams → Kafka para SUNAT

**Basado en métricas reales SUNAT del 2026-04-08** (correo Junior Guevara)

---

## 1. Carga medida en `rs01cuadraturaprd`

Dos muestras de `db.serverStatus().opcounters` con ~2h 17min de diferencia.

| Operación | Δ acumulado | Tasa medida (ops/s) |
|---|---:|---:|
| **insert** | 91 515 345 | **~11 134** |
| **update** | 9 999 346 | **~1 217** |
| delete | 980 | ~0.1 |
| query | 1 357 | ~0.16 |
| getmore | 20 923 131 | ~2 545 |
| command | 24 259 183 | ~2 952 |

> **Total write ops/s (insert + update + delete) ≈ 12 351**
>
> **Total writes/día ≈ 1 067 millones** (~1.07 B)
>
> **Total writes/hora ≈ 44.5 millones**

> **Nota:** las etiquetas "Muestra A (Inicio)" y "Muestra B (Fin)" del correo aparecen invertidas — los deltas calculados (A − B) confirman que **A es el snapshot posterior**. Los números son consistentes y representan ~2h 17min de operación normal.

## 2. Especificaciones del replica set actual

Tres nodos idénticos:

| Recurso | Valor |
|---|---|
| CPU | 16 vCPU |
| RAM | 128 GB |
| Disco total | 6 TB |
| Datos en `/var/lib/mongo` | 5.6 TB |
| Logs en `/var/log/mongodb` | 30 GB |
| Free disk | ~340 GB |

**🚨 Observación crítica:** los nodos están al **93% de utilización de disco**. Esto impacta directamente al sizing del oplog (ver §4) y al margen para crecimiento. Antes de habilitar change streams en producción, **se recomienda fuertemente ampliar el almacenamiento o desplegar nodos con discos más grandes**.

## 3. Carga que verá Kafka

### 3.1 Throughput de mensajes

Asumiendo 1:1 entre write op y change event publicado a Kafka:

| Métrica | Valor |
|---|---|
| Mensajes/s pico | ~12 351 |
| Mensajes/min | ~741 060 |
| Mensajes/hora | ~44.5 M |
| Mensajes/día | ~1.07 B |

### 3.2 Tamaño estimado del payload Kafka

Cada change event en JSON con `fullDocument` (suponiendo un registro del padrón ~1.5 KB):

- **Inserts** (incluyen `fullDocument`): ~2.0 KB serializado JSON
- **Updates** con `fullDocument: updateLookup`: ~2.0 KB
- **Updates** sin lookup (solo `updateDescription`): ~0.4 KB
- **Promedio asumido:** **1.8 KB/mensaje** (con compresión `snappy`: ~0.8 KB efectivos)

### 3.3 Bandwidth Kafka (in-flight desde el consumer)

| Escenario | Bandwidth |
|---|---|
| Sin compresión | 12 351 × 1.8 KB = **~22 MB/s** ≈ 178 Mbps |
| Con `snappy` (~55% ratio) | **~10 MB/s** ≈ 80 Mbps |

**Recomendación de NIC del nodo consumer:** mínimo 1 Gbps dedicado al cluster Kafka. Idealmente 10 Gbps por margen.

### 3.4 Volumen diario en Kafka

| Métrica | Valor |
|---|---|
| Volumen/día sin compresión | ~1.85 TB |
| Volumen/día con `snappy` | **~835 GB** |
| Con replication factor 3 | **~2.5 TB físicos/día** |

**Retención sugerida del topic** `sunat.padron.changes`:
- **24h** → 2.5 TB on-disk en Kafka
- **7 días** → 17.5 TB (recomendado para reproceso operacional)
- **30 días** → 75 TB (solo si hay caso de uso para reproceso largo)

## 4. Oplog sizing — el cálculo más crítico

A 12 351 ops/s, el oplog crece **~1.07 B entradas/día**. Cada entrada de oplog (insert con doc completo) pesa ~1 KB+ en BSON.

| Ventana objetivo | Tamaño oplog estimado |
|---|---|
| 12 horas | **~530 GB** |
| 24 horas | **~1.06 TB** |
| 48 horas (recomendado) | **~2.1 TB** |
| 72 horas (margen amplio) | **~3.2 TB** |

> **Por qué la ventana del oplog importa:** si el consumer queda detenido más tiempo del que cubre el oplog, el resume token expira (`OperationFailure` con código de stream invalidado). Eventos perdidos. Hay que reiniciar y reconciliar manualmente.

### Recomendación SUNAT

1. **Verificar `db.getReplicationInfo()` actual.** Probable que el oplog actual esté dimensionado para la carga histórica, no para change streams.
2. **Configurar oplog mínimo de 1 TB** (cubre ~24h) — pero esto choca con el 93% de disco usado.
3. **Opciones reales:**
   - **A.** Ampliar disco a 8–10 TB por nodo.
   - **B.** Mover el oplog a un volumen dedicado (mejor I/O y aislamiento).
   - **C.** Reducir el tamaño del documento si posible (los inserts son la mayor parte del oplog).
4. **Establecer alerta operacional:** lag del consumer > 30 minutos = warning, > 2 horas = critical.

## 5. ¿Leer desde primary o secondary?

**Recomendación: Secondary dedicado.**

Razones:
- A 12 351 ops/s el primary ya está saturado por writes. Agregarle un cursor de change stream que lee oplog + hace `updateLookup` es trabajo adicional no trivial.
- En un secondary dedicado, el cursor del change stream lee desde el oplog del nodo (el mismo que se replica del primary), **sin afectar al primary**.
- Failover-friendly: si el secondary cae, el consumer reconecta a otro secondary automáticamente.

Para forzar el read en un nodo específico, el consumer puede usar:
```python
client = MongoClient(uri, readPreference="secondary",
                    readPreferenceTags=[{"role": "changestream"}])
```
Y taguear ese nodo en la config del replica set:
```js
rs.conf().members[1].tags = {"role": "changestream"}
rs.reconfig(...)
```

> **Nota:** los change streams son orderable y consistentes desde cualquier nodo del replica set — usar secondary no introduce inconsistencias en el orden de los eventos.

## 6. Sizing del consumer Python

Para 12 351 ev/s con `confluent-kafka` y `pymongo`:

| Recurso | Recomendado | Notas |
|---|---|---|
| CPU | 4 vCPU | El cuello de botella no es CPU sino I/O. Python single-threaded para watch (sync), `confluent-kafka` usa un thread C nativo. |
| RAM | 4 GB | Buffers de `confluent-kafka` (`queue.buffering.max.kbytes` default 1 GB) + overhead Python. |
| NIC | 1 Gbps | Ver §3.3 |
| Disco | 20 GB (logs) | Sin estado local — el resume token vive en Mongo. |

**Tuning del producer Kafka** (ya en el código del demo):

```python
{
    "linger.ms": 50,            # Batch hasta 50ms para mejor throughput
    "batch.size": 65536,        # 64KB batches
    "compression.type": "snappy",
    "acks": "all",              # Durabilidad
    "enable.idempotence": True, # Exactly-once en el side de Kafka
    "queue.buffering.max.messages": 100000,
    "queue.buffering.max.kbytes": 1048576,  # 1 GB
}
```

## 7. Sizing del topic Kafka

| Parámetro | Valor recomendado | Justificación |
|---|---|---|
| Particiones | **24** | Permite hasta 24 consumidores downstream paralelos. A 12 351 ev/s ÷ 24 = ~515 ev/s por partición — manejable. |
| Replication factor | **3** | Estándar para producción, sobrevive 1 broker caído sin pérdida. |
| `min.insync.replicas` | **2** | Garantiza que cada `acks=all` toca al menos 2 réplicas. |
| Retención | **7 días** | Permite reproceso operacional sin volumen excesivo. |
| Compresión del topic | `producer` | Respeta `snappy` del producer. |
| Cleanup policy | `delete` | Time-based, no log-compacted (los eventos son inmutables). |

**Volumen del topic en Kafka (replication 3, snappy, 7 días):** ~17.5 TB físicos.

## 8. Network entre on-prem y Kafka

Si Kafka está fuera del datacenter SUNAT (Confluent Cloud, otra región):
- Latencia P99 esperada Lima → us-east-1: ~80–120 ms
- A 12 351 msg/s con `acks=all`, cada batch espera ack del leader → el `linger.ms=50` y `batch.size=64KB` amortiguan latencia, pero **agreguen ~150 ms de lag p99** vs. Kafka local.
- Si el caso de uso es sensible a latencia (< 1s end-to-end), recomendar **Kafka on-prem en el mismo datacenter SUNAT** o un edge cluster.

## 9. Capacity headroom

| Recurso | Capacidad medida | Headroom recomendado |
|---|---|---|
| Disco replica set | 6 TB / 5.6 usado (93%) | 🚨 **CRÍTICO** — ampliar antes de habilitar CS |
| Oplog window | (a verificar con `db.getReplicationInfo()`) | Mínimo 24h, ideal 48h |
| Network primary | (a medir) | <50% utilización en hora pico |
| Network Kafka | (depende de ubicación) | <30% utilización |
| RAM consumer | n/a | 4 GB |

## 10. TL;DR — Recomendaciones accionables

1. ✅ **Leer change streams desde un secondary dedicado**, no del primary.
2. 🚨 **Ampliar disco** del replica set antes de habilitar change streams (93% usado es bloqueante).
3. ✅ **Oplog ≥ 1 TB** (24h de ventana mínima).
4. ✅ **Topic Kafka con 24 particiones, RF=3, retención 7d**, compresión `snappy`.
5. ✅ **Consumer dedicado** (4 vCPU / 4 GB / 1 Gbps NIC) en hot/warm pair para failover.
6. ✅ **Filtrar siempre en pipeline server-side**, nunca client-side.
7. ✅ **Resume token en Mongo con `w=majority`**, nunca en Kafka.
8. ✅ **Alertas operacionales:** lag CS > 30 min (warn), > 2h (critical), oplog window < 12h (critical).
9. ⚠️ **Idempotencia downstream obligatoria** (usar `document_id` como dedup key).
10. ✅ **Validar tamaño promedio del documento** real del padrón antes de fijar bandwidth — el cálculo asume 1.5 KB.
