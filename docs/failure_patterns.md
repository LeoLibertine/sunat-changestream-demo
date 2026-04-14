# Failure Patterns — Cómo se comporta el pipeline ante fallas

Cobertura de los tres escenarios que más preocupan a SUNAT, con árbol de decisión, mitigación y referencia al demo correspondiente.

---

## Escenario 1 — Caída de Kafka (broker o cluster)

### Qué ocurre

1. El consumer recibe el change event de Mongo correctamente.
2. `producer.produce(topic, ...)` se ejecuta sin error inmediato (encola en buffer).
3. El delivery callback **NO** confirma entrega → marca error.
4. El consumer **NO actualiza el resume token**.
5. Si el buffer se llena (`queue.buffering.max.kbytes`), `produce()` empieza a bloquear con `BufferError`.
6. Si Kafka vuelve antes del timeout, los mensajes en buffer se entregan automáticamente.
7. Si Kafka NO vuelve, el consumer eventualmente entra en estado retry y se detiene en seguro.

### Garantía

- **Cero pérdida** mientras el oplog del replica set tenga ventana suficiente.
- Posibles **duplicados** en Kafka cuando se recupere (los del buffer + los reprocesados desde el resume token).

### Demo

`python -m demos.02_kafka_failure` — simula Kafka caído cambiando el bootstrap a inválido en runtime y restaurando después.

### Mitigación operacional

| Acción | Cuándo | Impacto |
|---|---|---|
| Aumentar `queue.buffering.max.kbytes` | Carga normal | Más memoria pero mayor tolerancia a flaps cortos de Kafka |
| Reducir `delivery.timeout.ms` | Si Kafka cae es preferible saberlo rápido | Falla más rápido pero el resume token protege la integridad |
| Alerta en `kafka_failures > 0` | Siempre | Operaciones reacciona en minutos |
| Failover del consumer a un nodo cuya red llegue a Kafka | Caída de red local | Resume token global hace el handover sin pérdida |

### ⚠️ Caso de pérdida potencial

Si la **caída de Kafka dura más que la ventana del oplog**:
- El consumer al reiniciar intenta `resume_after` con un token que apunta a una posición ya purgada del oplog.
- MongoDB devuelve `OperationFailure` código 286 (`ChangeStreamHistoryLost`) o el cursor se invalida.
- **Los eventos entre el último token guardado y "ahora" se pierden** — no hay forma de recuperarlos del oplog.

**Por eso la ventana del oplog (§4 del sizing doc) es no negociable.**

---

## Escenario 2 — Failover del replica set (primary cae o `stepDown`)

### Qué ocurre

1. `pymongo` detecta `NotPrimaryError` o `AutoReconnect` durante el `for change in stream`.
2. El driver intenta reconectar automáticamente al nuevo primary.
3. El cursor de change stream **sobrevive** porque MongoDB usa el resume token interno del cursor para retomar.
4. Si la reconexión tarda > `serverSelectionTimeoutMS` (default 30s), el cursor falla con `ServerSelectionTimeoutError`.
5. En el código del demo, esto cae en `RECOVERABLE_ERRORS` → backoff exponencial → retry desde el resume token persistido.

### Garantía

- **Cero pérdida.** Los eventos pendientes en el oplog del nuevo primary se entregan al retomar.
- **Cero duplicados** si el failover ocurre limpiamente (el resume token apunta a una posición consistente entre nodos).

### Demo

`python -m demos.03_replica_failover` — usa Atlas "Test Failover" o `rs.stepDown()` en EA.

### Tiempo típico de recuperación

| Plataforma | Failover detectado | Cursor reanudado |
|---|---|---|
| Atlas | 5–10 s | ~10–15 s |
| EA on-prem (red estable) | 10–15 s | ~15–25 s |
| EA con elección compleja (>3 nodos) | 30–60 s | ~30–90 s |

### Recomendaciones

- **No bajar `serverSelectionTimeoutMS`** del default 30 s. Bajarlo causa abortos en failover normal.
- **Subir `socketTimeoutMS`** a 60 s para tolerar elecciones más largas.
- **Health check del consumer** debe distinguir entre "retrying" (esperado durante failover) y "error" (genuino) — ver `MetricsCollector.status` en `src/monitoring.py`.

---

## Escenario 3 — Stream invalidado / oplog rolled

### Qué ocurre

Tres causas posibles:
1. **Resume token expirado** porque el oplog rolló más allá del token (consumer estuvo detenido demasiado tiempo).
2. **Colección dropped** que estaba siendo observada.
3. **Database dropped** que contenía la colección.

MongoDB devuelve `OperationFailure` con código:
- `136` — collection dropped
- `280` — change stream history lost
- `286` — resume token not found in oplog

### Comportamiento del consumer

```python
# src/change_stream_consumer.py
except pymongo.errors.OperationFailure as e:
    if e.code in INVALIDATED_CODES:  # {136, 280, 286}
        self.token_manager.delete_token(self.stream_name)
        # Reintenta el watch desde "ahora" (no hay punto al que volver)
```

### Garantía

- **Pérdida de eventos** entre el último token válido y "ahora" → es inevitable si el oplog ya rolló.
- El consumer arranca limpio desde el momento actual y no entra en loop infinito.

### Mitigación

| Acción | Por qué |
|---|---|
| Oplog ≥ 24h (ver sizing §4) | Da margen para detener el consumer por mantenimiento sin invalidar el stream |
| Alerta de "lag CS > N min" en monitoreo | Detecta antes de que el oplog roll |
| Runbook de reconciliación manual cuando el stream se invalida | El equipo SUNAT debe saber qué hacer cuando ven el mensaje "stream invalidated" |

### Plan de contingencia para SUNAT

Si el stream se invalida en producción:

1. **No entrar en pánico — el consumer se auto-recupera** y arranca desde "ahora".
2. **Identificar la ventana de eventos perdidos** — desde `_change_stream_tokens.updated_at` hasta el momento del reinicio.
3. **Reconciliación dual-write** (si aplica): los sistemas downstream deben re-leer del padrón Mongo directamente para esa ventana.
4. **Postmortem:** ¿Por qué el consumer estuvo detenido > ventana del oplog? Suele ser falla de monitoreo, no del pipeline.

---

## Tabla resumen de fallas

| Falla | Pérdida | Duplicados | Auto-recuperable | Demo |
|---|---|---|---|---|
| Broker Kafka cae brevemente | ❌ No | ⚠️ Posibles | ✅ Sí | `02_kafka_failure` |
| Cluster Kafka cae > ventana oplog | ✅ Sí | ⚠️ Posibles | ❌ Manual | — |
| Primary del RS cae (failover) | ❌ No | ❌ No | ✅ Sí | `03_replica_failover` |
| Network entre consumer ↔ Mongo | ❌ No | ⚠️ Posibles | ✅ Sí | (mismo retry path) |
| Network entre consumer ↔ Kafka | ❌ No | ⚠️ Posibles | ✅ Sí | (mismo retry path) |
| Consumer crashea | ❌ No | ⚠️ Posibles | ✅ Sí (al reiniciar) | (matar proceso) |
| Resume token expira (oplog rolled) | ✅ Sí | ❌ No | ⚠️ Parcial | — |
| Colección dropped | n/a | n/a | ⚠️ Reset stream | — |

## Niveles de error en el código del consumer

```python
# src/change_stream_consumer.py

# Nivel 1: Evento individual falla (BSON corrupto, etc.)
#   → Log + skip + continue. NO reintenta.

# Nivel 2: Stream interrumpido (network, failover) → RECOVERABLE_ERRORS
#   → Backoff exponencial 1s, 2s, 4s, ..., 60s
#   → Hasta MAX_RETRIES (10) antes de escalar a fatal
#   → Reset del contador después de 60s de operación exitosa

# Nivel 3: Stream invalidado → INVALIDATED_CODES = {136, 280, 286}
#   → Borra resume token, espera 2s, reintenta desde "ahora"

# Nivel 4: Fatal (auth, pipeline inválido, code bug)
#   → Log con stack trace + shutdown graceful
```
