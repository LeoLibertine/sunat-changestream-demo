# Task 03: Demo Scripts

## Objetivo
Crear 6 scripts de demo ejecutables independientemente, cada uno demostrando un escenario específico que SUNAT necesita entender.

## Principios para TODOS los demos

- Cada demo es un script standalone: `python -m demos.01_happy_path`
- Cada demo arranca con un smoke test de conectividad (MongoDB + Kafka)
- Cada demo imprime un banner con rich explicando qué va a demostrar
- Cada demo limpia su estado al inicio (drop collection de test, reset token)
- Cada demo tiene un timeout máximo configurable (default 120s)
- Output visual con rich: tablas, progress bars, colores, timestamps
- Al final, cada demo imprime un resumen de lo que pasó (summary table)

```python
# Template base para cada demo
class DemoRunner:
    def banner(self, title: str, description: str):
        """Imprime banner verde MongoDB con título y descripción."""
    
    def smoke_test(self):
        """Valida conexiones antes de arrancar."""
    
    def cleanup(self):
        """Limpia estado previo."""
    
    def summary(self, results: dict):
        """Imprime tabla de resultados."""
```

## Entregables

### 1. `demos/01_happy_path.py` — Flujo Completo

**Qué demuestra:** El pipeline end-to-end funcionando correctamente.

**Secuencia:**
1. Banner: "Demo 1: Happy Path — Change Streams → Kafka Pipeline"
2. Smoke test de conexiones
3. Limpiar colección de test + tokens previos
4. Arrancar ChangeStreamConsumer en un thread
5. Esperar 2 segundos para que el stream esté listening
6. Insertar 100 documentos (batch de 10, pausa de 0.5s entre batches)
7. Esperar 5 segundos para processing
8. Verificar:
   - ¿Cuántos eventos capturó el consumer?
   - ¿Cuántos mensajes llegaron al topic de Kafka? (consumer Kafka de verificación)
   - ¿Cuál es el lag promedio?
9. Hacer 20 updates aleatorios
10. Esperar 3 segundos
11. Verificar updates capturados
12. Summary table:
    - Documentos insertados: 100
    - Eventos capturados: 100 ✅
    - Mensajes en Kafka: 100 ✅
    - Updates procesados: 20 ✅
    - Lag promedio: Xms
    - Throughput: X events/sec

**Output esperado en terminal:**
```
╔══════════════════════════════════════════════════════════════╗
║  Demo 1: Happy Path — Change Streams → Kafka Pipeline       ║
║  Demuestra el flujo completo insert → change event → Kafka   ║
╚══════════════════════════════════════════════════════════════╝

[✓] MongoDB Atlas conectado (cluster: xxx)
[✓] Confluent Kafka conectado (broker: xxx)
[✓] Change Stream consumer iniciado

Insertando documentos... ━━━━━━━━━━━━━━━━━━━━━━ 100/100

┌─────────────────────┬──────────┬────────┐
│ Métrica             │ Valor    │ Status │
├─────────────────────┼──────────┼────────┤
│ Docs insertados     │ 100      │ ✅     │
│ Eventos capturados  │ 100      │ ✅     │
│ Mensajes en Kafka   │ 100      │ ✅     │
│ Lag promedio        │ 45ms     │ ✅     │
│ Throughput          │ 48 ev/s  │ ✅     │
│ Eventos perdidos    │ 0        │ ✅     │
└─────────────────────┴──────────┴────────┘
```

### 2. `demos/02_kafka_failure.py` — Resiliencia ante caída de Kafka

**Qué demuestra:** El resume token permite retomar sin pérdida cuando Kafka falla.

**NOTA:** En Confluent Cloud no podemos "matar" Kafka. Simularemos la falla de dos formas:
- **Opción A (preferida):** Usar un producer con bootstrap server inválido temporalmente (cambiar config en runtime)
- **Opción B:** Producir a un topic que no existe (auto.create.topics deshabilitado)
- **Opción C:** Forzar un timeout bajando `delivery.timeout.ms` a 1ms

**Secuencia:**
1. Banner: "Demo 2: Kafka Failure — Resume Token al Rescate"
2. Insertar 50 docs con consumer activo → verificar que llegan a Kafka
3. **Simular falla:** Reconfigurar producer para fallar (Opción A/B/C)
4. Insertar 50 docs más → consumer captura eventos pero Kafka falla
5. Mostrar: "⚠️ Kafka no disponible — Consumer pausado, resume token guardado"
6. Mostrar el resume token guardado (leer de la colección)
7. **Restaurar:** Reconfigurar producer con config correcta
8. Consumer retoma desde el resume token
9. Verificar: los 50 docs "perdidos" ahora están en Kafka
10. Summary: 0 eventos perdidos a pesar de la falla

**Puntos clave a mostrar en output:**
- El resume token exacto que se guardó
- El momento exacto de la falla y la recuperación
- Que los 100 docs están en Kafka al final (0 pérdida)

### 3. `demos/03_replica_failover.py` — Failover del Replica Set

**Qué demuestra:** Change Streams sobreviven un failover del primary.

**En Atlas:** Usar la API de Atlas o el botón "Test Failover" para triggerear un failover.
- Atlas Admin API: `POST /api/atlas/v2/groups/{groupId}/clusters/{clusterName}/restartPrimaries`
- Alternativa: Documentar que se haga manual desde la UI de Atlas

**Secuencia:**
1. Banner: "Demo 3: Replica Set Failover — Continuidad Automática"
2. Consumer activo, insertando docs steadily
3. Mostrar: "Primary actual: <hostname>"
4. **Trigger failover** (API call o instrucción manual)
5. Mostrar en real-time:
   - "⚠️ Conexión perdida con primary"
   - "🔄 Reconectando... (intento 1)"
   - "✅ Reconectado a nuevo primary: <hostname>"
6. Verificar: 0 eventos perdidos durante el failover
7. Mostrar timeline: cuánto duró el failover (típicamente 5-15s en Atlas)

**IMPORTANTE:** Si la API de Atlas no está disponible (requiere API key con permisos de admin), el script debe:
- Detectar que no puede hacer failover programáticamente
- Pausar con un prompt: "👉 Haz clic en 'Test Failover' en Atlas UI y presiona Enter"
- Continuar monitoreando

### 4. `demos/04_high_concurrency.py` — Alta Concurrencia

**Qué demuestra:** Comportamiento del change stream bajo carga pesada (~1M docs/día rate).

**Secuencia:**
1. Banner: "Demo 4: Alta Concurrencia — Simulación de Carga Productiva"
2. Arrancar consumer
3. **Fase 1 (Baseline):** Insertar a 100 docs/s por 30 segundos → medir lag
4. **Fase 2 (Spike):** Insertar a 500 docs/s por 30 segundos → medir lag
5. **Fase 3 (Burst):** Bulk insert de 5000 docs de golpe → medir tiempo de catch-up
6. **Fase 4 (Concurrent Writers):** 4 threads insertando simultáneamente (250/s total) → medir lag
7. Summary table con métricas por fase:
   - Throughput real vs esperado
   - Lag promedio y P99
   - Eventos perdidos (esperado: 0)
   - Kafka delivery latency
8. Nota de sizing: "En producción SUNAT maneja ~12,440 ops/s. Este demo a 500/s valida los patrones. El sizing doc incluye los cálculos para escala completa."

**Output esperado:**
```
┌────────────┬──────────────┬──────────┬──────────┬──────────┐
│ Fase       │ Rate (doc/s) │ Lag avg  │ Lag P99  │ Perdidos │
├────────────┼──────────────┼──────────┼──────────┼──────────┤
│ Baseline   │ 100          │ 23ms     │ 45ms     │ 0        │
│ Spike      │ 500          │ 89ms     │ 210ms    │ 0        │
│ Burst      │ 5000 (bulk)  │ 340ms    │ 1.2s     │ 0        │
│ Concurrent │ 4x63=250     │ 95ms     │ 250ms    │ 0        │
└────────────┴──────────────┴──────────┴──────────┴──────────┘

📊 Contexto producción SUNAT:
   Carga real medida: ~12,440 write ops/s (11,215 inserts + 1,225 updates)
   Infra SUNAT: 3×16 vCPU, 128GB RAM, 6TB — 25x la capacidad de este demo
   Recomendación: Ver docs/sizing_considerations.md para escalar este patrón

Conclusión: El change stream mantuvo 0 pérdida en todos los escenarios.
El lag aumenta bajo burst pero se recupera en <5 segundos.
```

### 5. `demos/05_monitoring.py` — Monitoreo en Vivo

**Qué demuestra:** Cómo monitorear un change stream consumer en producción.

**Secuencia:**
1. Banner: "Demo 5: Monitoreo — Métricas en Tiempo Real"
2. Arrancar consumer + data generator en background
3. Mostrar dashboard en terminal (actualización cada 2s) con rich.live:
   - Status del consumer (🟢 Running / 🔴 Stopped / 🟡 Retrying)
   - Events/second (rolling 60s)
   - Lag actual y trend (↑ ↓ →)
   - Resume token age
   - Kafka delivery success rate
   - Errores recientes (últimos 5)
   - Oplog window restante (estimado)
4. Correr por 60 segundos mostrando métricas en vivo
5. Al final, generar un "health report" con recomendaciones

**Health Report:**
```
📊 Health Report
├── Throughput: 100 events/s → ✅ Dentro del rango del demo
├── Lag: 45ms avg → ✅ Excelente (<1s threshold)
├── Token age: 2s → ✅ Token fresco
├── Delivery rate: 100% → ✅ Sin errores de Kafka
├── Error rate: 0% → ✅ Sin errores
└── Nota: SUNAT prod maneja ~12,440 ops/s (25x este demo).
    Para producción, configurar alertas en lag >5s y delivery rate <99%.
    Ver docs/sizing_considerations.md para cálculos a escala completa.
```

### 6. `demos/06_full_document_prepost.py` — Pre/Post Images (v6.0+)

**Qué demuestra:** `fullDocumentBeforeChange` para auditoría — ver el estado anterior y posterior del documento en el change event.

**Secuencia:**
1. Banner: "Demo 6: Pre/Post Images — Auditoría con Change Streams v6.0+"
2. Configurar colección con `changeStreamPreAndPostImages: {enabled: true}`
   ```python
   db.command("collMod", "padron_contribuyentes", 
              changeStreamPreAndPostImages={"enabled": True})
   ```
3. Insertar un contribuyente con estado "ACTIVO"
4. Actualizar su estado a "BAJA DEFINITIVA"
5. Mostrar el change event completo con:
   - `fullDocumentBeforeChange`: estado ACTIVO (el "antes")
   - `fullDocument`: estado BAJA DEFINITIVA (el "después")
   - `updateDescription`: campos modificados
6. Caso de uso: "SUNAT puede auditar quién cambió qué y cuándo sin necesidad de una tabla de auditoría separada"
7. Mostrar un diff visual (side-by-side con rich):

```
┌─ ANTES ──────────────────────┬─ DESPUÉS ─────────────────────┐
│ estado: "ACTIVO"             │ estado: "BAJA DEFINITIVA"     │
│ condicion: "HABIDO"          │ condicion: "NO HABIDO"        │
│ updated_at: 2026-04-10T...   │ updated_at: 2026-04-12T...    │
│ version: 1                   │ version: 2                    │
└──────────────────────────────┴───────────────────────────────┘
```

## Criterios de Aceptación

- [ ] Cada demo corre independientemente con `python -m demos.XX_nombre`
- [ ] Cada demo tiene smoke test, banner, y summary
- [ ] Demo 01 muestra 0 pérdida en happy path
- [ ] Demo 02 demuestra recuperación con resume token
- [ ] Demo 03 maneja failover (automático o con prompt manual)
- [ ] Demo 04 genera métricas por fase de carga
- [ ] Demo 05 muestra dashboard live en terminal
- [ ] Demo 06 muestra diff visual antes/después
- [ ] Ningún demo requiere más de 2 minutos para completar
- [ ] Output es visualmente profesional (presentable a gerencia SUNAT)
