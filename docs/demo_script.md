# Guión de la sesión — Demo SUNAT (Martes 14 abr, 3:00–5:30 pm)

**Duración objetivo:** 75–90 minutos
**Audiencia:** Miguel Oliveros (líder), Junior Guevara, Luis Aquino + equipo técnico SUNAT
**Presentador:** SA MongoDB
**Cliente comercial:** Luis Galván (CSM), Juan Navarro (AE)
**Setup técnico:** dashboard corriendo en `http://44.201.147.154:8800/` (EC2)

---

## Objetivo de la sesión

Cubrir los **7 puntos** que pidió SUNAT en el correo:

1. Diseño del patrón / arquitectura Change Streams → Kafka + consideraciones de volumen
2. Cómo manejar interrupción / caída de Kafka
3. Falla de un miembro del replica set
4. Opciones para monitorear el Change Stream
5. Límites / best practices alta concurrencia
6. **Antipatrones** *(añadido por Miguel)*
7. **mongoimport insert vs upsert** *(añadido por Miguel)*

---

## Estructura sugerida

| # | Bloque | Tiempo | Demo / artefacto |
|---|---|---|---|
| 0 | Intro y objetivos | 5 min | (slides o verbal) |
| 1 | Arquitectura del patrón | 10 min | `docs/architecture.md` |
| 2 | Sizing con sus números reales | 10 min | `docs/sizing_considerations.md` |
| 3 | Demo 01: Happy Path | 5 min | `python -m demos.01_happy_path` |
| 4 | Demo 02: Kafka cae, resume token salva | 8 min | `python -m demos.02_kafka_failure` |
| 5 | Demo 03: Failover del replica set | 8 min | `python -m demos.03_replica_failover` |
| 6 | Demo 04: Alta concurrencia | 8 min | `python -m demos.04_high_concurrency` |
| 7 | Monitoreo (dashboard + demo 05) | 8 min | EC2 dashboard + `demos.05_monitoring` |
| 8 | Demo 07: mongoimport patterns | 8 min | `python -m demos.07_mongoimport_patterns` |
| 9 | Antipatrones (rápido, lectura visual) | 5 min | `docs/antipatterns.md` |
| 10 | Failure patterns + Q&A | 10 min | `docs/failure_patterns.md` |

**Total:** ~85 min con buffer

---

## Bloque 0 — Intro (5 min)

> "Buen día. Hoy vamos a cubrir el patrón Change Streams → Kafka aplicado a su caso. No es un POC con sus datos — es una **reference implementation** corriendo contra MongoDB Atlas y Confluent Cloud que ustedes pueden replicar 1:1 en su ambiente Enterprise Advanced. Todo el código está en GitHub, todos los docs los van a recibir. La meta es que al final de la sesión sepan exactamente qué hacer y qué evitar."

Mostrar el dashboard ya corriendo en pantalla mientras hablan: `http://44.201.147.154:8800/`.

---

## Bloque 1 — Arquitectura (10 min)

Abrir `docs/architecture.md`. Cubrir:

1. **El diagrama lógico** (§1). Hacer notar que el consumer es el único componente nuevo a desplegar.
2. **El patrón at-least-once** (§3) — el orden de las 3 operaciones (produce → confirm → token).
3. **La decisión clave: leer desde un secondary dedicado** (§5).
4. **Topología recomendada para SUNAT** (§6) — el dibujo con el secondary tagueado.

**Frase clave:** "El componente más crítico de todo este patrón son **dos líneas de código**: el orden en que se produce a Kafka, se espera el ack, y se persiste el resume token. Si invierten ese orden, pierden eventos silenciosamente."

---

## Bloque 2 — Sizing con sus números reales (10 min)

**Aquí brilla MongoDB.** Abrir `docs/sizing_considerations.md`.

> "Las muestras que nos enviaron del 8 de abril nos permitieron calcular su tasa real:
> - 11 134 inserts/segundo
> - 1 217 updates/segundo
> - **Total: ~12 351 write ops/s, ~1.07 mil millones de writes al día**
>
> Con esos números pudimos dimensionar todo lo demás:"

Mostrar las tablas:
- §3 — throughput Kafka (~22 MB/s sin compresión, ~10 MB/s con snappy)
- §3.4 — volumen diario (~835 GB/día con snappy, ~2.5 TB con replication 3)
- §4 — **el oplog**: para una ventana de 24h necesitan ~1 TB de oplog → con disco al 93% es bloqueante
- §7 — recomendación de topic Kafka: **24 particiones, RF=3, retención 7 días**

**Frase clave:** "Antes de habilitar change streams en producción tienen que resolver el tema del disco. 93% es un blocker, no una sugerencia."

---

## Bloque 3 — Demo 01: Happy Path (5 min)

```bash
python -m demos.01_happy_path
```

Mientras corre, narrar:
- "Estamos insertando 100 documentos y luego haciendo 20 updates"
- "El consumer captura los eventos, los publica a Kafka, y persiste el resume token"
- "Al final ven el resumen: 0 pérdida, lag de milisegundos"

Apuntar al dashboard en paralelo para mostrar los KPIs subiendo.

---

## Bloque 4 — Demo 02: Kafka Failure (8 min)

```bash
python -m demos.02_kafka_failure
```

Narración:
- **Fase 1:** "Inserto 50 docs con Kafka funcionando — todos llegan."
- **Fase 2 (la importante):** "Ahora simulo que Kafka cae. El consumer sigue leyendo del change stream pero los `produce()` fallan. Vean los `kafka_failures` subir."
- **Restauración:** "Reactivo Kafka. El consumer **NO** salta los eventos perdidos porque nunca avanzó el resume token. Reproduce todo desde el último ack."
- **Cierre:** "100 docs en total, 0 pérdida. Garantía at-least-once."

**Frase clave:** "El resume token es el seguro de vida del pipeline."

---

## Bloque 5 — Demo 03: Replica Failover (8 min)

```bash
python -m demos.03_replica_failover
```

- Mostrar el primary actual al inicio.
- Pedir a alguien (o hacer en otra ventana) **Test Failover en Atlas UI**.
- Mostrar en el dashboard el `status` cambiar a `retrying`.
- Cuando vuelve a `running`, mostrar el nuevo primary y que `events_processed` siguió creciendo.

**Frase clave:** "El cursor de change stream sobrevive el failover gracias a que el resume token es interpretable por cualquier nodo del replica set."

**Punto clave de connection string** (anticipar pregunta del equipo):

> "El consumer **siempre** se conecta al replica set completo, no a un host individual. Usamos `readPreference=secondaryPreferred` con un tag `role:changestream` apuntando al secondary que dedicamos para esto. Importante el matiz:
>
> - Si ese secondary cae, el driver **automáticamente** elige otro secondary — el cursor se rebindea, el resume token retoma desde donde quedó, cero pérdida.
> - Si caen los **dos** secondaries, `secondaryPreferred` cae al primary como último recurso. El pipeline sigue funcionando aunque cargue al primary unos minutos, hasta que recuperen un secondary.
> - Si hubiéramos puesto `readPreference=secondary` (estricto), el pipeline se **bloquea** cuando no quede ningún secondary. Por eso preferimos `secondaryPreferred` para SUNAT: el resume token y la idempotencia downstream toleran el caso degradado, y mantener el pipeline vivo vale más que proteger al primary unos minutos."

Ver `docs/architecture.md` §5.1 para el detalle de la URI.

---

## Bloque 6 — Demo 04: Alta concurrencia (8 min)

```bash
python -m demos.04_high_concurrency
```

Las 4 fases (Baseline 100/s, Spike 500/s, Burst 5000 bulk, Concurrent 4×60/s).

**Cierre obligado:**
> "Este demo está corriendo en un Atlas M50 (8 vCPU, 32 GB). Su producción tiene **25 veces más capacidad** (3×16vCPU, 128 GB cada nodo). Los patrones son los mismos. El doc de sizing tiene los cálculos para 12 351 ops/s reales."

---

## Bloque 7 — Monitoreo (8 min)

Cambiar a la pestaña con el dashboard EC2 (`http://44.201.147.154:8800/`).

Mostrar:
- KPIs en tiempo real
- Pipeline diagram con estados por nodo
- Event log live (SSE)
- Resume token age
- Throughput sparkline

Después correr en terminal:

```bash
python -m demos.05_monitoring
```

> "El dashboard web es para presentaciones y operación visual. Para integración con su stack actual de monitoreo, los mismos datos están expuestos en `/api/metrics` como JSON — pueden scrape desde Prometheus, DataDog, lo que usen."

**Métricas críticas que deben monitorear** (listar verbalmente, ver §6 del runbook):
- `lag_seconds`
- `kafka_success_rate`
- `resume_token_age_seconds`
- `oplog window` (desde Mongo directamente)

---

## Bloque 8 — Demo 07: mongoimport patterns (8 min)

```bash
python -m demos.07_mongoimport_patterns
```

> "Miguel, este demo es por su pedido específico del correo del 7 de abril."

Las 4 fases:
1. `--mode insert` → `operationType: insert`
2. `--mode upsert` con docs **existentes** → `operationType: replace` ← **clave**
3. `--mode upsert` con docs **nuevos** → `operationType: insert`
4. `update($set)` vs `replace_one()` → `update` vs `replace`

**Frase clave:** "Si su consumer downstream solo escucha `insert`, las cargas con `mongoimport --mode upsert` van a parecer fantasmas — los eventos llegan pero como `replace`, no `insert`. **Recomendación: el consumer downstream escucha los 4 tipos y deduplica por `document_id`.**"

---

## Bloque 9 — Antipatrones (5 min)

Abrir `docs/antipatterns.md`. **No los lean todos** — destacar los 5 más relevantes para SUNAT:

1. **#1** — `watch()` sin pipeline (filtrar client-side a 12K/s)
2. **#3** — Guardar resume token antes del ack de Kafka
3. **#6** — Leer desde el primary cuando está saturado
4. **#9** — `mongoimport upsert` sin entender qué eventos genera (acabamos de demostrarlo)
5. **#11** — Alertas solo de "process alive" en lugar de lag y success rate

> "El doc completo tiene 12. Léanlo en frío. Cada uno es una historia real de algún cliente que aprendió a la mala."

---

## Bloque 10 — Failure patterns + Q&A (10 min)

Abrir `docs/failure_patterns.md`. Mostrar la **tabla resumen** al final del doc.

Anticipar las preguntas más probables:

**Q: "¿Qué pasa si el consumer está caído más tiempo que el oplog?"**
A: Pérdida silenciosa de los eventos en esa ventana. Por eso §4 del sizing doc dice oplog ≥ 24h y alerta de `lag > 30min`.

**Q: "¿Podemos correr varios consumers para más throughput?"**
A: Sí, pero **no compartiendo el mismo stream_name**. Particionar por filtro de pipeline (ej: por rango de RUC). Ver antipattern #5.

**Q: "¿Por qué no usar el Kafka Connect MongoDB Source Connector en lugar de Python?"**
A: Es una opción válida y la pueden evaluar. La ventaja del Python custom es control total sobre el resume token, las métricas, y la lógica de transformación. La ventaja del connector es menos código que mantener. Ambos son válidos. El patrón conceptual es idéntico.

**Q: "¿Y exactly-once?"**
A: At-least-once + idempotencia downstream. Exactly-once con transacciones Kafka es posible pero sumamente complejo operacionalmente. Ver `docs/architecture.md` §3.

**Q: "¿Cómo migrar de v4 a v8 sin perder eventos?"**
A: Pregunta diferente al tema de hoy, pero rápido: durante la migración, Change Streams desde el cluster destino (v8) empieza desde "ahora". Para no perder, se necesita un dual-write o reconciliación batch al cutover. Tema para una sesión separada.

---

## Cierre (2 min)

> "Para resumir: hoy vieron el patrón funcionando, los demos de los 3 escenarios de falla, el sizing con sus números reales, los antipatrones, y el comportamiento de mongoimport.
>
> **Lo que se llevan:**
> - El repo: https://github.com/LeoLibertine/sunat-changestream-demo
> - El dashboard live: http://44.201.147.154:8800/
> - 4 documentos: arquitectura, sizing, failure patterns, antipatrones
> - 7 demos ejecutables
> - Un runbook para day-2
>
> **Próximos pasos sugeridos:**
> 1. Resolver el tema del 93% de disco antes de habilitar change streams.
> 2. Validar oplog window actual con `db.getReplicationInfo()`.
> 3. Decidir: nodo dedicado para el consumer o reusar host existente.
> 4. Tagear el secondary del que van a leer.
> 5. Acordar SLOs operacionales (lag, success rate).
>
> Quedo disponible para preguntas durante el proyecto."

---

## Checklist pre-demo (hacer 30 min antes)

- [ ] Dashboard en EC2 corriendo y accesible: `curl http://44.201.147.154:8800/api/health`
- [ ] Dropear colección y resume token: `mongosh ... --eval 'db.padron_contribuyentes.drop(); db._change_stream_tokens.drop()'`
- [ ] Verificar que `mongoimport` está instalado en el host del demo
- [ ] Verificar topic `sunat.padron.changes` existe en Confluent
- [ ] Tener abiertos en pestañas: dashboard, repo GitHub, los 4 docs en preview
- [ ] Terminal con tamaño de fuente grande (16pt+)
- [ ] Slack / WhatsApp en silencio, modo presentación
- [ ] Validar la grabación si la sesión se va a grabar

## Plan B si algo falla

| Problema | Plan B |
|---|---|
| Atlas no accesible | Usar el dashboard precargado con datos en cache + screenshots de los demos |
| EC2 dashboard caído | Correr local: `uvicorn server.api:app --port 8000` |
| Confluent SASL falla | Mostrar los logs de error como ejemplo de detección y tener screenshots de la corrida exitosa |
| Demo 03 (failover) no se puede triggerar | Explicar verbalmente con el código en pantalla |
| Pregunta fuera de alcance | "Excelente pregunta, lo investigamos y se los respondemos por correo" |
