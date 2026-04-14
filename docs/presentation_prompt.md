# Prompt para generar presentación SUNAT — Change Streams → Kafka

## Cómo usar este prompt

1. Abrí una conversación nueva con Claude (claude.ai o Claude Code).
2. Adjuntá o pegá el contenido completo de estos archivos del repo (en este orden):
   - `CLAUDE.md` (contexto del proyecto, stack, volumetría)
   - `docs/architecture.md` (arquitectura de referencia)
   - `docs/runbook.md` (operación y troubleshooting)
   - `docs/failure_patterns.md` (escenarios de falla)
   - `docs/antipatterns.md` (qué NO hacer)
   - `docs/sizing_considerations.md` (sizing para 12K ops/s)
   - `src/change_stream_consumer.py` (código del consumer)
   - `src/resume_token_manager.py` (persistencia del token)
   - `src/kafka_producer.py` (wrapper Confluent)
   - `server/api.py` (endpoints del dashboard)
3. Al final pegá el prompt de abajo.
4. Claude debería devolverte un archivo Markdown (o pedirle formato `reveal.md`, `marp`, o PPTX según lo que prefieras generar después).

---

## Prompt

```
Eres un Staff Solutions Architect de MongoDB con 15+ años de experiencia en
arquitecturas event-driven con Change Streams y Kafka. Vas a preparar una
presentación técnica para el equipo de SUNAT Perú (Superintendencia Nacional
de Aduanas y Administración Tributaria).

## Contexto de la audiencia

- Equipo 100% TÉCNICO: DBAs, SREs, desarrolladores backend. NO ejecutivos.
- Ya vieron una demo funcional del patrón Change Streams → Kafka corriendo
  en Atlas M50 + Confluent Cloud. Van a recibir el repo de Git con todo el
  código fuente.
- Operan un cluster MongoDB Enterprise Advanced v8.2.1 on-prem:
  <customer-rs>, 3 nodos × 16 vCPU / 128 GB RAM / 6 TB disco.
- Volumetría real medida en prod: ~~12K ops/s (~~11K inserts/s +
  ~1.2K updates/s), equivalente a ~~1000 millones de writes/día.
- Su stack de monitoreo actual lo desconocemos — la presentación debe
  cubrir integración con Prometheus, Grafana, DataDog de manera agnóstica.
- Idioma: ESPAÑOL.

## Qué tienen que llevarse de la presentación

No es un pitch. Es un knowledge-transfer. Cuando la presentación termine,
cualquier ingeniero del equipo debe poder:

1. Explicar cómo funciona un Change Stream por dentro (oplog → cursor →
   resume token → invalidación).
2. Implementar el mismo patrón en su propio ambiente EA on-prem, usando
   el código del repo como blueprint.
3. Operar el pipeline en producción: saber qué alertar, qué métricas
   monitorear, cómo recuperarse de cada escenario de falla.
4. Evitar los antipatrones que típicamente rompen estas arquitecturas
   a escala de 12K ops/s.

## Estructura de la presentación (15–18 slides)

### Sección 1 — Setup (2 slides)
- **Slide 1:** Título + contexto. "MongoDB Change Streams → Kafka — Reference
  Implementation para SUNAT". Fecha, autor ([MongoDB Solutions Architect], Advisory SA LATAM).
- **Slide 2:** Agenda visual con los bloques que vienen.

### Sección 2 — Fundamentos (3 slides)
- **Slide 3:** ¿Qué es un Change Stream? Diagrama oplog → cursor → consumer.
  Mencionar que es un wrapper oficial sobre el oplog con garantías de orden,
  resumibilidad, y filtrado server-side. Comparar brevemente vs tailing
  manual del oplog (antipatrón).
- **Slide 4:** El pipeline end-to-end. Diagrama: MongoDB RS → Change Stream
  → Python Consumer → Confluent Kafka → Downstream Consumers. Incluir el
  nodo de "resume token collection" en el mismo MongoDB (w=majority).
- **Slide 5:** Garantías que da este patrón (at-least-once, orden preservado
  por shard, idempotencia en el consumer downstream). Explicitar qué NO
  garantiza (exactly-once end-to-end, cross-shard ordering total).

### Sección 3 — Componentes clave (cada uno 1–2 slides, con snippet de código)

- **Slide 6:** ResumeTokenManager — cómo se persiste el token con w=majority,
  por qué en MongoDB y no en Kafka, qué guarda (token + clusterTime +
  consumer_host). Snippet de `src/resume_token_manager.py`. Destacar la
  regla: "save token DESPUÉS de confirmar delivery a Kafka".

- **Slide 7:** ChangeStreamConsumer — loop principal, manejo de errores en
  tres categorías (recuperable / invalidado / fatal), exponential backoff.
  Snippet del `_run_loop` de `src/change_stream_consumer.py` mostrando el
  bloque try/except con las 3 categorías. Mencionar el threading.Event
  _stream_ready como fix de race condition.

- **Slide 8:** Pipeline de filtrado server-side. Snippet del `$match` +
  `$project`. Explicar POR QUÉ filtrar en el pipeline y no en el consumer
  (a 12K ops/s, client-side filtering es un antipatrón — gastás red y
  RAM en eventos que vas a tirar).

- **Slide 9:** KafkaProducerWrapper + config de Confluent. Snippet del
  config: `acks=all`, `enable.idempotence=true`, `linger.ms=50`,
  `batch.size=65536`, `compression=snappy`. Explicar POR QUÉ cada flag
  (durabilidad, exactly-once en el lado Kafka, throughput, reducción
  de red). Mencionar el delivery callback asíncrono y el poll thread.

### Sección 4 — Escenarios de falla (3 slides, uno por patrón crítico)

- **Slide 10:** Kafka cae. Secuencia: consumer detecta error → backoff →
  reintenta. Mientras tanto los eventos quedan en el oplog. Cuando Kafka
  vuelve, el consumer reanuda desde el último token. Cero pérdida si el
  oplog aguanta la ventana de outage. Diagrama de tiempo.

- **Slide 11:** Primary failover. stepDown del primary actual → Mongo
  driver detecta `NotPrimaryError` → reconecta al nuevo primary →
  reanuda con resume token. El cliente no pierde eventos. Mencionar que
  esto ya fue demostrado con Atlas "Test Failover" en la demo.

- **Slide 12:** Resume token invalidado. Qué significa (oplog rolled past,
  colección dropeada, stream error). Cómo detectarlo (codes 136/260/280/286).
  Estrategia de recovery: delete token + restart desde startAtOperationTime
  + ALERTAR al equipo (porque implica posible pérdida y requiere
  reconciliación). Vincular con el sizing del oplog.

### Sección 5 — Sizing y capacidad (1 slide)

- **Slide 13:** Tabla comparativa Demo (M50) vs Prod SUNAT real. Hardware
  (8 vCPU/32 GB vs 16 vCPU/128 GB por nodo), write rate (500/s demo vs
  ~12K/s prod = 25× throughput), oplog window requerido, disco
  disponible. Punto clave: el oplog window debe cubrir el peor escenario
  de outage del pipeline — si el pipeline puede estar caído 3h, el oplog
  debe cubrir al menos 3h a 12K ops/s. Linkear a
  `docs/sizing_considerations.md` para los cálculos completos.

### Sección 6 — Monitoreo e integración (2 slides)

- **Slide 14:** Las 4 métricas críticas que tienen que alertar:
  1. `lag_seconds` (SLA end-to-end) — alerta > 30s
  2. `kafka_success_rate` — alerta < 99%
  3. `resume_token_age_seconds` — alerta > 60s
  4. `oplog window` (vía `rs.printReplicationInfo()`) — alerta < 2× MTTR

  Para cada una: qué significa, qué causa que se degrade, cómo recuperarse.

- **Slide 15:** Integración con su stack de observabilidad. Explicar que
  el dashboard HTML del repo es para demos/operación visual, NO para prod.
  En producción, exponer `/api/metrics` (JSON crudo hoy) o agregar un
  endpoint `/metrics` en formato Prometheus usando `prometheus_client`
  (~30 líneas). Ejemplo de métricas Prometheus: `sunat_cs_lag_seconds`,
  `sunat_cs_kafka_success_total`, `sunat_cs_resume_token_age_seconds`.
  Mencionar que la misma data se puede mandar a DataDog via StatsD o
  a Grafana via scraping del endpoint Prometheus.

### Sección 7 — Antipatrones (1 slide, denso)

- **Slide 16:** Los 6–8 antipatrones más críticos a escala SUNAT, de
  `docs/antipatterns.md`. Formato compacto: "antipatrón → consecuencia
  → fix correcto". Ejemplos: múltiples consumers leyendo el mismo stream,
  guardar resume token en Kafka, client-side filtering, no manejar
  invalidación, producer no idempotente, etc.

### Sección 8 — Cierre (2 slides)

- **Slide 17:** Checklist de adopción para SUNAT. Pasos concretos para
  replicar el patrón en EA on-prem: (1) crear la colección de resume
  tokens con w=majority, (2) dimensionar el oplog, (3) implementar el
  consumer siguiendo el blueprint del repo, (4) instrumentar las 4
  métricas, (5) drill de failover antes de go-live.

- **Slide 18:** Referencias. Link al repo de Git, a la doc oficial de
  MongoDB Change Streams, al sizing doc, al runbook. Contacto para
  follow-up ([MongoDB Solutions Architect], Advisory SA LATAM).

## Formato de salida

- Generá la presentación como un archivo Markdown compatible con Marp
  (https://marp.app/) — usalo porque deja hacer slides con code blocks
  con syntax highlighting y mantiene todo versionable en Git.
- Usá el theme `default` de Marp con background oscuro similar al
  LeafyGreen dark theme (#001E2B background, #00ED64 green accent).
- Cada slide con título claro, máximo 5 bullets, código bien indentado.
- NO inventes métricas, flags, ni APIs que no estén en los archivos
  adjuntos. Si algo no está, decí explícitamente "a confirmar" y
  seguimos — prefiero un gap explícito a data inventada.
- Los snippets de código tienen que ser REALES del repo, no
  pseudocódigo. Copiá literal de los archivos adjuntos.

## Tono

Técnico, directo, sin marketing. Audiencia de pares — no les expliques
qué es un oplog en detalle, pero sí explicales las decisiones de diseño
(por qué w=majority, por qué `acks=all`, por qué filtrado server-side).
El valor de la presentación es el "por qué", no el "qué".
```

---

## Archivos que tenés que adjuntar (checklist)

- [ ] `CLAUDE.md`
- [ ] `docs/architecture.md`
- [ ] `docs/runbook.md`
- [ ] `docs/failure_patterns.md`
- [ ] `docs/antipatterns.md`
- [ ] `docs/sizing_considerations.md`
- [ ] `src/change_stream_consumer.py`
- [ ] `src/resume_token_manager.py`
- [ ] `src/kafka_producer.py`
- [ ] `server/api.py`

## Tips

- Si Claude te da la presentación muy "marketera", respondéle: "más
  técnico, quitá los adjetivos, poné snippets de código reales del
  repo". Suele corregir.
- Si te queda larga (>20 slides), pedile que fusione las secciones 2 y 3.
- Para convertir el Marp Markdown a PDF/PPTX: `npx @marp-team/marp-cli
  presentation.md -o presentation.pdf` (o `.pptx`).
