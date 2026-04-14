# Guión de la sesión — Demo SUNAT

**Fecha:** Martes 14 abril 2026, 3:00–5:30 pm
**Duración objetivo:** 90–110 minutos (con buffer para Q&A entre bloques)
**Audiencia:** [cliente líder técnico] (líder), [cliente DBA lead], [cliente SRE] + equipo técnico SUNAT (DBAs, devs, SREs)
**Presentador:** [MongoDB Solutions Architect] (Advisory SA LATAM, MongoDB)
**Cliente comercial presente:** Luis Galván (CSM), Juan Navarro (AE)
**Setup técnico:** dashboard corriendo en `http://44.201.147.154:8800/` (EC2)

---

## Cómo usar este guión

- Lo que está en **bloques con `>` y entre comillas** es lo que decís *literal* — está escrito en lenguaje hablado, no técnico-formal. Podés leerlo o parafrasearlo.
- Las cajas **🎯 Cubre punto SUNAT #X** te dicen qué requerimiento del correo estás satisfaciendo en cada bloque. Mencionalo en voz alta — el cliente quiere ver que estás respondiendo a lo que pidió.
- Las cajas **💡 Analogía** son comparaciones simples para explicar conceptos técnicos. Usá la que te quede más natural.
- Las cajas **❓ Si preguntan** son anticipaciones: ya tenés la respuesta lista.
- Las cajas **👀 Mostrar en pantalla** te recuerdan dónde apuntar (dashboard, terminal, doc).

---

## Los 7 puntos que SUNAT pidió cubrir

Estos son los puntos del correo de [cliente líder] — los recibís marcados a lo largo del guión.

| # | Pedido | Bloque que lo cubre |
|---|---|---|
| **1** | Diseño del patrón / arquitectura Change Streams → Kafka + consideraciones de volumen | Bloques 1, 2, 3 |
| **2** | Cómo manejar interrupción / caída de Kafka | Bloque 4 (demo 02) |
| **3** | Falla de un miembro del replica set | Bloque 5 (demo 03) |
| **4** | Opciones para monitorear el change stream | Bloque 7 (dashboard + demo 05) |
| **5** | Límites y best practices de alta concurrencia | Bloque 6 (demo 04) + Bloque 2 (sizing) |
| **6** | Antipatrones (añadido por [cliente líder]) | Bloque 9 |
| **7** | mongoimport insert vs upsert (añadido por [cliente líder]) | Bloque 8 (demo 07) |

---

## Estructura sugerida

| # | Bloque | Tiempo | Demo / artefacto | Pto SUNAT |
|---|---|---|---|---|
| 0 | Intro y objetivos | 5 min | (verbal) | — |
| 1 | Arquitectura del patrón | 10 min | `docs/architecture.md` | **1** |
| 2 | Sizing con sus números reales | 10 min | `docs/sizing_considerations.md` | **1, 5** |
| 3 | Demo 01: Happy Path | 6 min | `python -m demos.01_happy_path` | **1** |
| 4 | Demo 02: Kafka cae, resume token salva | 10 min | `python -m demos.02_kafka_failure` | **2** |
| 5 | Demo 03: Failover del replica set | 10 min | `python -m demos.03_replica_failover` | **3** |
| 6 | Demo 04: Alta concurrencia | 10 min | `python -m demos.04_high_concurrency` | **5** |
| 7 | Monitoreo (dashboard + demo 05) | 10 min | EC2 dashboard + `demos.05_monitoring` | **4** |
| 8 | Demo 07: mongoimport patterns | 8 min | `python -m demos.07_mongoimport_patterns` | **7** |
| 9 | Antipatrones | 6 min | `docs/antipatterns.md` | **6** |
| 10 | Failure patterns + Q&A | 12 min | `docs/failure_patterns.md` | todos |
| 11 | Cierre y próximos pasos | 3 min | (verbal) | — |

**Total:** ~100 min con holgura para preguntas

---

## Bloque 0 — Intro (5 min)

> "Buenas tardes a todos. Antes de arrancar quiero asegurarme de algo importante: lo que van a ver hoy **NO es un POC con sus datos**. Es una **reference implementation** — una implementación de referencia, completa y funcional, del patrón Change Streams → Kafka, corriendo contra MongoDB Atlas y Confluent Cloud. Todo el código, todos los documentos, los van a recibir hoy mismo en un repo de GitHub. La meta de las próximas dos horas es que cuando salgan de esta sala, ustedes tengan un blueprint que puedan replicar 1:1 en su ambiente Enterprise Advanced en sus propios servidores."

> "La sesión está estructurada para cubrir los 7 puntos que [cliente líder] nos pidió en el correo. Voy a ir marcándolos a medida que avanzamos para que vean exactamente dónde respondemos cada cosa. Si en algún momento tienen una pregunta, levanten la mano — prefiero que cortemos a que se queden con la duda."

> "Los demos los voy a correr en vivo. Si algo se rompe en vivo, mejor — vamos a ver cómo se recupera. Eso es parte del valor. ¿Listos? Arrancamos."

**👀 Mostrar en pantalla:** dashboard ya cargado en `http://44.201.147.154:8800/`

---

## Bloque 1 — Arquitectura (10 min)

### 🎯 Cubre punto SUNAT #1 — Diseño del patrón / arquitectura

**Abrir** `docs/architecture.md` en pantalla compartida.

### Qué decir

> "Empecemos por lo más básico: ¿qué es un Change Stream y cómo encaja con Kafka? Un Change Stream es una API de MongoDB que les da una vista en tiempo real de todos los cambios que ocurren en una colección — inserts, updates, deletes, replaces. Por debajo del capó, lee del **oplog** del replica set, que es el log binario que MongoDB ya escribe para mantener sincronizados los nodos. La diferencia con leer el oplog directamente es que Change Streams les da garantías de orden, resumibilidad, y filtrado server-side. Es la API oficial y soportada para hacer esto."

**💡 Analogía simple:**
> "Piensen en Change Streams como una **cinta transportadora** que les entrega los cambios de la base de datos a medida que ocurren, en orden. Ustedes están parados al final de la cinta agarrando cada cambio y poniéndolo en otra cinta — Kafka — para que los sistemas downstream lo procesen. La gracia es que si ustedes se van a almorzar, la cinta no se detiene: cuando vuelven, gracias al **resume token**, retoman exactamente desde el último cambio que agarraron, sin perder ninguno."

### Los 4 conceptos que TIENEN que entender

**1. El pipeline lógico**

> "El patrón completo tiene tres componentes: (1) MongoDB con su replica set, donde están sus datos. (2) Un proceso consumer — el componente nuevo que van a desplegar — que abre un Change Stream contra una colección, recibe cada cambio y lo publica a Kafka. (3) Confluent Kafka, que distribuye esos eventos a los consumidores downstream que ustedes ya tienen o van a construir."

**👀 Mostrar:** §1 de `architecture.md` (diagrama lógico)

**2. El orden de las 3 operaciones — la regla de oro**

> "Acá va lo más crítico de toda la presentación. Por cada change event que el consumer recibe, hace **tres operaciones, en este orden exacto**:
>
> 1. Publica el evento a Kafka.
> 2. **Espera el ack** de Kafka — la confirmación de que el broker recibió y persistió el mensaje.
> 3. **Recién entonces** persiste el resume token en MongoDB con `w=majority`.
>
> Si invierten ese orden — si guardan el resume token ANTES de confirmar el ack de Kafka — y el proceso se cae en el medio, cuando arranque de nuevo va a saltar ese evento. Pérdida silenciosa, sin error, sin alerta. **Esto es el bug número uno que vemos en clientes que implementan este patrón mal.**"

**💡 Analogía:**
> "Es como mandar un paquete por correo: ustedes no marcan el paquete como 'enviado' hasta que el servicio postal les da el comprobante. Si lo marcan antes y se cae el sistema, piensan que mandaron algo que en realidad nunca salió."

**3. La decisión clave: leer desde un secondary dedicado**

> "Otra decisión arquitectónica importante: el consumer **no se conecta al primary**. Se conecta al replica set completo y le pide al driver que prefiera leer de un secondary específico, que ustedes van a tagear con un label tipo `role:changestream`. ¿Por qué? Porque a 12 mil ops por segundo de write rate, el primary ya está saturado escribiendo. Si encima le meten un cursor de Change Stream que le va a leer todo el oplog, le agregan latencia al write path y a sus aplicaciones críticas. Leer del secondary les da el mismo resultado — Change Streams en secondaries funciona idéntico — sin tocar al primary."

**👀 Mostrar:** §5 de `architecture.md`

**4. La connection string (matiz importante)**

> "El consumer **siempre** se conecta al replica set completo, no a un host individual. Usamos `readPreference=secondaryPreferred` con un tag `role:changestream`. Subrayo el `Preferred`:
>
> - Si ese secondary cae, el driver elige automáticamente otro secondary — el cursor se rebindea solo, el resume token retoma, cero pérdida.
> - Si caen los **dos** secondaries, `secondaryPreferred` cae al primary como último recurso. El pipeline sigue funcionando aunque cargue al primary unos minutos.
> - Si hubiéramos puesto `readPreference=secondary` (estricto, sin el `Preferred`), el pipeline se **bloquea** cuando no quede ningún secondary. Y eso es peor que cargar al primary unos minutos.
>
> La filosofía: mantener el pipeline vivo vale más que proteger al primary unos minutos cuando el cluster está degradado."

**👀 Mostrar:** §5.1 de `architecture.md` (URI completa)

### Frase de cierre del bloque

> "Resumen del bloque: el patrón son **tres piezas** — Mongo, consumer, Kafka — y **una regla de oro** — produce, ack, save token, en ese orden. Todo lo que viene a continuación es construir sobre estos cimientos."

---

## Bloque 2 — Sizing con sus números reales (10 min)

### 🎯 Cubre puntos SUNAT #1 (consideraciones de volumen) y #5 (límites alta concurrencia)

**Aquí es donde marcamos la diferencia.** Abrir `docs/sizing_considerations.md`.

### Qué decir

> "Cuando recibimos su pedido, lo primero que hicimos fue pedirles muestras reales de su workload. [cliente DBA] nos mandó un archivo `currentOp` en la muestra recibida con datos crudos del cluster `<customer-rs>`. A partir de ahí pudimos hacer cálculos reales, no estimaciones. Estos son los números:"

**👀 Mostrar:** §2 de `sizing_considerations.md`

| Métrica | Valor calculado |
|---|---|
| Insert rate | ~~11K ops/s |
| Update rate | ~~1.2K ops/s |
| **Total write ops** | **~~12K ops/s** |
| Writes/día | ~1 074 millones |
| Tamaño promedio doc | ~1.8 KB (sus datos reales) |

> "~1000 millones de writes al día. Para que dimensionen el orden de magnitud: eso es más alto que el throughput de escritura de muchos sistemas bancarios que ven en LATAM."

### Las 4 consecuencias de ese volumen

**1. Throughput de Kafka**

> "A ~12K eventos por segundo, con un tamaño promedio de payload de unos 1.8 KB, estamos hablando de **~22 MB/s sin compresión**. Con `compression.type=snappy` que es lo que recomendamos, baja a unos **~10 MB/s**. Eso es perfectamente cómodo para Confluent — no es un volumen alto para Kafka."

**2. Volumen diario de Kafka**

> "10 MB/s sostenidos durante un día son ~835 GB/día. Con replication factor 3 que es el estándar de Confluent, son ~2.5 TB/día de almacenamiento bruto. Por eso recomendamos **retención de 7 días**, no 30 — porque los consumidores downstream son idempotentes y pueden reprocesar desde MongoDB si necesitan más historia."

**3. El oplog — ESTE ES EL PUNTO MÁS CRÍTICO**

**👀 Mostrar:** §4 de `sizing_considerations.md`

> "A ~12K ops/s, el oplog crece **rapidísimo**. Para que el oplog tenga una ventana de 24 horas — que es nuestra recomendación mínima para SUNAT — necesitan reservar aproximadamente **1 TB de oplog**. Hoy ustedes tienen el disco al 93% (~5.5 TB usados de 6 TB disponibles). Eso es un **bloqueante**, no una sugerencia. Antes de habilitar Change Streams en producción tienen que resolver el espacio en disco."

**❓ Si preguntan "¿por qué 24h específicamente?":**
> "Porque ese es el peor escenario realista de outage del pipeline downstream. Si Confluent tiene un incidente, si hay mantenimiento de red, si el consumer se cae y nadie lo nota un fin de semana — quieren que el oplog tenga suficiente historia para que cuando todo vuelva, el resume token siga siendo válido y puedan reproducir los eventos perdidos. **Si el oplog se rolla más allá del token, hay pérdida silenciosa.**"

**💡 Analogía:**
> "Piensen en el oplog como un **buffer circular**. Tiene un tamaño fijo, y cuando se llena empieza a borrar lo más viejo. Mientras el consumer esté consumiendo más rápido de lo que entra, todo bien. Pero si el consumer se atrasa o se cae, los eventos viejos se pierden. La pregunta de sizing es: ¿cuánto tiempo puede estar caído mi consumer antes de perder datos? La respuesta tiene que ser **al menos 2 veces el peor MTTR realista**."

**4. Configuración del topic Kafka**

> "Para soportar ~12K ev/s con buena distribución, recomendamos el topic así:
> - **24 particiones** (permite escalar consumer groups en el lado downstream)
> - **Replication factor 3** (estándar Confluent, durabilidad)
> - **Retención 7 días** (suficiente con consumidores idempotentes)
> - **Compresión: snappy** (balance entre CPU y red)"

**👀 Mostrar:** §7 de `sizing_considerations.md`

### Frase de cierre del bloque

> "Resumen: sus números reales nos dicen ~12K ops/s, ~22 MB/s en Kafka, y un oplog mínimo de 1 TB. **Antes de cualquier go-live, resuelvan el 93% de disco.** Es el único bloqueante crítico que detectamos."

---

## Bloque 3 — Demo 01: Happy Path (6 min)

### 🎯 Cubre punto SUNAT #1 (validación del patrón end-to-end)

```bash
python -m demos.01_happy_path
```

### Cómo narrar mientras corre

> "Antes de meternos en escenarios de falla, quiero que vean el camino feliz: todo funciona, ningún componente cae. Esto es lo que ven los downstream consumers el 99.9% del tiempo."

> "Lo que va a pasar: voy a insertar **100 documentos** simulando contribuyentes — cada uno tiene su RUC, razón social, estado, condición, todo lo que tiene un padrón. Después voy a hacer **20 updates** sobre algunos de esos docs."

> "Mientras tanto, el consumer del dashboard está abierto contra la colección con un Change Stream. Cada insert genera un evento `insert`, cada update genera un evento `update`. El consumer los toma, los serializa, los publica a Kafka, espera el ack, y persiste el resume token. **Las tres operaciones que mencioné antes**, en ese orden."

> "Apunten al dashboard mientras corre."

**👀 Mostrar:** dashboard en paralelo. Apuntar a:
- KPIs subiendo (events/sec, total events)
- Pipeline diagram con los nodos verdes
- Event log live mostrando cada cambio
- Resume token age en cero (se actualiza cada evento)

### Después que termina

> "Ven el resumen final: 100 docs en MongoDB, 100 inserts vistos por el consumer, 20 updates vistos, **120 eventos totales**, 120 entregados a Kafka, **cero errores**, lag de menos de 5 segundos."

> "El gap en el dashboard dice +0 — eso significa que todos los inserts que llegaron a MongoDB ya fueron procesados y entregados a Kafka. Cero divergencia."

### Frase de cierre

> "Esto es el baseline. A partir de acá vamos a romper cosas a propósito y vamos a ver cómo se recupera."

---

## Bloque 4 — Demo 02: Kafka Failure (10 min)

### 🎯 Cubre punto SUNAT #2 — Cómo manejar interrupción / caída de Kafka

```bash
python -m demos.02_kafka_failure
```

### Por qué este demo importa para SUNAT

> "Esto responde directamente a la pregunta de [cliente líder] del correo: ¿qué pasa si Kafka deja de estar disponible? Mantenimiento del cluster, network partition, broker en outage — escenarios reales. La pregunta de fondo es: **¿pierdo eventos?**"

> "Spoiler: no, si implementaron el patrón bien."

### Cómo narrar las 3 fases

**Fase 1 — Kafka OK (~30 segundos)**

> "Arranco con todo funcionando. Voy a insertar 50 documentos, el consumer los procesa y los publica a Kafka. Esperen y miren el dashboard."

**Fase 2 — Kafka 'cae' (~1 minuto)**

> "Ahora simulo que Kafka se cae. **Lo que hago en realidad** es detener el consumer del dashboard — porque cortar Confluent en vivo es complicado, pero el efecto es el mismo: el consumer no puede publicar a Kafka. Es exactamente lo que pasaría si Confluent estuviera caído o inalcanzable."

> "Mientras el consumer está parado, voy a insertar **50 docs más** a MongoDB. Esos 50 cambios quedan en el oplog de Mongo, pero **no llegan a Kafka** porque no hay nadie publicándolos."

> "Miren el dashboard ahora. ¿Ven el card de 'Pipeline Counts'? El **Gap saltó a +50 y se puso rojo**. Eso significa: hay 50 eventos en MongoDB que Kafka no ha visto. **En un sistema sin resume token, esto sería pérdida silenciosa.** En el nuestro no, porque el resume token quedó congelado en el evento 50 — no avanzó."

**Fase 3 — Restauración (~30 segundos)**

> "Ahora voy a arrancar un consumer **completamente nuevo** — instancia Python fresca, simulando que reiniciamos el proceso. Lo único que comparte con el anterior es **el resume token persistido en MongoDB**. Vean lo que pasa."

> "Catchup en vivo. En segundos, el consumer nuevo se entera del último token, abre el Change Stream con `resume_after`, MongoDB le devuelve los 50 eventos pendientes desde el oplog, los publica a Kafka, **y el Gap vuelve a cero**."

> "100 docs en MongoDB, 100 entregados a Kafka, **cero pérdida**. Esto es **at-least-once garantizado**."

### Frase clave (decirla literal)

> "El resume token es el seguro de vida del pipeline. Está persistido en MongoDB con `w=majority`, lo que significa que está replicado a la mayoría de nodos del replica set antes de considerarse guardado. Si el host del consumer se prende fuego — literal — y arrancan otro consumer en otro host, va a leer ese token y reanudar exactamente donde quedó el anterior."

### ❓ Anticipar preguntas

**Q: "¿Qué pasa si el consumer está caído más tiempo que la ventana del oplog?"**
> "Ahí sí pierden los eventos que estén fuera de la ventana. Por eso es crítico el sizing del oplog del bloque anterior. Y por eso recomiendo alertar sobre `resume_token_age_seconds` — si pasa de 30 minutos sin avanzar, alguien tiene que despertar a oncall **antes** de llegar al límite del oplog."

**Q: "¿Por qué `w=majority` y no `w=1`?"**
> "Con `w=1` el token está confirmado solo en el primary. Si el primary cae justo después de guardar el token y antes de replicarlo, ese token no existe en los secondaries — y cuando hagan failover, arrancan desde un token más viejo y reprocesan eventos. Que es OK porque downstream es idempotente, pero `w=majority` es más limpio: o el token está en la mayoría del cluster o no se considera guardado."

---

## Bloque 5 — Demo 03: Replica Failover (10 min)

### 🎯 Cubre punto SUNAT #3 — Falla de un miembro del replica set

```bash
python -m demos.03_replica_failover
```

### Por qué este demo importa para SUNAT

> "El replica set de ustedes — `<customer-rs>` — tiene 3 nodos. La pregunta de [cliente líder]: ¿qué pasa si uno se cae? Especialmente si el que se cae es el **primary**, porque ahí el cluster tiene que elegir uno nuevo. ¿El consumer sobrevive? ¿Pierde eventos? ¿Cómo se recupera?"

### Cómo correr este demo (ojo, es interactivo)

> "Este demo es un poco distinto: voy a arrancar inserts continuos a 5 docs por segundo, **en un loop infinito**, hasta que yo apriete Enter. Mientras tanto voy a la consola de Atlas y disparo un **Test Failover** desde la UI — eso le hace `stepDown` al primary actual y fuerza una elección de un nuevo primary. Es exactamente lo que pasaría en su ambiente si el primary se cayera o si ustedes hicieran un mantenimiento."

> "Lo que tienen que mirar: **dos cosas en paralelo**."
> 1. **El terminal**: cada 5 segundos imprime el estado: cuántos inserté, cuántos llegaron a Kafka, cuál es el primary actual, cuántos retries lleva el consumer.
> 2. **El dashboard**: el card 'STATUS' va a oscilar entre `running → retrying → running` cuando ocurra el failover.

### Cómo narrar mientras pasa el failover

> "Voy a Atlas… clusters… los tres puntitos… Test Resilience… Test Primary Failover… Run Test."

> "Atlas está reiniciando el primary actual. Vean el terminal: en algún momento van a ver `status=retrying` y los retries van a empezar a subir. Eso es el driver de Mongo detectando `NotPrimaryError` y haciendo backoff."

> "Ahora — vean — el primary cambió. **Imprimió la flecha amarilla con PRIMARY CHANGED**. El driver detectó al nuevo primary, **el cursor del Change Stream se rebindeó solo** (no tuvimos que hacer nada en el código), y el consumer retomó. Los retries paran de subir, status vuelve a `running`."

> "Lo más importante: durante todo este tiempo, **MongoDB siguió aceptando inserts** porque la elección de primary tarda solo unos segundos. Algunos de esos inserts pueden haber ocurrido cuando el cursor estaba reconectándose, y los recuperamos del oplog gracias al resume token. Vean los contadores al final: inserted = kafka delivered. Cero pérdida."

### Frase clave

> "El cursor de Change Stream sobrevive al failover gracias a que el resume token es **interpretable por cualquier nodo del replica set**. No depende del primary específico. Es metadata del oplog, y el oplog está replicado."

### ❓ Anticipar preguntas

**Q: "¿Y si caen los 3 nodos a la vez?"**
> "Ahí no hay nada que el código pueda hacer — es un outage total. Cuando vuelva el cluster, el consumer reanuda desde el resume token guardado, **siempre y cuando el oplog cubra esa ventana de outage**. Volvemos al punto del sizing: el oplog tiene que cubrir su peor escenario."

**Q: "¿El consumer necesita configuración especial para esto?"**
> "No. El driver de pymongo maneja el reconnect automáticamente. Lo único que ustedes hacen en el código es atrapar `AutoReconnect` y `NotPrimaryError` como **errores recuperables** — no fatales — y dejar que el driver haga su trabajo. En el repo está implementado en `change_stream_consumer.py`, líneas 28–33."

**👀 Mostrar:** abrir `change_stream_consumer.py` en el editor, mostrar `RECOVERABLE_ERRORS`

---

## Bloque 6 — Demo 04: Alta concurrencia (10 min)

### 🎯 Cubre punto SUNAT #5 — Límites y best practices alta concurrencia

```bash
python -m demos.04_high_concurrency
```

### Cómo introducirlo

> "Hasta acá vimos el patrón funcionando con volúmenes pequeños. Ahora le metemos presión. Este demo tiene **4 fases**, cada una estresa el pipeline de manera distinta. La idea es darles intuición de cómo se comporta a distintos perfiles de carga, no solo en el promedio."

### Las 4 fases — qué representan en mundo real

**Fase 1 — Baseline 100 inserts/s × 15 segundos = 1 500 inserts**
> "Esto es el ritmo crucero del demo. Equivale a una carga normal sostenida. Lo que validamos: el pipeline aguanta sin que el lag crezca."

**Fase 2 — Spike 500 inserts/s × 10 segundos = 5 000 inserts**
> "Esto es 5 veces el baseline durante 10 segundos. Simula un **pico** — por ejemplo, cuando se abre la ventana de declaraciones tributarias y miles de contribuyentes empiezan a actualizar al mismo tiempo. Lo que validamos: el consumer absorbe el pico sin perder eventos. Esto funciona porque Kafka tiene back-pressure natural — `linger.ms` y `batch.size` permiten que el productor agrupe mensajes y mantenga throughput alto."

**Fase 3 — Burst 5 000 docs en un solo `insertMany`**
> "Esto es el caso extremo. Imaginen que alguien corre una carga masiva — un `mongoimport`, una migración batch, un seed inicial. **5 000 documentos llegan al oplog en ~300 milisegundos**. Lo que validamos: el consumer drena el backlog sin caerse. El **lag sube a unos 10 segundos** mientras drena, pero **baja a cero**. Esto es importante: lag alto temporalmente no es un error, es backpressure normal. Lo que sí sería malo es lag que **no baja**."

**Fase 4 — Concurrent 4 threads × 60/s × 10 segundos = 240/s efectivo**
> "Esto simula múltiples aplicaciones escribiendo a MongoDB **al mismo tiempo**. En el mundo real, ustedes tienen muchas apps escribiendo al padrón simultáneamente. El consumer recibe todos esos eventos serializados por el oplog y los procesa en orden. Lo que validamos: no hay race conditions, no hay pérdida, el orden se preserva."

### Mientras corre, narrar

> "Vean el dashboard. Los KPIs `events/sec` y `lag` se mueven con cada fase. En el burst de la fase 3 van a ver el lag dispararse y después caer."

### Cierre obligado — el mensaje sobre escala

> "Este demo está corriendo en un **Atlas M50**: 8 vCPU, 32 GB de RAM por nodo, 3 nodos. Su producción de SUNAT tiene **2 veces más CPU y 4 veces más RAM por nodo** — 16 vCPU, 128 GB por nodo. Y lo más importante: están operando a un **throughput 25 veces más alto** — ~12K ops/s reales medidos vs 500/s de pico en este demo."

> "Lo que quiero que se lleven: **los patrones son idénticos**. Resume tokens, at-least-once, server-side filtering, exponential backoff. Lo único que cambia es la escala. Y ustedes **ya tienen el hardware** para sostener su escala — lo demostraron sus propias mediciones. Lo que falta es implementar el patrón siguiendo el blueprint del repo, con los flags correctos del producer Kafka, y con las alertas que vamos a ver en el siguiente bloque."

> "Los cálculos completos extrapolados a sus ~12K ops/s reales están en `docs/sizing_considerations.md`. Por ejemplo: con 24 particiones del topic Kafka, cada partición recibe ~520 eventos/s, lo cual es muy cómodo para Confluent."

### ❓ Anticipar preguntas

**Q: "¿Cuántos consumers podemos correr en paralelo?"**
> "Para el patrón Change Stream → Kafka, **un solo consumer** lee del stream — no se paraleliza el consumer en sí, porque dos consumers leyendo el mismo stream con el mismo `stream_name` van a competir por el mismo resume token y van a procesar eventos en duplicado **y desordenadamente**. Esto es el antipatrón #5 que vamos a ver más adelante."

> "Lo que sí pueden paralelizar es **del lado de Kafka hacia abajo**: muchos consumer groups del lado downstream procesando las 24 particiones en paralelo. Y si necesitan más throughput del lado del consumer Mongo→Kafka — que con ~12K ops/s **no van a necesitarlo** — pueden particionar el Change Stream por filtro: un consumer mira RUCs que empiezan con 1, otro con 2, etc. Pero arranquen con un solo consumer; va a sobrarles capacidad."

---

## Bloque 7 — Monitoreo (10 min)

### 🎯 Cubre punto SUNAT #4 — Opciones para monitorear el Change Stream

### Parte A — El dashboard web

**👀 Mostrar:** cambiar a la pestaña con el dashboard EC2 (`http://44.201.147.154:8800/`)

> "Antes de hablar de integración con sus herramientas existentes, déjenme mostrarles qué métricas tiene sentido monitorear, usando el dashboard que armé como referencia visual."

> "Arriba a la izquierda tienen los **4 KPIs críticos**:"

1. **Events/sec** — throughput instantáneo. Si baja a cero y MongoDB sigue recibiendo escrituras, **algo está mal**.
2. **Total Events** — contador acumulado. Útil para verificar continuidad.
3. **Lag** — la métrica más importante operativamente. Es el tiempo entre que el evento ocurrió en MongoDB y que el consumer lo procesó. **Su SLA real end-to-end.**
4. **Kafka Success Rate** — porcentaje de mensajes que recibieron ack de Kafka. Debería ser 100% siempre.

> "Abajo está el **Pipeline Counts**: cuántos docs hay en MongoDB, cuántos eventos vio el consumer, cuántos llegaron a Kafka, y el **Gap** — la divergencia. En operación normal el Gap es cero. Si crece, significa que MongoDB está adelante del pipeline."

> "Después tienen el **Architecture diagram** — los 4 nodos con su estado, útil para que oncall vea de un vistazo qué componente está sano."

> "El **Event Log** abajo a la izquierda es un stream en vivo (SSE) de cada change event. Sirve para confirmar visualmente que el flujo está activo y para investigar eventos específicos."

> "Y a la derecha, el **Resume Token Age**: cuántos segundos desde la última actualización del token. **Si este número crece sin parar, el consumer está congelado** — incluso si no hay errores."

### Parte B — Demo 05 en terminal

> "Para ambientes sin browser, o para integrar con sus runbooks existentes, tenemos lo mismo en terminal."

```bash
python -m demos.05_monitoring
```

> "Es el mismo set de métricas refrescándose cada segundo. Útil para `tmux` panels o si están en una ventana SSH."

### Parte C — Integración con su stack real

> "Acá viene la parte importante para ustedes: el dashboard HTML que les mostré es para **demos y operación visual de baja escala**. **No es lo que recomendamos en producción.** En producción ustedes ya tienen su stack de monitoreo — Prometheus, Grafana, DataDog, Datadog, lo que sea. La pregunta es: ¿cómo integran el consumer ahí?"

> "Hoy, el consumer expone todas sus métricas en un endpoint HTTP: `/api/metrics` devuelve un JSON con todo lo que vieron en el dashboard. Pueden hacer scrape ese JSON desde su stack."

**👀 Mostrar en terminal:**
```bash
curl -s http://44.201.147.154:8800/api/metrics | jq
```

> "Para integración nativa con Prometheus, lo más limpio es agregar un endpoint adicional `/metrics` en formato Prometheus — son ~30 líneas usando la librería `prometheus_client`. Las métricas se exponen como:
>
> ```
> sunat_cs_lag_seconds 3.45
> sunat_cs_kafka_success_total 12450
> sunat_cs_resume_token_age_seconds 0.8
> sunat_cs_events_total{op="insert"} ~11K
> sunat_cs_events_total{op="update"} ~1.2K
> ```
>
> Y desde ahí Grafana dibuja dashboards y AlertManager dispara las alertas. Si ustedes usan DataDog en lugar de Prometheus, `datadog-agent` puede scrapear el mismo endpoint Prometheus, o pueden mandar las métricas vía StatsD desde el código del consumer — son ~10 líneas más."

> "El punto es: **la lógica de captura de métricas ya está**. Lo que falta es el formateo de salida, que es trivial. Si quieren, puedo agregar el endpoint `/metrics` formato Prometheus al repo antes del go-live como next step."

### Las 4 métricas críticas que TIENEN que alertar

> "Más allá de la herramienta, estas son las cuatro métricas que **operativamente** tienen que alertar. Si solo pueden poner 4 alertas en su sistema, son estas:"

| Métrica | Qué significa | Alerta cuando... | Severidad |
|---|---|---|---|
| `lag_seconds` | Tiempo entre el clusterTime del evento y cuando el consumer lo procesó. **Su SLA end-to-end.** | > 30s sostenido por 5 min | P2 |
| `kafka_success_rate` | % de mensajes ack'd por Kafka | < 99% en cualquier ventana de 5 min | P2 |
| `resume_token_age_seconds` | Segundos desde el último avance del token | > 60s | P1 |
| **oplog window** (vía `rs.printReplicationInfo()`) | Cuánto tiempo cubre el oplog actual | < 2× su MTTR de pipeline | P1 |

> "El oplog window lo monitorean directamente desde MongoDB, no desde el consumer. Es una métrica del cluster, no del pipeline. **Esta es la que más subestiman los clientes**, y es la que más caro les sale cuando la oplog se rolla y pierden eventos sin darse cuenta."

### Frase de cierre

> "Resumen del bloque: el dashboard es para demo, sus herramientas existentes son para producción, y las 4 métricas críticas son lag, kafka success rate, resume token age, y oplog window. El runbook tiene los thresholds detallados en la sección 6."

---

## Bloque 8 — Demo 07: mongoimport patterns (8 min)

### 🎯 Cubre punto SUNAT #7 — mongoimport insert vs upsert (pedido específico de [cliente líder])

```bash
python -m demos.07_mongoimport_patterns
```

### Cómo introducirlo

> "[cliente líder], este demo es por su pedido del correo del cliente. Ustedes usan mucho `mongoimport` con flag `--mode upsert` para cargar datos al padrón, y querían entender exactamente qué eventos genera ese comando desde el punto de vista del Change Stream. Vamos a verlo."

### Las 4 fases — narrar cada una

**Fase 1 — `mongoimport --mode insert` con 10 docs nuevos**
> "Cuando hacen `--mode insert` puro, cada doc nuevo genera un evento de `operationType: insert`. Esto es lo intuitivo."

**Fase 2 — `mongoimport --mode upsert` con docs que YA EXISTEN**
> "Acá viene lo no obvio. Cuando hacen `--mode upsert` y los docs **ya existen**, MongoDB no genera un evento `update` ni un evento `insert`. **Genera un evento `replace`.** ¿Por qué? Porque internamente `mongoimport upsert` ejecuta un `replaceOne` con `upsert: true` — reemplaza el doc completo por el nuevo, no hace un merge field por field."

> "**Esto es crítico para ustedes.** Si su consumer downstream solo escucha eventos `insert`, las cargas con `mongoimport upsert` van a parecer **fantasmas**: ustedes saben que cargaron miles de docs, pero el sistema downstream no recibió nada. Los eventos llegan, pero como `replace`, no `insert`."

**Fase 3 — `mongoimport --mode upsert` con docs NUEVOS**
> "Mismo comando, pero ahora los docs NO existen. ¿Qué eventos genera? Eventos `insert`. Porque `replaceOne` con `upsert: true` cuando no encuentra el doc, lo crea — y eso queda registrado en el oplog como un insert."

> "Entonces el mismo comando puede generar `insert` o `replace` **dependiendo del estado previo de la colección**. Su consumer no puede asumir un solo tipo."

**Fase 4 — `update($set)` vs `replace_one()`**
> "Y el último matiz: cuando hacen un update desde código, hay diferencia entre `$set` y `replace_one`. `$set` genera `operationType: update` con un `updateDescription` que dice exactamente qué campos cambiaron. `replace_one` genera `operationType: replace` con el doc completo nuevo y SIN updateDescription."

> "Esto les permite a los consumers downstream ser eficientes con los `update`: en lugar de procesar el doc entero, miran `updateDescription.updatedFields` y solo procesan los campos que cambiaron."

### Frase clave (decirla literal)

> "**Recomendación firme para SUNAT:** el consumer downstream tiene que escuchar **los 4 tipos de eventos** — insert, update, replace, delete — y deduplicar por `document_id`. Si filtran solo por `insert`, van a perder cargas via `mongoimport upsert`. Si filtran solo por `update`, van a perder los `replace` de cargas masivas. **La regla es: capturen todo, deduplique downstream.**"

### ❓ Anticipar preguntas

**Q: "¿Y `delete`? ¿Cómo lo manejamos?"**
> "Los `delete` son eventos especiales: NO traen el documento completo, solo el `documentKey` (el `_id`). Si necesitan saber qué borraron, pueden activar `changeStreamPreAndPostImages` en la colección — eso les da el doc 'antes de borrar' en el evento. Lo demostramos en el demo 06 si tenemos tiempo al final, o lo dejamos como tarea para que lo prueben ustedes."

**Q: "¿Qué pasa con `bulkWrite`?"**
> "`bulkWrite` genera **un evento por cada operación** dentro del bulk. Si el bulk tiene 100 inserts y 50 updates, ven 150 eventos. La ventaja es que MongoDB optimiza el batch en el oplog, así que no hay penalty de performance."

---

## Bloque 9 — Antipatrones (6 min)

### 🎯 Cubre punto SUNAT #6 — Antipatrones (pedido específico de [cliente líder])

**Abrir** `docs/antipatterns.md` en pantalla.

### Cómo introducirlo

> "[cliente líder] pidió específicamente que cubriéramos antipatrones. **Son las cosas que NO hay que hacer.** Cada uno es una historia real de algún cliente que aprendió a la mala. El doc tiene 12 antipatrones; voy a destacar los **5 más relevantes para SUNAT a su escala**, y el resto los leen con calma cuando reciban el repo."

### Los 5 que tienen que cubrir

**Antipatrón #1 — `watch()` sin pipeline (filtrado client-side)**

> "Si abren el Change Stream sin un `$match` en el pipeline, MongoDB les manda **todos los eventos de la colección** y ustedes filtran en el código del consumer. A 12 mil eventos por segundo, esto significa que están moviendo por la red eventos que van a tirar a la basura. CPU, RAM y red gastados por nada. **Siempre filtren server-side** con un `$match` en el pipeline."

> "En el repo, el consumer del dashboard usa exactamente este patrón: `pipeline = [{$match: {operationType: {$in: [insert, update, replace, delete]}}}]`."

**Antipatrón #3 — Guardar el resume token ANTES del ack de Kafka**

> "Ya lo mencioné en el bloque 1, lo repito porque es **EL bug más común**: si guardan el token antes de confirmar el ack de Kafka, y el proceso se cae justo en el medio, cuando arranque va a saltar ese evento. Pérdida silenciosa. **Token DESPUÉS del ack, siempre.**"

**Antipatrón #5 — Múltiples consumers leyendo el mismo stream con el mismo `stream_name`**

> "Si arrancan dos procesos consumer apuntando al mismo `stream_name` en la colección de tokens, los dos van a leer el mismo Change Stream, los dos van a publicar a Kafka **los mismos eventos en duplicado**, y van a competir por escribir el mismo token. Es un desastre."

> "Si necesitan paralelizar, particionen por filtro de pipeline o por shard. **Nunca compartan el `stream_name`.** Para SUNAT con 12k ops/s un solo consumer va a sobrar."

**Antipatrón #6 — Leer del primary cuando está saturado**

> "Si el primary ya está procesando 12 mil writes por segundo, no le agreguen un cursor de Change Stream que va a leer todo el oplog. Crean un secondary con tag `role:changestream`, lo dedican al pipeline, y leen de ahí con `secondaryPreferred`. Lo cubrimos en el bloque de arquitectura."

**Antipatrón #9 — Usar `mongoimport upsert` sin entender qué eventos genera**

> "Acabamos de demostrarlo en el demo 07. Si su consumer downstream solo escucha `insert`, las cargas con `mongoimport upsert` parecen fantasmas. **Capturen los 4 tipos, deduplique downstream.**"

**Antipatrón #11 — Alertas solo de 'process alive'**

> "El error operativo más común: la alerta dice 'consumer process alive', el proceso está corriendo, pero el consumer está colgado en un evento que falla y los `kafka_failures` están en 100%. El proceso vive pero el pipeline está muerto. **Alerten sobre `lag_seconds`, `kafka_success_rate`, y `resume_token_age_seconds`** — no sobre el PID."

### Frase de cierre

> "El doc completo tiene 12 antipatrones. Léanlo en frío con un café. Cada uno tiene un ejemplo de código y la versión correcta al lado. Si solo aplican estos 5, ya están en el 80% del valor."

---

## Bloque 10 — Failure patterns + Q&A (12 min)

**Abrir** `docs/failure_patterns.md`. Mostrar **la tabla resumen** al final del doc.

### Cómo introducirlo

> "Antes de abrir Q&A general, quiero darles un mapa rápido de los escenarios de falla y cómo se recuperan. El doc tiene 6 escenarios cubiertos en detalle, y al final hay una tabla resumen que pueden imprimir y poner al lado del runbook de oncall."

### Los 6 escenarios que cubre el doc

1. **Kafka cae** — ya lo demostramos (demo 02). Recovery: automático vía resume token.
2. **Primary failover** — ya lo demostramos (demo 03). Recovery: automático vía driver retry.
3. **Resume token invalidado** — recovery: borrar token + arrancar desde `startAtOperationTime` actual + **alertar al equipo** (potencial pérdida si se pasó del oplog).
4. **Oplog rolled past** — el peor caso. Pérdida silenciosa de los eventos en la ventana. Recovery: reconciliación manual desde la última sincronización confirmada.
5. **Consumer crash** — recovery: restart del proceso, lee el último token, reanuda.
6. **Network partition prolongada** — recovery: cuando vuelve la red, retry con backoff exponencial; si la partición duró más que la ventana del oplog, ver caso 4.

### Q&A — preguntas anticipadas

**Q: "¿Qué pasa si el consumer está caído más tiempo que el oplog?"**
> "Pérdida silenciosa de los eventos fuera de la ventana. Por eso §4 del sizing doc dice **oplog ≥ 24 horas** y la alerta crítica es `resume_token_age_seconds > 30 minutos` — eso les da margen para reaccionar antes de llegar al límite."

**Q: "¿Podemos correr varios consumers para más throughput?"**
> "Sí, pero **NO** compartiendo el mismo `stream_name`. Particionen por filtro de pipeline — por ejemplo, un consumer con `$match: {ruc: /^1/}` y otro con `$match: {ruc: /^2/}`. Pero arranquen con uno; con 12k ops/s no van a necesitar más."

**Q: "¿Por qué no usar el Kafka Connect MongoDB Source Connector en lugar de Python?"**
> "Es una opción válida y la pueden evaluar. La ventaja del Python custom es **control total** sobre el resume token, las métricas, la lógica de transformación, el manejo de errores. La ventaja del connector es menos código que mantener. Trade-off clásico de build vs buy. **El patrón conceptual es idéntico** — el Connect connector hace exactamente lo mismo por debajo del capó. Si optan por el connector, los antipatrones siguen aplicando."

**Q: "¿Y exactly-once?"**
> "El patrón es at-least-once + idempotencia downstream. Exactly-once con transacciones Kafka es **posible** pero **operacionalmente complejo** — requieren coordinar transacciones distribuidas entre Mongo y Kafka, y la performance baja mucho. Para SUNAT, mi recomendación es: **at-least-once + dedupe downstream por document_id**. Es lo que hacen Netflix, Stripe, y la mayoría de empresas de su escala. Es más simple, más rápido, y igual de correcto si los consumers son idempotentes."

**Q: "¿Cómo migrar de v4 a v8 sin perder eventos?"**
> "Pregunta diferente al tema de hoy, pero rápido: durante la migración, el Change Stream desde el cluster destino (v8) empieza desde 'ahora'. Para no perder, necesitan o (a) un dual-write durante el cutover, o (b) una reconciliación batch al final. Es una sesión separada — si quieren, lo agendamos."

**Q: "¿Qué pasa con shards? Tienen un cluster sharded en producción."**
> "Excelente pregunta. Cuando abren un Change Stream en un cluster sharded, lo abren contra el `mongos` y MongoDB internamente abre cursors en cada shard, los merge en orden de cluster time, y se los entrega como un solo stream. Para ustedes el código es **idéntico** — `db.coll.watch(pipeline)`. La diferencia es operacional: el oplog se calcula **por shard**, así que cada shard tiene su propio oplog window. Y el sizing del consumer puede necesitar ser distinto si tienen distribución desigual entre shards."

**Q: "¿Y si necesitamos reprocesar eventos del pasado?"**
> "Dos opciones. (1) Si el oplog todavía cubre esa ventana, abren un Change Stream con `startAtOperationTime` apuntando al timestamp deseado y reproducen. (2) Si no, leen directamente de la colección con un `find()` y publican a Kafka como si fueran eventos sintéticos. La opción 1 es más fiel pero limitada por el oplog; la 2 es más flexible pero pierde el orden temporal exacto."

**Q: "¿Cuánto tiempo nos tomaría implementar esto en producción?"**
> "Con el repo como blueprint y un ingeniero dedicado: **~2 semanas** para tener una versión funcional en staging. **~4 semanas más** para hacer el hardening operacional — alertas, runbooks, drills de failover, dimensionamiento del oplog, integración con su monitoreo. Total realista: **6 semanas hasta go-live**, asumiendo que resuelven el 93% de disco antes."

---

## Cierre (3 min)

> "Para resumir lo que cubrimos hoy:
>
> - **Punto 1 — Diseño y sizing**: vimos la arquitectura, las 3 reglas de oro, y los cálculos para sus ~12K ops/s reales.
> - **Punto 2 — Kafka cae**: el resume token los protege end-to-end. Cero pérdida si el oplog está bien dimensionado.
> - **Punto 3 — Replica failover**: el cursor sobrevive automáticamente al cambio de primary. Cero código adicional.
> - **Punto 4 — Monitoreo**: 4 métricas críticas, integración nativa con Prometheus/Grafana/DataDog vía `/api/metrics`.
> - **Punto 5 — Alta concurrencia**: el patrón escala linealmente. Lo único que cambia entre el demo y su prod es el hardware, y ustedes ya lo tienen.
> - **Punto 6 — Antipatrones**: los 5 que más duelen, con ejemplos del mundo real.
> - **Punto 7 — mongoimport**: capturen los 4 tipos de eventos, deduplique downstream. Nunca asuman insert.
>
> **Lo que se llevan hoy:**
> - El repo de GitHub: `https://github.com/LeoLibertine/sunat-changestream-demo`
> - El dashboard live: `http://44.201.147.154:8800/`
> - 5 documentos: arquitectura, sizing, failure patterns, antipatrones, runbook
> - 7 demos ejecutables, todos validados end-to-end
> - Un guión paso a paso para correr cada demo en su ambiente"

> "**Próximos pasos sugeridos**, en orden de prioridad:
>
> 1. **Resolver el 93% de disco** antes de habilitar Change Streams en prod. Es bloqueante.
> 2. Validar el oplog window actual con `db.getReplicationInfo()` y dimensionarlo a ≥ 24h.
> 3. Decidir si despliegan el consumer en un nodo dedicado o reúsan un host existente.
> 4. **Tagear el secondary** del que va a leer el consumer: `rs.add({host: '...', tags: {role: 'changestream'}})`.
> 5. Acordar SLOs operacionales internos para `lag_seconds` y `kafka_success_rate`.
> 6. Hacer un **failover drill** en staging antes del go-live para validar que el patrón se comporta como vimos hoy.
>
> Quedo disponible durante toda la implementación. Cualquier duda, escríbanme directo o via Luis y Juan. Gracias por la atención y mucha suerte con el rollout."

---

## Checklist pre-demo (hacer 30 min antes)

- [ ] Caffeinate prendido en la Mac: `caffeinate -dims &`
- [ ] Dashboard en EC2 corriendo y accesible: `curl http://44.201.147.154:8800/api/health`
- [ ] Hacer un reset de prueba: `curl -X POST http://44.201.147.154:8800/api/metrics/reset`
- [ ] Verificar que `mongoimport` está instalado en el host EC2 del demo
- [ ] Verificar topic `sunat.padron.changes` existe en Confluent
- [ ] Tener abiertos en pestañas: dashboard, repo GitHub, los 5 docs en preview, Atlas UI logueado
- [ ] Terminal con tamaño de fuente grande (16pt+) y dark theme
- [ ] Slack / WhatsApp / Mail en silencio, modo presentación
- [ ] Notificaciones del sistema apagadas (`Do Not Disturb`)
- [ ] Validar la grabación si la sesión se va a grabar
- [ ] Tener este guión en una segunda pantalla o impreso
- [ ] Vasija de agua + café cerca

## Plan B si algo falla en vivo

| Problema | Plan B |
|---|---|
| Atlas no accesible | Pasarse a screenshots de los demos del repo + explicar verbalmente con el código en pantalla |
| EC2 dashboard caído | Correr el dashboard local: `cd ~/sunat_cs && uvicorn server.api:app --port 8000` |
| Confluent SASL falla | Mostrar logs de error como ejemplo de detección, screenshots de corrida exitosa anterior |
| Demo 03 (failover) no se puede triggerar | Explicar verbalmente con el código en pantalla (`change_stream_consumer.py` líneas 28–33) |
| Demo 04 muy lento o se cuelga | Saltarse la fase 3 (burst), seguir con fase 4 |
| Pregunta fuera de alcance | "Excelente pregunta, déjenme investigarlo y se los respondo por correo durante la semana" |
| Se atrasa el tiempo | Saltar bloque 8 (mongoimport) si quedan menos de 30 min — ya está en el repo y se puede explicar offline |

## Tips de presentación

- **Hablen despacio.** El equipo SUNAT está aprendiendo en vivo; si hablan rápido pierden detalles críticos.
- **Pausen después de cada frase clave** (las que están en negrita en este guión) para que el mensaje cale.
- **Usen el dashboard como apoyo visual constante** — apunten con el mouse cuando hablen de una métrica.
- **Si alguien pregunta algo que no saben**: "Excelente pregunta. Déjenme investigarlo y se los respondo por correo." Nunca improvisen un número o un comportamiento.
- **Si una demo se rompe en vivo**: actúen como si fuera intencional. "Acaba de pasar exactamente lo que estábamos hablando — vamos a ver cómo se recupera." En este patrón, la recuperación es el feature.
- **Cuando lleguen al cierre**, pregunten explícitamente: "Antes de cerrar, ¿hay algún punto del correo de [cliente líder] que sienten que no quedó cubierto?". Eso les da una última chance de aclarar antes de irse.
