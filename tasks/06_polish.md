# Task 06: Polish & Demo Script

## Objetivo
Pulir el proyecto para que sea presentable, crear el README cliente-facing, y escribir el guión del demo para la sesión con SUNAT.

## Entregables

### 1. `README.md` — Cliente-facing

**IMPORTANTE:** Este README lo va a leer el equipo de SUNAT. Debe ser profesional, claro, y en español.

```markdown
# 🍃 Reference Implementation: Change Streams → Kafka
## MongoDB + Apache Kafka — Event-Driven Architecture

### Descripción
Reference implementation que demuestra cómo implementar un pipeline
de Change Streams de MongoDB hacia Apache Kafka para integración
con sistemas downstream en tiempo real.

### Arquitectura
[Diagrama ASCII del pipeline completo]

### Escenarios Demostrados
1. ✅ Pipeline completo (insert → change event → Kafka)
2. ✅ Resiliencia ante caída de Kafka
3. ✅ Continuidad en failover del replica set
4. ✅ Comportamiento bajo alta concurrencia (~1M docs/día)
5. ✅ Monitoreo en tiempo real
6. ✅ Auditoría con Pre/Post images (v6.0+)

### Quick Start
[5 pasos máximo para correr el demo]

### Requisitos
- MongoDB 6.0+ (Atlas o Enterprise Advanced)
- Apache Kafka 3.x+ (Confluent Cloud o on-prem)
- Python 3.11+

### Estructura del Proyecto
[Tree con descripciones cortas]

### Configuración
[Referencia a .env.example]

### Ejecución de Demos
[Comando para cada demo con descripción de 1 línea]

### Dashboard
[Screenshot placeholder + instrucciones]

### Documentación
- [Arquitectura de Referencia](docs/architecture.md)
- [Runbook Operativo](docs/runbook.md)
- [Patrones de Falla](docs/failure_patterns.md)
- [Consideraciones de Sizing](docs/sizing_considerations.md)

### Contacto
MongoDB Advisory Solutions Architecture — LATAM
```

### 2. `DEMO_SCRIPT.md` — Guión del Demo (USO INTERNO)

**Audiencia:** Leon (para preparar la sesión)
**Formato:** Guión con tiempos, lo que decir, lo que mostrar

```markdown
# Guión del Demo — SUNAT Change Streams → Kafka
# Duración total: 45-60 minutos
# Fecha: ~17 abril 2026

## Preparación (antes de la sesión)
- [ ] .env configurado con Atlas cluster limpio
- [ ] Kafka topic creado y vacío
- [ ] Verificar conectividad: `python -c "from src.config import config"`
- [ ] Dashboard corriendo: `uvicorn server.api:app`
- [ ] Terminal con fuente grande (16pt+)
- [ ] Dos terminales lado a lado (consumer + generator)

## Apertura (5 min)
"Hoy vamos a ver cómo implementar Change Streams de MongoDB
con Kafka para su caso de uso del Padrón de Contribuyentes..."

[Mostrar slide/diagrama de arquitectura]
[Explicar: esto es un reference implementation, no un POC]

## Demo 1: Happy Path (10 min)
[Comandos exactos a ejecutar]
[Qué señalar en el output]
[Qué decir cuando aparezcan los resultados]
[Abrir dashboard y mostrar flujo en real-time]

## Demo 2: Kafka Failure (10 min)
"Ahora la pregunta que siempre surge: ¿qué pasa si Kafka se cae?"
[Comandos]
[Señalar: el resume token se guardó en MongoDB]
[Señalar: al recuperar Kafka, el consumer retoma sin pérdida]
[Frase clave: "At-least-once delivery garantizado"]

## Demo 3: Failover (5 min)
"En un ambiente on-prem, los failovers pasan..."
[Trigger failover]
[Mostrar reconexión automática en dashboard]
[Frase clave: "El driver de MongoDB maneja esto automáticamente"]

## Demo 4: Alta Concurrencia (10 min)
"Ustedes manejan ~1M documentos por día..."
[Mostrar las 4 fases]
[Señalar el lag en cada fase]
[Frase clave: "Zero pérdida en todos los escenarios de carga"]

## Demo 6: Pre/Post Images (5 min)
"Para auditoría, MongoDB 6.0+ tiene una feature muy poderosa..."
[Mostrar el diff antes/después]
[Frase clave: "Sin tablas de auditoría adicionales"]

## Cierre (10 min)
- Mostrar docs/architecture.md
- Entregar docs/runbook.md como próximo paso
- Sizing discussion (docs/sizing_considerations.md)
- Preguntas

## Preguntas Esperadas y Respuestas
Q: "¿Funciona con sharding?"
A: "Sí. En un cluster sharded, cada shard emite sus propios change events.
   Se puede abrir un change stream a nivel de colección que los unifica,
   o uno por shard para paralelismo."

Q: "¿Qué pasa con el oplog?"
A: [Referir a sizing_considerations.md, dar números]

Q: "¿Podemos usar el MongoDB Kafka Connector en vez de consumer custom?"
A: "Sí, es una alternativa válida. El Kafka Connector de MongoDB usa
   change streams internamente. La ventaja del consumer custom es
   control total sobre error handling y transformaciones. Para su caso,
   recomendaría evaluar ambas opciones."

Q: "¿Qué versión mínima de MongoDB necesitamos?"
A: "Change Streams: 3.6+. Resume tokens mejorados: 4.0+.
   fullDocumentBeforeChange: 6.0+. Recomendamos 6.0+ mínimo,
   idealmente la última 8.x que ya tienen."

Q: "¿Hay impacto en performance del primary?"
A: "Los change streams leen del oplog, que ya se escribe de todas formas.
   El impacto es mínimo. El pipeline de aggregation filtra server-side,
   reduciendo datos transferidos."
```

### 3. Edge Cases a Manejar

Revisar y asegurar que el código maneja:

- [ ] Colección vacía al iniciar change stream
- [ ] Documento muy grande (>1MB) en change event → log warning, truncar si necesario
- [ ] Operaciones `drop` y `dropDatabase` → log y resetear token
- [ ] Rename de colección → log error, detener consumer
- [ ] Kafka topic no existe → error claro, no crash silencioso
- [ ] .env incompleto → error descriptivo listando qué falta
- [ ] MongoDB Atlas cluster paused → error claro
- [ ] Confluent Kafka cluster no accesible → timeout con mensaje claro
- [ ] Multiple consumers con mismo stream_name → warning sobre duplicados
- [ ] Ctrl+C durante bulk insert → graceful cleanup

### 4. Code Quality Pass

- [ ] Eliminar todos los `print()` → usar `logging`
- [ ] Type hints en todas las funciones públicas
- [ ] Docstrings en español en todas las clases y funciones públicas
- [ ] Eliminar código comentado / dead code
- [ ] Verificar que todos los imports son necesarios
- [ ] Verificar que requirements.txt tiene versiones pinneadas
- [ ] .env.example actualizado con todas las variables usadas
- [ ] Verificar que todos los demos corren limpiamente de principio a fin

## Criterios de Aceptación

- [ ] README.md es profesional y comprensible sin contexto previo
- [ ] DEMO_SCRIPT.md tiene tiempos y guión completo
- [ ] Todos los edge cases listados están manejados (o documentados si no aplica)
- [ ] El proyecto completo se puede clonar y configurar en <10 minutos
- [ ] Cada demo corre sin errores desde un estado limpio
- [ ] Dashboard se ve profesional en pantalla de presentación
