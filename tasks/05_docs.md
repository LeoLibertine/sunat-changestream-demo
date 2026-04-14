# Task 05: Documentation

## Objetivo
Crear documentación técnica que SUNAT pueda usar como referencia para implementar en su ambiente Enterprise Advanced on-prem. Esta documentación es tan importante como el código — es lo que queda después del demo.

## Entregables

### 1. `docs/architecture.md` — Documento de Arquitectura de Referencia

**Audiencia:** Equipo técnico SUNAT + Diego (RSC) + alta dirección (overview sections)
**Idioma:** Español técnico
**Longitud:** 15-20 páginas equivalentes

**Estructura:**

```markdown
# Arquitectura de Referencia: Change Streams → Kafka
## MongoDB Enterprise Advanced + Apache Kafka

### 1. Resumen Ejecutivo (1 página)
- Qué resuelve esta arquitectura
- Beneficios clave (3-4 bullets)
- Volumen soportado: 1M+ docs/día
- Garantías: at-least-once delivery, zero event loss en failover

### 2. Diagrama de Arquitectura
- ASCII art detallado del flujo completo
- Componentes: MongoDB RS → Change Stream → Consumer App → Kafka → Downstream
- Incluir: oplog, resume tokens, Kafka topics, consumer groups
- Dos versiones: Atlas (demo) y EA On-Prem (producción SUNAT)

### 3. Componentes del Pipeline

#### 3.1 MongoDB Change Streams
- Qué son y cómo funcionan (nivel oplog)
- Pipeline de aggregation para filtrado server-side
- fullDocument options: "updateLookup" vs "whenAvailable"
- fullDocumentBeforeChange para auditoría (v6.0+)
- Limitaciones: no captura operaciones de DDL, no funciona con capped collections

#### 3.2 Resume Token
- Qué es y cómo funciona
- Estrategia de persistencia (MongoDB con w=majority)
- Relación con el oplog window
- Qué pasa cuando el token expira (oplog rollover)

#### 3.3 Consumer Application
- Patrón de diseño: loop con error handling de 3 niveles
- Threading model
- Graceful shutdown
- Health check pattern

#### 3.4 Kafka Integration
- Producer configuration para Confluent/on-prem
- Topic design: naming, partitions, replication factor
- Key strategy: document _id para partition affinity
- Serialización: JSON vs Avro (trade-offs)

### 4. Patrones de Resiliencia

#### 4.1 Caída de Kafka
- Diagrama de secuencia
- Resume token como safety net
- Retry con backoff
- Buffer strategy (opcional: queue local)

#### 4.2 Failover del Replica Set
- Diagrama de secuencia
- Comportamiento automático del driver
- Tiempo de reconexión esperado
- Zero event loss garantizado

#### 4.3 Caída del Consumer
- Resume token recovery
- Manejo de duplicados downstream (idempotencia)
- Multi-instance consumers (consideraciones)

#### 4.4 Oplog Rollover
- Qué es y cuándo pasa
- Cómo calcular el oplog window
- Alerta recomendada: cuando el lag > 50% del oplog window
- Recovery procedure: restart from checkpoint o full resync

### 5. Configuración para Producción

#### 5.1 MongoDB Enterprise Advanced
- Replica set configuration mínima
- Oplog sizing para 1M docs/día (SUNAT-specific)
- Authentication: SCRAM / x.509 / LDAP
- Auditing configuration
- changeStreamPreAndPostImages habilitación

#### 5.2 Consumer Application
- Connection string para EA on-prem
- Connection pool sizing
- Server selection timeout
- Heartbeat frequency

#### 5.3 Kafka
- Topic creation y configuración
- Producer tuning para throughput vs latency
- Consumer group configuration (downstream)
- Monitoring con Kafka metrics

### 6. Monitoreo y Alertas

#### 6.1 Métricas Clave
| Métrica | Threshold Warning | Threshold Critical | Acción |
|---------|------------------|--------------------|--------|
| Consumer lag | >5s | >30s | Scale consumer |
| Kafka delivery errors | >1% | >5% | Check Kafka health |
| Resume token age | >60s | >300s | Check consumer |
| Events/second | <80% expected | <50% expected | Investigate |
| Oplog window remaining | <6h | <2h | Increase oplog |

#### 6.2 Herramientas Recomendadas
- MongoDB: Atlas monitoring / ops manager + mongostat/mongotop
- Kafka: Confluent Control Center / Kafdrop / Burrow
- Consumer: Prometheus + Grafana (métricas custom)
- Alertas: PagerDuty / OpsGenie integration

### 7. Sizing para 1M docs/día
- Cálculo de oplog: tamaño promedio del evento × volumen × retention window
- Kafka topic sizing: partitions, replication, retention
- Consumer resources: CPU, RAM, network
- Fórmulas específicas para el volumen SUNAT

### 8. Diferencias Atlas vs Enterprise Advanced
- Tabla comparativa completa
- Mapping de features usadas en el demo → equivalente EA
- Connection string differences
- Monitoring differences
```

### 2. `docs/runbook.md` — Guía Operativa

**Audiencia:** Diego (RSC) y equipo de operaciones SUNAT
**Tono:** Paso a paso, sin ambigüedades

```markdown
# Runbook: Change Streams → Kafka — SUNAT

## Pre-requisitos
- MongoDB EA v6.0+ (idealmente v8.x)
- Replica set de 3+ nodos
- Apache Kafka 3.x+
- Python 3.11+
- Network: Consumer debe tener acceso a MongoDB y Kafka

## Procedimiento de Instalación
1. Clonar repositorio
2. Configurar .env
3. Instalar dependencias
4. Validar conexiones
5. Habilitar changeStreamPreAndPostImages
6. Crear Kafka topic
7. Arrancar consumer

## Procedimientos Operativos

### Arranque del Consumer
[paso a paso exacto]

### Parada Graceful
[paso a paso exacto]

### Verificación de Salud
[checklist con comandos]

### Recuperación ante Fallas
- Escenario 1: Consumer crasheó → [pasos]
- Escenario 2: Kafka no responde → [pasos]
- Escenario 3: MongoDB failover → [pasos, usualmente automático]
- Escenario 4: Resume token expirado → [pasos]
- Escenario 5: Oplog rolló → [pasos, más severo]

### Escalamiento
- Cuándo agregar más consumers
- Cómo particionar change streams por shard
- Vertical vs horizontal scaling

## Troubleshooting
| Síntoma | Causa probable | Solución |
|---------|---------------|----------|
| Consumer no arranca | .env mal configurado | Verificar con script de validación |
| Lag creciente | Kafka lento o consumer overloaded | Revisar métricas Kafka, escalar |
| Resume token inválido | Oplog rolló | Restart from scratch, alerta |
| Duplicados en Kafka | Consumer restart | Normal (at-least-once), manejar downstream |
```

### 3. `docs/failure_patterns.md` — Análisis de Escenarios de Falla

**Audiencia:** Arquitectos SUNAT
**Formato:** Un escenario por sección con diagrama de secuencia ASCII

Para cada escenario:
- Descripción del fallo
- Diagrama de secuencia (ASCII)
- Comportamiento del sistema
- Impacto en datos
- Tiempo de recuperación
- Acciones requeridas (automáticas vs manuales)
- Qué demo lo demuestra

### 4. `docs/sizing_considerations.md` — Sizing Específico

**Audiencia:** Equipo de infraestructura SUNAT

Debe cubrir con datos reales (medidos [fecha de medición], delta ~2h16min en <customer-rs>):
- **Carga medida:** ~~12K write ops/s (~11K inserts/s + ~1.2K updates/s), queries ~<1/s, getmore ~~2.5K/s
- **Infra actual:** 3 nodos × 16 vCPU, 128GB RAM, 6TB disco (~5.5T <mongo-data-path>, ~30G logs)
- Oplog sizing: cálculo para ~12K ops/s × avg_oplog_entry_size × desired_window_hours
- Fórmula: oplog mínimo = (avg_entry_bytes × ops_per_second × window_seconds)
- Para 24h window a 12K ops/s con ~500 bytes/entry = ~500GB de oplog — VALIDAR contra el tamaño actual
- Kafka topic sizing: partitions (recomendación: ≥12 para paralelismo a 12K/s), replication factor 3, retention
- Consumer app specs: a 12K events/s, un solo consumer Python probablemente NO alcance → recomendar múltiples consumers o evaluar MongoDB Kafka Connector
- Network bandwidth: ~12K events/s × ~2KB/event ≈ ~24 MB/s sustained entre MongoDB y consumer
- Cálculos específicos para el volumen real de SUNAT

## Criterios de Aceptación

- [ ] architecture.md cubre todos los temas que SUNAT preguntó
- [ ] Incluye diferencias Atlas vs EA en cada sección relevante
- [ ] runbook.md tiene procedimientos paso a paso sin ambigüedades
- [ ] failure_patterns.md tiene diagrama ASCII para cada escenario
- [ ] sizing_considerations.md tiene fórmulas con números reales para 1M docs/día
- [ ] Documentación es self-contained (no requiere contexto adicional)
- [ ] Español técnico profesional
- [ ] Cada doc tiene tabla de contenido al inicio
