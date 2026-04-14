# Runbook — Setup y operación del demo

**Audiencia:** Equipo técnico SUNAT (instalación + operación day-2)

## 1. Pre-requisitos

| Requerimiento | Versión | Para qué |
|---|---|---|
| Python | 3.11+ | Consumer y demos |
| MongoDB | 6.0+ (8.x ideal) | Source de change streams. Atlas o on-prem |
| Kafka | 2.8+ (Confluent Cloud o Apache) | Sink |
| `mongoimport` | mongodb-database-tools | Solo para demo 07 |
| Red | Outbound a Mongo y Kafka | — |

## 2. Setup local (5 minutos)

```bash
# 1. Clonar
git clone https://github.com/LeoLibertine/sunat-changestream-demo.git
cd sunat-changestream-demo

# 2. Virtualenv
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 3. Configurar credenciales
cp env.example .env
# Editar .env con MONGODB_URI, KAFKA_BOOTSTRAP_SERVERS, KAFKA_SASL_*

# 4. Validar conectividad
python -m src.config
# Debería imprimir tabla con MongoDB ✓ y Kafka ✓
```

## 3. Correr demos (independientes)

```bash
python -m demos.01_happy_path           # Pipeline end-to-end
python -m demos.02_kafka_failure        # Resume token al rescate
python -m demos.03_replica_failover     # Failover del primary
python -m demos.04_high_concurrency     # 4 fases de carga
python -m demos.05_monitoring           # Dashboard en terminal
python -m demos.06_full_document_prepost # Pre/post images
python -m demos.07_mongoimport_patterns # mongoimport insert vs upsert
```

Cada demo limpia su estado (drop colección + reset token), arranca el consumer, ejecuta su escenario, e imprime un resumen.

## 4. Dashboard web

```bash
uvicorn server.api:app --host 0.0.0.0 --port 8800
```

Abrir `http://localhost:8800/`. Muestra:
- KPIs en tiempo real (events/s, lag, kafka success rate)
- Diagrama de arquitectura con estado por nodo
- Event log live (SSE)
- Resume token age
- Throughput sparkline 60s

## 5. Despliegue en EC2 (caso de SUNAT lab)

```bash
# En la EC2 (Amazon Linux 2023):
sudo dnf install -y python3.11 python3.11-pip python3.11-devel git gcc
sudo mkdir -p /opt/sunat-demo && sudo chown ec2-user:ec2-user /opt/sunat-demo
git clone https://github.com/LeoLibertine/sunat-changestream-demo.git /opt/sunat-demo
cd /opt/sunat-demo
python3.11 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp env.example .env  # editar

# Systemd unit (incluida en deploy/)
sudo cp deploy/sunat-dashboard.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now sunat-dashboard
sudo systemctl status sunat-dashboard
```

Abrir el puerto del dashboard en el Security Group inbound TCP.

## 6. Operación day-2 (lo que SUNAT debe vigilar)

### Métricas a monitorear

| Métrica | Endpoint | Threshold warn | Threshold critical |
|---|---|---|---|
| `events_per_second` | `/api/metrics` | < 50% del baseline esperado por 5min | 0 por 1min |
| `lag_seconds` | `/api/metrics` | > 1 800 (30min) | > 7 200 (2h) |
| `kafka_success_rate` | `/api/metrics` | < 99% por 1min | < 95% por 5min |
| `resume_token_age_seconds` | `/api/metrics` | > 600 (10min) | > 1 800 (30min) |
| `retry_count` | `/api/metrics` | > 5 | > 10 |
| `status` | `/api/metrics` | `retrying` | `error` o `stopped` |
| Oplog window | `db.getReplicationInfo()` | < 24h | < 12h |

### Alertas operacionales recomendadas

- **PagerDuty / OpsGenie** integrado con `/api/metrics` (scrape cada 30s).
- Alerta de "consumer process alive" **NO es suficiente** (ver antipattern #11).

### Tareas day-2

| Tarea | Frecuencia | Quién |
|---|---|---|
| Verificar status del dashboard | Diaria | NOC |
| Revisar `recent_errors` | Diaria | Ops |
| Validar oplog window | Semanal | DBA |
| Rotar credenciales Kafka | Trimestral | Sec |
| Test failover en ambiente staging | Trimestral | DBA + Ops |
| Reiniciar consumer planificado | Mensual (durante ventana baja) | Ops |

## 7. Reset / reinicio limpio

```bash
# 1. Detener consumer
sudo systemctl stop sunat-dashboard

# 2. Borrar resume token (en MongoDB)
mongosh "$MONGODB_URI/sunat_demo" --eval 'db._change_stream_tokens.deleteOne({_id:"sunat_demo.padron_contribuyentes"})'

# 3. Reiniciar
sudo systemctl start sunat-dashboard
```

El consumer arranca desde "ahora" (no procesa eventos históricos).

## 8. Logs

```bash
# Live
sudo journalctl -u sunat-dashboard -f

# Últimas 200 líneas
sudo journalctl -u sunat-dashboard -n 200

# Errores
sudo journalctl -u sunat-dashboard | grep ERROR
```

## 9. Troubleshooting rápido

| Síntoma | Causa probable | Acción |
|---|---|---|
| Dashboard no carga | Service caído o puerto bloqueado | `systemctl status`, verificar SG |
| Status = `error` | Auth Mongo o Kafka | Revisar `recent_errors` y `.env` |
| Status = `retrying` permanente | Network entre consumer y Mongo/Kafka | Probar conectividad manual con `mongosh` y `kafkacat` |
| `lag_seconds` crece sin parar | Consumer no procesa lo suficientemente rápido o downstream Kafka congestionado | Revisar `kafka_avg_latency_ms`, considerar más particiones |
| `kafka_success_rate < 100` | Broker rechaza mensajes (auth, topic no existe, message size) | Logs del producer en journalctl |
| Stream invalidated | Oplog rolled o colección dropped | Borrar token y reiniciar (consumer ya lo hace solo) |
