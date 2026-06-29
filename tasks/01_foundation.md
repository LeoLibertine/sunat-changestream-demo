# Task 01: Foundation

## Objetivo
Crear la base del proyecto: estructura de archivos, configuración, modelos de datos, y generador de datos simulados.

## Entregables

### 1. Archivos de proyecto base

**`.env.example`**
- Template con todas las variables documentadas
- Comentarios explicando cada variable
- Valores placeholder descriptivos (no vacíos)

**`.gitignore`**
```
.env
__pycache__/
*.pyc
.venv/
*.egg-info/
dist/
build/
.pytest_cache/
```

**`requirements.txt`**
```
pymongo[srv]==4.7+
confluent-kafka==2.4+
python-dotenv==1.0+
pydantic==2.7+
fastapi==0.111+
uvicorn==0.30+
rich==13.7+
httpx==0.27+          # Para health checks
```

### 2. `src/config.py`

Debe:
- Cargar .env con python-dotenv
- Validar que TODAS las variables requeridas existen (fail fast)
- Crear y testear conexión a MongoDB Atlas (ping)
- Crear y testear conexión a Confluent Kafka (list topics)
- Exponer un singleton `Config` con todos los valores tipados
- Imprimir status de conexiones con rich (tabla bonita)
- Logging configurado desde aquí

```python
# Ejemplo de uso esperado:
from src.config import config

client = config.get_mongo_client()
producer = config.get_kafka_producer()
```

### 3. `src/models.py`

Debe:
- Definir `Contribuyente` con Pydantic BaseModel
- Incluir todos los campos del schema SUNAT definido en CLAUDE.md
- Validaciones de RUC (11 dígitos), ubigeo (6 dígitos), etc.
- Método `to_mongo_dict()` que convierta a dict compatible con pymongo
- Método `from_mongo_doc()` (classmethod) para deserializar
- Modelo `ChangeEvent` que represente un change stream event
- Modelo `KafkaMessage` que represente el mensaje a enviar a Kafka

### 4. `src/data_generator.py`

Debe:
- Generar documentos `Contribuyente` realistas pero ficticios
- Pool de razones sociales, direcciones, actividades económicas peruanas
- RUCs generados con checksum válido (opcional, pero nice to have)
- Tres modos de operación:
  1. `seed(n)` — Insertar N documentos iniciales (bulk insert)
  2. `stream_inserts(rate)` — Insertar a una tasa constante (docs/segundo)
  3. `stream_updates(rate)` — Actualizar documentos existentes al azar
- Usar `rich.progress` para mostrar progreso
- Rate limiting preciso con `time.sleep()` ajustado
- Logging de estadísticas cada 1000 documentos

```python
# Uso esperado:
from src.data_generator import DataGenerator

gen = DataGenerator(db)
gen.seed(10000)                    # Carga inicial
gen.stream_inserts(rate=12)        # ~1M/día
gen.stream_updates(rate=5)         # Actualizaciones
gen.mixed_workload(inserts=12, updates=5)  # Mixto
```

### 5. Validación

Al terminar, este comando debe funcionar:
```bash
python -c "from src.config import config; print('✅ Config OK')"
python -c "from src.models import Contribuyente; print('✅ Models OK')"
python -c "from src.data_generator import DataGenerator; print('✅ Generator OK')"
```

## Criterios de Aceptación

- [ ] `python -m src.config` imprime status de conexiones (o error claro si .env falta)
- [ ] Modelos Pydantic validan correctamente
- [ ] DataGenerator puede insertar 1000 docs en <5 segundos (bulk)
- [ ] Todo usa logging, no print
- [ ] Type hints en todas las funciones públicas
- [ ] Docstrings en español
