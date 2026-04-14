# Task 04: Dashboard

## Objetivo
Crear un dashboard web real-time que visualice el pipeline Change Streams → Kafka durante las demos. Dos componentes: FastAPI backend (SSE) y single-file HTML frontend.

## Entregables

### 1. `server/api.py` — FastAPI Backend

**Endpoints:**

```
GET  /                          → Sirve dashboard/index.html
GET  /api/health                → Health check (MongoDB + Kafka status)
GET  /api/metrics               → Snapshot actual de métricas
GET  /api/metrics/stream        → SSE stream de métricas (cada 1s)
GET  /api/events/stream         → SSE stream de change events (últimos N)
POST /api/demo/{demo_id}/start  → Arranca un demo (1-6)
POST /api/demo/stop             → Detiene demo activo
GET  /api/resume-token          → Muestra el resume token actual
GET  /api/kafka/lag             → Consumer group lag en Kafka
```

**SSE Format:**
```
event: metrics
data: {"events_per_second": 12.3, "lag_ms": 45, "status": "running", ...}

event: change_event  
data: {"operation": "insert", "collection": "padron_contribuyentes", "doc_id": "...", "timestamp": "..."}

event: error
data: {"type": "kafka_delivery", "message": "...", "timestamp": "..."}
```

**Implementación:**
- FastAPI con `sse-starlette` o implementación manual de SSE con `StreamingResponse`
- CORS habilitado (para desarrollo local)
- Static file serving para `dashboard/index.html`
- El consumer corre en un thread separado, métricas expuestas via shared state thread-safe
- Graceful shutdown cuando se detiene el server

### 2. `dashboard/index.html` — Frontend Real-time

**Single HTML file. Zero dependencies externas. ~500-800 líneas.**

**Layout (grid de 12 columnas):**

```
┌──────────────────────────────────────────────────────────────┐
│  🍃 MongoDB Change Streams → Kafka    [Status: 🟢 Running]   │
│      Reference Implementation — SUNAT                        │
├──────────────┬──────────────┬──────────────┬────────────────┤
│  Events/sec  │  Total       │  Lag         │  Kafka OK      │
│  ██ 12.3     │  📊 4,521    │  ⏱️ 45ms     │  ✅ 100%       │
├──────────────┴──────────────┴──────────────┴────────────────┤
│                                                              │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌──────────┐ │
│  │MongoDB  │───▶│Consumer │───▶│ Kafka   │───▶│Downstream│ │
│  │ Atlas   │    │  Python │    │Confluent│    │ Systems  │ │
│  │  🟢     │    │   🟢    │    │   🟢    │    │   🟢     │ │
│  └─────────┘    └─────────┘    └─────────┘    └──────────┘ │
│                                                              │
├──────────────────────────────────────────────────────────────┤
│  Event Log (últimos 20 eventos)                              │
│  ┌────────────┬───────┬────────────────┬──────────────────┐ │
│  │ Timestamp  │ Op    │ Collection     │ Doc ID           │ │
│  ├────────────┼───────┼────────────────┼──────────────────┤ │
│  │ 14:23:01   │ INS   │ padron_contrib │ 661a2f3b...      │ │
│  │ 14:23:01   │ INS   │ padron_contrib │ 661a2f3c...      │ │
│  │ 14:23:02   │ UPD   │ padron_contrib │ 661a2f10...      │ │
│  └────────────┴───────┴────────────────┴──────────────────┘ │
├──────────────────────────────────────────────────────────────┤
│  Throughput (últimos 60s)                    Resume Token   │
│  ████████████████░░░░░░░░░░░░  12.3/s        Age: 2.1s     │
│                                              Token: a3f2... │
├──────────────────────────────────────────────────────────────┤
│  Demo Controls                                               │
│  [▶ Happy Path] [▶ Kafka Fail] [▶ Failover] [▶ Concurrency]│
└──────────────────────────────────────────────────────────────┘
```

**Componentes del Dashboard:**

1. **Header Bar**
   - Logo MongoDB leaf (SVG inline, verde #00ED64)
   - Título del proyecto
   - Status badge (Running/Stopped/Error) con animación de pulso
   - Uptime counter

2. **KPI Cards (4 columnas)**
   - Events/second: número grande con sparkline mini
   - Total events: counter con animación de incremento
   - Lag: con color coding (verde <1s, amarillo <5s, rojo >5s)
   - Kafka success rate: porcentaje con barra de progreso

3. **Architecture Diagram (SVG inline)**
   - 4 nodos: MongoDB → Consumer → Kafka → Downstream
   - Líneas animadas (CSS animation) mostrando flujo de datos
   - Cada nodo cambia color según status (verde/amarillo/rojo)
   - Partículas moviéndose por las líneas (dots animation)
   - Durante falla, la línea afectada se pone roja y parpadea

4. **Event Log (tabla scrollable)**
   - Últimos 20 eventos
   - Auto-scroll al más reciente
   - Color por tipo: INSERT (verde), UPDATE (azul), DELETE (rojo)
   - Clickeable para expandir y ver fullDocument

5. **Throughput Chart (canvas o SVG)**
   - Gráfica de línea de los últimos 60 segundos
   - Eje Y: events/second
   - Grid lines sutiles
   - Área bajo la curva con gradient verde
   - NO usar Chart.js ni D3 — implementar con SVG o Canvas vanilla

6. **Resume Token Panel**
   - Muestra el token actual (truncado, con tooltip del completo)
   - Age del token con color coding
   - Botón "Reset Token" (con confirmación)

7. **Demo Controls**
   - Botones para arrancar cada demo
   - Solo uno activo a la vez
   - Progress indicator del demo activo
   - Log output del demo debajo

**Estilos (CSS variables LeafyGreen):**
```css
:root {
    --mdb-black: #001E2B;
    --mdb-dark: #112733;
    --mdb-dark-2: #1C3240;
    --mdb-green: #00ED64;
    --mdb-green-dark: #00684A;
    --mdb-blue: #0498EC;
    --mdb-yellow: #FFB000;
    --mdb-red: #E84949;
    --mdb-text-primary: #E8EDEB;
    --mdb-text-secondary: #889397;
    --mdb-border: #3D4F58;
    --mdb-card-bg: #112733;
    --mdb-font: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --mdb-mono: 'Source Code Pro', 'Fira Code', 'Consolas', monospace;
    --mdb-radius: 8px;
    --mdb-shadow: 0 4px 8px rgba(0, 30, 43, 0.3);
}
```

**Animaciones:**
- Pipeline dots: CSS `@keyframes` moviendo círculos por el path
- KPI numbers: `requestAnimationFrame` para smooth counter animation
- Status pulse: `@keyframes` con opacity
- Event log entries: slide-in animation
- Throughput chart: smooth SVG path transitions

**JavaScript Architecture:**
```javascript
class Dashboard {
    constructor() {
        this.metricsSource = null;   // SSE connection for metrics
        this.eventsSource = null;    // SSE connection for events
        this.chart = new ThroughputChart('chart-canvas');
        this.eventLog = new EventLog('event-log', 20);
        this.pipeline = new PipelineViz('pipeline-svg');
    }
    
    connect() {
        this.metricsSource = new EventSource('/api/metrics/stream');
        this.metricsSource.addEventListener('metrics', (e) => {
            const data = JSON.parse(e.data);
            this.updateKPIs(data);
            this.chart.addPoint(data.events_per_second);
            this.pipeline.updateStatus(data);
        });
        
        this.eventsSource = new EventSource('/api/events/stream');
        this.eventsSource.addEventListener('change_event', (e) => {
            const event = JSON.parse(e.data);
            this.eventLog.addEvent(event);
        });
    }
}
```

### 3. Consideraciones Técnicas

**SSE Reconnection:**
- EventSource reconecta automáticamente
- Mostrar "Reconnecting..." en el header durante desconexión
- Limpiar métricas viejas después de 10s sin datos

**Performance:**
- El event log debe limitar a 20 entradas (FIFO)
- El chart debe limitar a 60 data points
- Usar `requestAnimationFrame` para updates visuales, no `setInterval`
- No hacer DOM manipulation innecesaria (batch updates)

**Responsive:**
- Optimizado para 1920x1080 (pantalla de presentación)
- Funcional en laptop (1366x768)
- Grid se colapsa a single column en mobile (por si alguien abre en el teléfono)

## Criterios de Aceptación

- [ ] `uvicorn server.api:app` levanta sin errores
- [ ] Dashboard se carga en `http://localhost:8000`
- [ ] KPIs se actualizan cada 1 segundo via SSE
- [ ] Event log muestra eventos en real-time
- [ ] Architecture diagram anima las conexiones
- [ ] Chart de throughput funciona sin librerías externas
- [ ] Cuando consumer está detenido, dashboard muestra status rojo
- [ ] Los botones de demo funcionan (start/stop)
- [ ] Se ve profesional (presentable a gerencia SUNAT)
- [ ] Zero CDN dependencies — funciona offline (excepto SSE al backend local)
