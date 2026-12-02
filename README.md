# KICK-PERU V2 — Plataforma de Streaming en Vivo con Big Data e IA en AWS EMR

Plataforma de streaming en tiempo real (10 canales en vivo) con estética inspirada en **Kick.com** (paleta Carbón + Cian), desplegada sobre un clúster **Amazon EMR (1 Master + 2 Core nodes)** bajo una **Arquitectura Lambda** (capa *Real-Time* + capa *Batch*):

- **Video de baja latencia:** WebRTC (WHIP/WHEP con códec H.264 Baseline `42e01f`) + RTMP para OBS Studio + RTSP interno con **MediaMTX** y túnel **HTTPS/WSS** vía **Cloudflare Tunnel**.
- **Bus de eventos:** **Apache Kafka 3.8 (KRaft)** con 7 tópicos tipados.
- **Analítica Streaming (Real-Time):** **Apache Flink 1.20 (PyFlink Table API/SQL)** en ventanas deslizantes `HOP` de 1 minuto (emitidas cada 15s) escribiendo en Kafka (`trending-top`) y HDFS.
- **IA de Seguridad y Corte Automático:** **YOLOv8n + OpenAI CLIP ViT-B/32 (CPU)** para detección de objetos peligrosos y escenas violentas (cámara, pantalla compartida u OBS) con corte automático por WebSocket (`force_stop`) y **MediaMTX Control API v3**.
- **Moderación de Chat en Español/Perú:** filtro anti-evasión (*leetspeak*, símbolos intercalados, jergas LATAM/peruanas, phishing, spam y control de *flood*).
- **Analítica Batch Distribuida:** **Apache Spark 3.5 sobre YARN (`--master yarn`)** ejecutándose en los 2 nodos Core con bucle automático (`flock` + `sleep 120`), escritura atómica de `metrics.json` y dashboard visual interactivo con **Chart.js**.

---

## Arquitectura V2

```mermaid
flowchart LR
    U["Navegador (PC / Móvil) / OBS"] -->|"HTTPS / WSS"| CF["Cloudflared Tunnel"]
    CF -->|"HTTP :8000"| APP["FastAPI V2 (app.py)"]
    U -->|"WebRTC UDP/TCP :8889 / RTMP :1935"| MTX["MediaMTX + API v3 :9997"]
    APP <-->|"WHIP/WHEP 127.0.0.1:8891 + Kick :9997"| MTX
    MTX -->|"RTSP :8554 / HLS :8888"| FP["frame_producer.py (Paralelo)"]
    APP -->|"stream-events / viewer-events / chat-raw"| K[("Apache Kafka 3.8 KRaft :9092")]
    FP -->|"video-frames"| K
    K -->|"viewer-events"| FL["Apache Flink 1.20 (flink_trending.py)"]
    FL -->|"trending-top"| K
    K -->|"chat-raw + stream-events"| WC["worker_chat.py"]
    K -->|"video-frames"| WV["worker_video.py (YOLOv8n + CLIP CPU)"]
    WC -->|"chat-clean"| K
    WV -->|"alerts"| K
    K -->|"chat-clean / alerts / trending-top"| APP
    FL & WC & WV -->|"JSON / JSONL"| HDFS[("Hadoop HDFS /kick-peru")]
    HDFS --> BR["Spark Batch YARN (batch_report.py)"]
    BR -->|"Atomic metrics.json + Parquet"| APP
```

---

## Funcionalidades V2 Implementadas

1. **Identidad de usuario obligatoria:** modal inicial para ingresar nickname (con opción *Cambiar*); viaja en todos los eventos (`stream_start`, `stream_end`, `viewer_join`, `viewer_leave`, chat y alertas).
2. **10 canales dinámicos (`canal1`–`canal10`) con Top en vivo:** ordenados en tiempo real por estado `EN VIVO / OFFLINE`, espectadores actuales y tendencia Flink `1m` (`+N/1m`).
3. **Chat y espectadores solo en directos activos:** si un canal está `OFFLINE`, el chat permanece bloqueado y el conteo en `0`; al iniciar transmisión se habilitan automáticamente.
4. **Corte automático por contenido peligroso:** al detectar armas blancas, tijeras, bates, armas de fuego, peleas o fuego/explosiones (en cámara, pantalla compartida u OBS), se dispara `force_stop` por WebSocket, se patea la sesión en MediaMTX API v3, se aplica cooldown temporal y se muestra el banner de seguridad a streamer y espectadores.
5. **Moderación robusta en español y jergas peruanas:** bloquea insultos, amenazas, evasiones (`m1erda`, `p*ta`, `c.t.m`, `h.d.p`, `w3bonazo`, `p u t a`), enlaces maliciosos/phishing, mayúsculas excesivas y *flood*.
6. **Dashboard de Métricas Spark sobre YARN:** gráficos interactivos (**Chart.js**) y tablas con tiempo total por streamer, promedio y pico de espectadores concurrentes, ranking histórico de canales, usuarios más tóxicos y alertas de video, más botón **"Recalcular ahora"** protegido con `flock`.

---

## Estructura del Proyecto

| Archivo | Descripción |
| :--- | :--- |
| `flink_trending.py` | **PyFlink 1.20 Table API/SQL:** consume `viewer-events`, calcula ventanas deslizantes `HOP` de 1 minuto (cada 15s) y escribe en `trending-top` (Kafka) + `/kick-peru/raw/viewer_events` y `/kick-peru/curated/trending_1m` (HDFS). |
| `app.py` | **FastAPI + Uvicorn (`:8000`):** gestión de 10 canales, sesiones (`session_id`), WebSockets `wss://`, proxy WebRTC (`127.0.0.1:8891`), corte en MediaMTX API v3 (`127.0.0.1:9997`), `/api/streams`, `/api/metrics` (`no-store`) y `/api/metrics/recalculate` (`flock`). |
| `index.html` | **Frontend Kick-Cyan responsive:** barra superior, sidebar de Top 10 canales, escenario 16:9 con barra de streamer, chat en vivo con colores por usuario, modal de nickname y dashboard de métricas. |
| `frame_producer.py` | Captura paralela cada 3s solo de canales `EN VIVO` vía **RTSP (`:8554`)** con fallback HLS (`:8888`) y timeout duro por subproceso (`4.5s`). |
| `worker_video.py` | **YOLOv8n + CLIP ViT-B/32 (CPU):** detección de objetos peligrosos y escenas violentas (con confirmación temporal, filtro de frescura `12s` y parche AL2023 `/cpu.max`), emisión a `alerts` y guardado en HDFS. |
| `worker_chat.py` | Moderador NLP/regex anti-evasión (`chat-raw` → `chat-clean`) + persistidor cada 10s hacia HDFS (`chat_clean`, `chat_malicioso`, `stream_sessions`). |
| `batch_report.py` | **Apache Spark 3.5 sobre YARN (`--master yarn`):** calcula métricas históricas avanzadas desde HDFS, guarda Parquet en `/kick-peru/reports/batch_metrics/` y escribe `metrics.json` atómicamente. |
| `batch_loop.sh` | Bucle seguro sin `cron` (`flock` + `spark-submit --master yarn` + `sleep 120`) para evitar solapamiento de jobs en YARN. |
| `start_kick.sh` | Aprovisionamiento y arranque completo de Kick-Peru V2 en Amazon EMR (`--no-cache-dir`, conector Kafka Flink 1.20, MediaMTX API v3, 7 tópicos Kafka y `cloudflared` con reintentos). |
| `ver_evidencia.sh` | Script de auditoría técnica para evidenciar nodos YARN/HDFS, jobs Spark, PyFlink, Kafka, workers IA, datos en HDFS y `metrics.json`. |
| `evidencia_reporte.txt` | Reporte real capturado desde el clúster AWS EMR demostrando el funcionamiento completo de V2. |
| `spark_trending.py` | *(Legacy V1)* Referencia anterior reemplazada por `flink_trending.py`. |

---

## Tópicos de Apache Kafka (`localhost:9092`)

| Tópico | Productor | Consumidor(es) | Contenido |
| :--- | :--- | :--- | :--- |
| `stream-events` | `app.py` | `worker_chat.py` → HDFS | `stream_start`, `stream_end`, `stream_forced_stop` con `session_id` y duración. |
| `viewer-events` | `app.py` | `flink_trending.py` | `viewer_join`, `viewer_leave` por `session_id` y usuario real. |
| `trending-top` | `flink_trending.py` | `app.py` → WebSocket | Ventanas deslizantes 1m (`joins_1m`, `unique_viewers_1m`) cada 15s. |
| `chat-raw` | `app.py` | `worker_chat.py` | Mensajes crudos de canales `EN VIVO`. |
| `chat-clean` | `worker_chat.py` | `app.py` → WebSocket | Mensajes aprobados y avisos `[Moderador IA]`. |
| `video-frames` | `frame_producer.py` | `worker_video.py` | Frames JPEG Base64 (640×360) con `streamer` y `session_id`. |
| `alerts` | `worker_video.py` | `app.py` → `force_stop` | Alertas de objetos/escenas peligrosas con categoría y confianza. |

---

## Esquema de Almacenamiento en HDFS (`/kick-peru/`)

```text
/kick-peru/
├── raw/
│   ├── stream_sessions/   # JSONL: sesiones de transmisión (inicio, fin, duración, cortes)
│   ├── viewer_events/     # JSON (PyFlink): viewer_join y viewer_leave
│   ├── chat_clean/        # JSONL: mensajes aprobados
│   ├── chat_malicioso/    # JSONL: mensajes bloqueados con severidad y regla
│   └── video_alerts/      # JSONL: alertas de violencia/peligro con detector y confianza
├── curated/
│   └── trending_1m/       # JSON (PyFlink): ventanas 1m de canales en tendencia
└── reports/
    └── batch_metrics/     # Parquet (Spark YARN): tablas curadas de streamers y canales
```

---

## Despliegue en AWS EMR

### 1. Security Group del nodo Primary (`ElasticMapReduce-master`)
> **Nota (EMR Block Public Access):** crea/clona el clúster solo con el puerto `22` abierto y, una vez en estado **Waiting**, habilita las reglas públicas siguientes:

| Puerto | Protocolo | Origen | Propósito |
| :--- | :--- | :--- | :--- |
| `22` | TCP | Tu IP (`/32`) | Administración SSH |
| `8889` | TCP y UDP | `0.0.0.0/0` | WebRTC multimedia (ICE/UDP + fallback ICE/TCP) |
| `1935` | TCP | `0.0.0.0/0` | Ingesta RTMP (OBS Studio, opcional) |
| `9092` | TCP | Security Group EMR | Kafka interno (nunca público) |

### 2. Arranque completo en EMR
```bash
git clone <URL_DE_TU_REPOSITORIO> ~/kick-peru
cd ~/kick-peru
chmod +x start_kick.sh batch_loop.sh ver_evidencia.sh
SKIP_S3_SYNC=1 bash ~/kick-peru/start_kick.sh
```

### 3. Captura de evidencias técnicas
```bash
~/kick-peru/ver_evidencia.sh | tee ~/kick-peru/evidencia_reporte.txt
```
