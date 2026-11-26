# KICK-PERU — Plataforma de Streaming en Vivo con Big Data e IA en AWS

Plataforma de streaming en tiempo real inspirada en Kick/Twitch, desplegada sobre **Amazon EMR** con una **Arquitectura Lambda** (capa *Real-Time* + capa *Batch*): video de baja latencia vía **WebRTC / RTMP**, bus de eventos con **Apache Kafka (KRaft)**, moderación de chat en vivo, detección de violencia/objetos peligrosos con **YOLOv8**, analítica en streaming con **Spark Structured Streaming** y almacenamiento distribuido en **Hadoop HDFS**.

> Documentación técnica completa en PDF: [`Arquitectura_Kick_Peru_AWS.pdf`](./Arquitectura_Kick_Peru_AWS.pdf)

---

## Arquitectura

```mermaid
flowchart LR
    U["Navegador / OBS"] -->|"HTTPS / WSS"| CF["Cloudflared Tunnel"]
    CF -->|"HTTP :8000"| APP["FastAPI (app.py)"]
    U -->|"WebRTC UDP/TCP :8889 / RTMP :1935"| MTX["MediaMTX"]
    APP <-->|"WHIP/WHEP 127.0.0.1:8891"| MTX
    MTX -->|"HLS :8888"| FP["frame_producer.py"]
    APP -->|"chat-raw / viewer-events"| K[("Apache Kafka :9092")]
    FP -->|"video-frames"| K
    K -->|"chat-raw"| WC["worker_chat.py"]
    K -->|"video-frames"| WV["worker_video.py (YOLOv8)"]
    K -->|"viewer-events"| SP["spark_trending.py"]
    WC -->|"chat-clean"| K
    WV -->|"alerts"| K
    K -->|"chat-clean / alerts"| APP
    WC & WV & SP -->|"JSON / JSONL"| HDFS[("Hadoop HDFS /kick-peru")]
    HDFS --> BR["batch_report.py (Spark SQL)"]
```

### Características principales
- **Video en vivo de baja latencia:** transmisión directa desde navegador (cámara o pantalla vía WebRTC WHIP/WHEP con códec H.264 Baseline `42e01f`) o desde OBS Studio vía RTMP, compatible con PC y celulares.
- **Chat en tiempo real con moderación automática:** filtrado instantáneo de insultos, amenazas, enlaces phishing y spam en mayúsculas antes de mostrar el mensaje a los espectadores.
- **Contador de espectadores en vivo:** actualización inmediata por WebSocket en el encabezado del stream y por cada canal (`Canal 1`, `Canal 2`, `Canal 3`).
- **Detección de violencia en video con IA:** muestreo de frames cada 3 segundos procesados con **YOLOv8n** (`knife`, `scissors`, `baseball bat`), disparando alertas visuales en el canal en tiempo real.
- **Analítica Real-Time y Batch:** Spark Structured Streaming calcula *Top Canales* en ventanas de 1 minuto y persiste eventos en **HDFS** para reportes históricos con Spark SQL.

---

## Estructura del Proyecto

| Archivo | Rol en la Arquitectura |
| :--- | :--- |
| `app.py` | Backend **FastAPI + Uvicorn** (`:8000`): sirve la web, gestiona WebSockets (`/ws/{canal}/{usuario}`), contador de espectadores (`/api/viewers`), proxy inverso WebRTC (`/webrtc/...`) y bridge con Kafka. |
| `index.html` | Interfaz web responsive (PC y móvil) con reproductor WebRTC, transmisión de cámara/pantalla, chat moderado y alertas en vivo. |
| `worker_chat.py` | Consumidor de `chat-raw`: filtra chat malicioso, publica en `chat-clean` y guarda lotes JSONL en HDFS cada 10s. |
| `frame_producer.py` | Captura frames cada 3s desde el HLS local de MediaMTX (`:8888`), los comprime en JPEG Base64 (640×360) y los envía a `video-frames`. |
| `worker_video.py` | Consumidor de `video-frames` con **PyTorch CPU + YOLOv8n**: emite alertas a `alerts` y guarda registros en HDFS. |
| `spark_trending.py` | **Spark Structured Streaming**: consume `viewer-events`, guarda históricos en HDFS (con checkpoints) y calcula *Top Canales* en ventanas de 1 minuto. |
| `batch_report.py` | **Spark SQL Batch**: genera reportes consolidados desde `/kick-peru/*` en HDFS (chat aprobado, bloqueados, alertas de video y top visitas). |
| `start_kick.sh` | Script de aprovisionamiento y arranque automático de todos los servicios en segundo plano sobre Amazon EMR. |
| `Arquitectura_Kick_Peru_AWS.pdf` | Documento técnico detallado de la arquitectura, protocolos, puertos y guía de operación. |

---

## Tópicos de Apache Kafka (`localhost:9092`)

| Tópico | Productor | Consumidor | Descripción |
| :--- | :--- | :--- | :--- |
| `chat-raw` | `app.py` | `worker_chat.py` | Mensajes crudos enviados desde el chat web. |
| `chat-clean` | `worker_chat.py` | `app.py` | Mensajes aprobados y avisos de `[Moderador IA]`. |
| `video-frames` | `frame_producer.py` | `worker_video.py` | Frames JPEG codificados en Base64. |
| `viewer-events` | `app.py` | `spark_trending.py` | Eventos `join` / `leave` de espectadores. |
| `alerts` | `worker_video.py` | `app.py` | Alertas de violencia detectadas por YOLOv8. |

---

## Despliegue en AWS (Amazon EMR)

### 1. Requisitos del Clúster
- **Amazon EMR 7.14+** con `Hadoop`, `Spark`, `Hive` y `Flink`.
- **Instancias recomendadas:** 1 Primary (`m5.xlarge` o superior) + 1–2 Core nodes para HDFS distribuido.

### 2. Reglas de Seguridad (Security Group del nodo Primary)
> **Nota sobre EMR Block Public Access:** crea o clona el clúster EMR primero solo con el puerto `22` abierto y, una vez en estado **Waiting**, agrega las reglas públicas siguientes (o configura excepciones en *EMR → Block public access*).

| Puerto | Protocolo | Origen | Propósito |
| :--- | :--- | :--- | :--- |
| `22` | TCP | Tu IP (`/32`) | Acceso SSH |
| `8889` | TCP y UDP | `0.0.0.0/0` | Video/audio WebRTC (ICE/UDP + fallback ICE/TCP) |
| `1935` | TCP | `0.0.0.0/0` | Ingesta RTMP (opcional, para OBS Studio) |
| `9092` | TCP | Security Group EMR | Kafka interno (nunca público) |

### 3. Ejecución en el servidor EMR
Sube los archivos al nodo Master (`~/kick-peru/`) y ejecuta:

```bash
chmod +x ~/kick-peru/start_kick.sh
SKIP_S3_SYNC=1 bash ~/kick-peru/start_kick.sh
```

Al finalizar, el script imprimirá la URL pública **HTTPS** de Cloudflare Tunnel (`https://*.trycloudflare.com`) para acceder desde PC y celular con soporte completo de cámara, pantalla y `wss://`.

---

## Monitoreo y Reporte Batch

```bash
# Ver procesos activos
pgrep -af 'mediamtx|kafka.Kafka|uvicorn|worker_chat|frame_producer|worker_video|spark_trending|cloudflared'

# Monitorear componentes en tiempo real
tail -f ~/kick-peru/chat_worker.log
tail -f ~/kick-peru/video_worker.log
tail -f ~/kick-peru/spark_trending.log
tail -f ~/kick-peru/web.log

# Inspeccionar datos en HDFS y ejecutar el reporte Batch (Spark SQL)
hdfs dfs -ls -R /kick-peru
spark-submit ~/kick-peru/batch_report.py
```
