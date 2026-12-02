import asyncio
import fcntl
import json
import os
import subprocess
import threading
import time
import uuid
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, Response
from kafka import KafkaConsumer, KafkaProducer

app = FastAPI(title="Kick-Peru V2")

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
# MediaMTX HTTP WHIP/WHEP escucha internamente en 127.0.0.1:8891 (UDP/TCP :8889 reservados a WebRTC ICE)
MEDIAMTX_WEBRTC = os.environ.get("MEDIAMTX_WEBRTC", "http://127.0.0.1:8891")
MEDIAMTX_API = os.environ.get("MEDIAMTX_API", "http://127.0.0.1:9997")
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
METRICS_FILE = os.environ.get("METRICS_FILE", os.path.join(BASE_DIR, "metrics.json"))
BATCH_LOCK_FILE = os.environ.get("BATCH_LOCK_FILE", "/tmp/kick_batch.lock")
BATCH_SCRIPT = os.environ.get("BATCH_SCRIPT", os.path.join(BASE_DIR, "batch_report.py"))
CHANNELS = [f"canal{i}" for i in range(1, 11)]
DANGER_COOLDOWN_SECONDS = 20

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
)

# WebSockets conectados por canal: {"canal1": {ws: {"user": str, "is_viewer": bool}}}
rooms = {ch: {} for ch in CHANNELS}

# Estado en vivo por canal
channels_state = {
    ch: {
        "channel": ch,
        "is_live": False,
        "streamer": None,
        "session_id": None,
        "started_at": None,
        "blocked_until": 0.0,
        "last_cutoff_reason": None,
        "last_cutoff_at": None,
    }
    for ch in CHANNELS
}

# Ultimo ranking emitido por Apache Flink (topico trending-top)
flink_trending = {
    ch: {
        "joins_1m": 0,
        "unique_viewers_1m": 0,
        "window_start": None,
        "window_end": None,
        "updated_ts": 0,
    }
    for ch in CHANNELS
}

main_loop = None
recalc_status = {
    "running": False,
    "last_started_at": None,
    "last_finished_at": None,
    "last_error": None,
}


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def send_kafka(topic: str, payload: dict) -> None:
    try:
        producer.send(topic, payload)
    except Exception as exc:
        print(f"[APP][KAFKA-ERR] topic={topic} err={exc}", flush=True)


def get_live_viewer_count(channel: str) -> int:
    """Solo contabiliza espectadores cuando el canal tiene una transmision en vivo activa."""
    if not channels_state[channel]["is_live"]:
        return 0
    return sum(1 for meta in rooms[channel].values() if meta.get("is_viewer"))


def build_channels_snapshot() -> list:
    now = time.time()
    items = []
    for ch in CHANNELS:
        st = channels_state[ch]
        tr = flink_trending[ch]
        live_viewers = get_live_viewer_count(ch)
        # Ventana activa reciente de Flink (ultimos 90s para no mantener rankings viejos)
        flink_fresh = (now - tr["updated_ts"]) <= 90 if tr["updated_ts"] else False
        joins_1m = tr["joins_1m"] if flink_fresh else 0
        unique_1m = tr["unique_viewers_1m"] if flink_fresh else 0
        items.append({
            "channel": ch,
            "is_live": st["is_live"],
            "streamer": st["streamer"],
            "session_id": st["session_id"],
            "started_at": st["started_at"],
            "viewers": live_viewers,
            "joins_1m": joins_1m,
            "unique_viewers_1m": unique_1m,
            "window_end": tr["window_end"] if flink_fresh else None,
            "blocked_remaining": max(0, int(st["blocked_until"] - now)),
            "last_cutoff_reason": st["last_cutoff_reason"],
        })

    # Orden dinamico: 1) EN VIVO primero, 2) Viewers actuales (desc), 3) Top Flink 1m (desc), 4) orden numerico
    items.sort(
        key=lambda x: (
            0 if x["is_live"] else 1,
            -x["viewers"],
            -x["unique_viewers_1m"],
            -x["joins_1m"],
            CHANNELS.index(x["channel"]),
        )
    )
    for idx, item in enumerate(items, start=1):
        item["rank"] = idx
    return items


async def broadcast_room(channel: str, payload: dict) -> None:
    if channel not in rooms:
        return
    dead = []
    for ws in list(rooms[channel].keys()):
        try:
            await ws.send_json(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        await cleanup_socket(channel, ws)


async def broadcast_all(payload: dict) -> None:
    for ch in CHANNELS:
        await broadcast_room(ch, payload)


async def broadcast_channels_update() -> None:
    await broadcast_all({
        "event_type": "channels_update",
        "channels": build_channels_snapshot(),
        "ts": time.time(),
    })


async def kick_mediamtx_channel(channel: str) -> None:
    """Desconecta activamente la sesion publicadora (WebRTC o RTMP) en MediaMTX API v3."""
    path_name = f"live/{channel}"
    try:
        async with httpx.AsyncClient(timeout=4.0) as client:
            # 1. Revisar sesiones WebRTC activas (WHIP)
            r = await client.get(f"{MEDIAMTX_API}/v3/webrtcsessions/list")
            if r.status_code == 200:
                for item in r.json().get("items", []):
                    if item.get("path") == path_name and item.get("state") == "publish":
                        sid = item.get("id")
                        if sid:
                            await client.post(f"{MEDIAMTX_API}/v3/webrtcsessions/kick/{sid}")
                            print(f"[MediaMTX] WebRTC publisher kicked: {path_name} ({sid})", flush=True)

            # 2. Revisar conexiones RTMP activas (OBS Studio)
            r2 = await client.get(f"{MEDIAMTX_API}/v3/rtmpconns/list")
            if r2.status_code == 200:
                for item in r2.json().get("items", []):
                    if item.get("path") == path_name and item.get("state") == "publish":
                        cid = item.get("id")
                        if cid:
                            await client.post(f"{MEDIAMTX_API}/v3/rtmpconns/kick/{cid}")
                            print(f"[MediaMTX] RTMP publisher kicked: {path_name} ({cid})", flush=True)
    except Exception as exc:
        print(f"[MediaMTX][WARN] No se pudo desconectar {path_name} por API: {exc}", flush=True)


async def start_stream_session(channel: str, streamer: str) -> dict:
    st = channels_state[channel]
    now = time.time()

    if st["blocked_until"] > now:
        remaining = int(st["blocked_until"] - now) + 1
        raise HTTPException(
            status_code=403,
            detail=f"Canal bloqueado temporalmente ({remaining}s) por corte de seguridad: {st['last_cutoff_reason']}",
        )

    if st["is_live"] and st["streamer"] != streamer:
        raise HTTPException(
            status_code=409,
            detail=f"{channel} ya tiene una transmision activa por {st['streamer']}.",
        )

    # Si ya estaba live con el mismo streamer, reutilizar sesion
    if st["is_live"] and st["streamer"] == streamer:
        return dict(st)

    session_id = str(uuid.uuid4())
    st["is_live"] = True
    st["streamer"] = streamer
    st["session_id"] = session_id
    st["started_at"] = now
    st["last_cutoff_reason"] = None

    send_kafka("stream-events", {
        "event_type": "stream_start",
        "session_id": session_id,
        "channel": channel,
        "streamer": streamer,
        "reason": "started",
        "started_at": now,
        "ended_at": None,
        "duration_sec": 0.0,
        "ts": now,
        "iso_time": utc_iso(),
    })

    # Activar conteo de espectadores para quienes ya estaban esperando en este canal
    for ws, meta in list(rooms[channel].items()):
        if meta["user"] != streamer and not meta["is_viewer"]:
            meta["is_viewer"] = True
            send_kafka("viewer-events", {
                "event_type": "viewer_join",
                "session_id": session_id,
                "channel": channel,
                "user": meta["user"],
                "ts": now,
                "iso_time": utc_iso(),
            })

    await broadcast_channels_update()
    print(f"[STREAM START] canal={channel} streamer={streamer} session={session_id}", flush=True)
    return dict(st)


async def end_stream_session(channel: str, reason: str = "manual_stop", forced: bool = False) -> None:
    st = channels_state[channel]
    if not st["is_live"]:
        return

    now = time.time()
    session_id = st["session_id"]
    streamer = st["streamer"]
    started_at = st["started_at"] or now
    duration_sec = round(max(0.0, now - started_at), 2)

    # Emitir viewer_leave para todos los espectadores activos de esa sesion
    for ws, meta in list(rooms[channel].items()):
        if meta.get("is_viewer"):
            meta["is_viewer"] = False
            send_kafka("viewer-events", {
                "event_type": "viewer_leave",
                "session_id": session_id,
                "channel": channel,
                "user": meta["user"],
                "ts": now,
                "iso_time": utc_iso(),
            })

    st["is_live"] = False
    st["streamer"] = None
    st["session_id"] = None
    st["started_at"] = None
    if forced:
        st["blocked_until"] = now + DANGER_COOLDOWN_SECONDS
        st["last_cutoff_reason"] = reason
        st["last_cutoff_at"] = now

    send_kafka("stream-events", {
        "event_type": "stream_forced_stop" if forced else "stream_end",
        "session_id": session_id,
        "channel": channel,
        "streamer": streamer,
        "reason": reason,
        "started_at": started_at,
        "ended_at": now,
        "duration_sec": duration_sec,
        "ts": now,
        "iso_time": utc_iso(),
    })

    await broadcast_channels_update()
    print(
        f"[STREAM {'FORCED STOP' if forced else 'END'}] canal={channel} streamer={streamer} dur={duration_sec}s reason={reason}",
        flush=True,
    )


async def handle_danger_alert(alert_data: dict) -> None:
    channel = alert_data.get("channel", "canal1")
    if channel not in channels_state:
        return
    reason = alert_data.get("reason", "Contenido peligroso o violento detectado")
    streamer = alert_data.get("streamer") or channels_state[channel].get("streamer") or "desconocido"

    # 1. Enviar senal force_stop al navegador del streamer + alerta a todos los espectadores del canal
    await broadcast_room(channel, {
        "event_type": "force_stop",
        "channel": channel,
        "streamer": streamer,
        "reason": reason,
        "category": alert_data.get("category", "violence"),
        "confidence": alert_data.get("confidence", 0.0),
        "ts": time.time(),
    })

    # 2. Cortar la sesion directamente en MediaMTX (WebRTC/RTMP)
    await kick_mediamtx_channel(channel)

    # 3. Marcar canal offline, registrar stream_forced_stop y cerrar viewers activos
    await end_stream_session(channel, reason=reason, forced=True)


async def cleanup_socket(channel: str, ws: WebSocket) -> None:
    if channel not in rooms or ws not in rooms[channel]:
        return
    meta = rooms[channel].pop(ws)
    user = meta["user"]
    was_viewer = meta.get("is_viewer", False)
    st = channels_state[channel]
    now = time.time()

    if was_viewer and st["is_live"]:
        send_kafka("viewer-events", {
            "event_type": "viewer_leave",
            "session_id": st["session_id"],
            "channel": channel,
            "user": user,
            "ts": now,
            "iso_time": utc_iso(),
        })

    # Si el streamer cerro la pestana/navegador sin pulsar Detener, cerrar el directo
    if st["is_live"] and st["streamer"] == user:
        still_connected = any(m["user"] == user for m in rooms[channel].values())
        if not still_connected:
            await kick_mediamtx_channel(channel)
            await end_stream_session(channel, reason="streamer_disconnected", forced=False)
            return

    await broadcast_channels_update()


def kafka_listener() -> None:
    consumer = KafkaConsumer(
        "chat-clean",
        "alerts",
        "trending-top",
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="kick-peru-webapp-v2",
    )
    print("[APP] Escuchando Kafka: chat-clean, alerts, trending-top...", flush=True)
    for msg in consumer:
        data = msg.value
        if not isinstance(data, dict) or not main_loop:
            continue

        if msg.topic == "chat-clean":
            channel = data.get("channel", "canal1")
            data["event_type"] = "chat"
            asyncio.run_coroutine_threadsafe(broadcast_room(channel, data), main_loop)

        elif msg.topic == "alerts":
            asyncio.run_coroutine_threadsafe(handle_danger_alert(data), main_loop)

        elif msg.topic == "trending-top":
            ch = data.get("channel")
            if ch in flink_trending:
                flink_trending[ch] = {
                    "joins_1m": int(data.get("joins_1m", 0) or 0),
                    "unique_viewers_1m": int(data.get("unique_viewers_1m", 0) or 0),
                    "window_start": data.get("window_start"),
                    "window_end": data.get("window_end"),
                    "updated_ts": int(data.get("updated_ts", time.time()) or time.time()),
                }
                asyncio.run_coroutine_threadsafe(broadcast_channels_update(), main_loop)


def is_batch_locked() -> bool:
    if recalc_status["running"]:
        return True
    try:
        with open(BATCH_LOCK_FILE, "a+") as f:
            try:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
                return False
            except BlockingIOError:
                return True
    except Exception:
        return False


def run_batch_recalculate_worker(lock_fd) -> None:
    recalc_status["running"] = True
    recalc_status["last_started_at"] = utc_iso()
    recalc_status["last_error"] = None
    try:
        env = os.environ.copy()
        env["PYSPARK_PYTHON"] = env.get("PYSPARK_PYTHON", "/usr/bin/python3")
        cmd = [
            "spark-submit",
            "--master", "yarn",
            "--deploy-mode", "client",
            "--driver-memory", "1g",
            "--executor-memory", "1g",
            "--num-executors", "2",
            BATCH_SCRIPT,
        ]
        print(f"[BATCH-RECALC] Ejecutando: {' '.join(cmd)}", flush=True)
        res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=600)
        if res.returncode != 0:
            err_tail = (res.stderr or res.stdout or "Error ejecutando Spark").strip()[-500:]
            recalc_status["last_error"] = err_tail
            print(f"[BATCH-RECALC][ERR] code={res.returncode} {err_tail}", flush=True)
        else:
            print("[BATCH-RECALC] Completado correctamente.", flush=True)
    except Exception as exc:
        recalc_status["last_error"] = str(exc)
        print(f"[BATCH-RECALC][EXC] {exc}", flush=True)
    finally:
        recalc_status["running"] = False
        recalc_status["last_finished_at"] = utc_iso()
        try:
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            lock_fd.close()
        except Exception:
            pass


@app.on_event("startup")
async def startup_event() -> None:
    global main_loop
    main_loop = asyncio.get_running_loop()
    threading.Thread(target=kafka_listener, daemon=True).start()


@app.get("/")
async def get_home():
    with open(os.path.join(BASE_DIR, "index.html"), "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


@app.get("/favicon.ico")
async def favicon():
    return Response(status_code=204)


@app.post("/client-log")
async def client_log(request: Request):
    data = await request.json()
    print(f"[CLIENT-ERR] {data}", flush=True)
    return {"ok": True}


@app.get("/api/streams")
async def api_streams():
    """Devuelve estado en vivo, sesiones y ranking Flink de todos los canales (usado por frontend y frame_producer)."""
    return {"channels": build_channels_snapshot(), "ts": time.time()}


@app.post("/api/streams/{channel}/start")
async def api_stream_start(channel: str, request: Request):
    if channel not in channels_state:
        raise HTTPException(status_code=404, detail="Canal no encontrado")
    body = await request.json()
    streamer = str(body.get("streamer", "")).strip()
    if not streamer or len(streamer) > 30:
        raise HTTPException(status_code=400, detail="Nombre de usuario invalido")
    state = await start_stream_session(channel, streamer)
    return {"ok": True, "stream": state}


@app.post("/api/streams/{channel}/stop")
async def api_stream_stop(channel: str, request: Request):
    if channel not in channels_state:
        raise HTTPException(status_code=404, detail="Canal no encontrado")
    body = await request.json()
    reason = str(body.get("reason", "manual_stop"))
    await kick_mediamtx_channel(channel)
    await end_stream_session(channel, reason=reason, forced=False)
    return {"ok": True}


@app.get("/api/metrics")
async def api_metrics():
    """Lee el archivo metrics.json generado atomicamente por Spark Batch sobre YARN."""
    running = is_batch_locked()
    no_cache = {"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"}
    if not os.path.isfile(METRICS_FILE):
        return JSONResponse(
            content={
                "ready": False,
                "is_running": running,
                "last_error": recalc_status["last_error"],
                "message": "Aun no se han generado metricas batch. Espera al primer ciclo o pulsa 'Recalcular ahora'.",
                "data": None,
            },
            headers=no_cache,
        )
    try:
        with open(METRICS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        return JSONResponse(
            content={
                "ready": True,
                "is_running": running,
                "last_error": recalc_status["last_error"],
                "data": data,
            },
            headers=no_cache,
        )
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Error leyendo metrics.json: {exc}")


@app.post("/api/metrics/recalculate")
async def api_metrics_recalculate():
    """Lanza un recalculo manual de Spark Batch protegido por flock para evitar solapamiento en YARN."""
    if recalc_status["running"]:
        raise HTTPException(
            status_code=409,
            detail="Ya hay un calculo de Spark ejecutandose en YARN. Espera a que termine.",
        )
    lock_fd = open(BATCH_LOCK_FILE, "a+")
    try:
        fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_fd.close()
        raise HTTPException(
            status_code=409,
            detail="Ya hay un calculo de Spark ejecutandose en YARN. Espera a que termine.",
        )

    recalc_status["running"] = True
    recalc_status["last_started_at"] = utc_iso()
    recalc_status["last_error"] = None
    threading.Thread(target=run_batch_recalculate_worker, args=(lock_fd,), daemon=True).start()
    return JSONResponse(
        content={
            "ok": True,
            "status": "started",
            "message": "Calculo Spark Batch iniciado sobre YARN (~20-30s). Se actualizara automaticamente.",
        },
        headers={"Cache-Control": "no-store"},
    )


@app.api_route("/webrtc/{channel}/{mode:path}", methods=["POST", "PATCH", "DELETE", "OPTIONS"])
async def proxy_webrtc(channel: str, mode: str, request: Request):
    """Proxy inverso WHIP/WHEP hacia MediaMTX local (evita Mixed Content bajo HTTPS/cloudflared)."""
    if channel in channels_state and mode.startswith("whip") and request.method == "POST":
        st = channels_state[channel]
        if st["blocked_until"] > time.time():
            raise HTTPException(
                status_code=403,
                detail=f"Transmision bloqueada temporalmente por peligro: {st['last_cutoff_reason']}",
            )

    target_url = f"{MEDIAMTX_WEBRTC}/live/{channel}/{mode}"
    body = await request.body()
    headers = {}
    if "content-type" in request.headers:
        headers["Content-Type"] = request.headers["content-type"]
    if "if-match" in request.headers:
        headers["If-Match"] = request.headers["if-match"]

    async with httpx.AsyncClient(timeout=15.0) as client:
        upstream = await client.request(
            request.method,
            target_url,
            content=body,
            headers=headers,
        )

    resp_headers = {}
    if "location" in upstream.headers:
        loc = upstream.headers["location"].replace(f"/live/{channel}/", f"/webrtc/{channel}/")
        resp_headers["Location"] = loc
    if "etag" in upstream.headers:
        resp_headers["ETag"] = upstream.headers["etag"]

    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=upstream.headers.get("content-type"),
        headers=resp_headers,
    )


@app.websocket("/ws/{channel}/{user}")
async def websocket_endpoint(ws: WebSocket, channel: str, user: str):
    if channel not in rooms:
        await ws.close(code=1008)
        return
    clean_user = user.strip()[:30]
    if not clean_user:
        await ws.close(code=1008)
        return

    await ws.accept()
    st = channels_state[channel]
    is_viewer = bool(st["is_live"] and st["streamer"] != clean_user)
    rooms[channel][ws] = {"user": clean_user, "is_viewer": is_viewer}

    if is_viewer:
        now = time.time()
        send_kafka("viewer-events", {
            "event_type": "viewer_join",
            "session_id": st["session_id"],
            "channel": channel,
            "user": clean_user,
            "ts": now,
            "iso_time": utc_iso(),
        })

    # Enviar estado actual de canales inmediatamente a todos
    await broadcast_channels_update()

    try:
        while True:
            text = (await ws.receive_text()).strip()
            if not text:
                continue
            # Solo permitir chatear si el canal tiene transmision en vivo activa
            if not channels_state[channel]["is_live"]:
                await ws.send_json({
                    "event_type": "system",
                    "channel": channel,
                    "text": "El chat esta bloqueado: no hay una transmision en vivo en este canal.",
                    "ts": time.time(),
                })
                continue

            now = time.time()
            send_kafka("chat-raw", {
                "session_id": channels_state[channel]["session_id"],
                "channel": channel,
                "user": clean_user,
                "text": text,
                "ts": now,
                "iso_time": utc_iso(),
            })
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        await cleanup_socket(channel, ws)
