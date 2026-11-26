import asyncio, json, threading, time
import httpx
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
from kafka import KafkaProducer, KafkaConsumer

app = FastAPI()
MEDIAMTX_WEBRTC = "http://127.0.0.1:8891"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Conexiones activas por canal: {"canal1": [ws1, ws2]}
rooms = {"canal1": [], "canal2": [], "canal3": []}
main_loop = None

def get_viewer_counts():
    return {ch: len(sockets) for ch, sockets in rooms.items()}

async def broadcast(channel: str, payload: dict):
    removed = False
    for ws in list(rooms.get(channel, [])):
        try:
            await ws.send_json(payload)
        except Exception:
            if ws in rooms.get(channel, []):
                rooms[channel].remove(ws)
                removed = True
    if removed:
        await broadcast_viewer_counts()

async def broadcast_viewer_counts():
    counts = get_viewer_counts()
    payload = {"event_type": "viewers", "counts": counts}
    for ch, sockets in list(rooms.items()):
        for ws in list(sockets):
            try:
                await ws.send_json(payload)
            except Exception:
                if ws in rooms.get(ch, []):
                    rooms[ch].remove(ws)

def kafka_listener():
    consumer = KafkaConsumer(
        "chat-clean", "alerts",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest"
    )
    for msg in consumer:
        data = msg.value
        channel = data.get("channel", "canal1")
        data["event_type"] = "alert" if msg.topic == "alerts" else "chat"
        if main_loop:
            asyncio.run_coroutine_threadsafe(broadcast(channel, data), main_loop)

@app.on_event("startup")
async def startup_event():
    global main_loop
    main_loop = asyncio.get_running_loop()
    threading.Thread(target=kafka_listener, daemon=True).start()

@app.get("/")
async def get_home():
    with open("index.html", "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())

@app.get("/favicon.ico")
async def favicon():
    return Response(status_code=204)

@app.post("/client-log")
async def client_log(request: Request):
    data = await request.json()
    print(f"[CLIENT-ERR] {data}", flush=True)
    return {"ok": True}

@app.api_route("/webrtc/{channel}/{mode:path}", methods=["POST", "PATCH", "DELETE", "OPTIONS"])
async def proxy_webrtc(channel: str, mode: str, request: Request):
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
        loc = upstream.headers["location"]
        loc = loc.replace(f"/live/{channel}/", f"/webrtc/{channel}/")
        resp_headers["Location"] = loc
    if "etag" in upstream.headers:
        resp_headers["ETag"] = upstream.headers["etag"]
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=upstream.headers.get("content-type"),
        headers=resp_headers,
    )

@app.get("/api/viewers")
async def api_viewers():
    return {"counts": get_viewer_counts()}

@app.websocket("/ws/{channel}/{user}")
async def websocket_endpoint(ws: WebSocket, channel: str, user: str):
    await ws.accept()
    rooms.setdefault(channel, []).append(ws)
    # Evento para Spark Streaming (Viewers & Trending)
    producer.send("viewer-events", {
        "channel": channel, "user": user, "action": "join", "ts": time.time()
    })
    await broadcast_viewer_counts()
    try:
        while True:
            text = await ws.receive_text()
            # Enviar mensaje crudo a Kafka para que lo filtre el worker de chat malicioso
            producer.send("chat-raw", {
                "channel": channel, "user": user, "text": text, "ts": time.time()
            })
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        if ws in rooms.get(channel, []):
            rooms[channel].remove(ws)
        producer.send("viewer-events", {
            "channel": channel, "user": user, "action": "leave", "ts": time.time()
        })
        await broadcast_viewer_counts()
