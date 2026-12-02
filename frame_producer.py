import base64
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import httpx
from kafka import KafkaProducer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
APP_API_BASE = os.environ.get("APP_API_BASE", "http://127.0.0.1:8000")
MEDIAMTX_RTSP_BASE = os.environ.get("MEDIAMTX_RTSP_BASE", "rtsp://127.0.0.1:8554")
MEDIAMTX_HLS_BASE = os.environ.get("MEDIAMTX_HLS_BASE", "http://127.0.0.1:8888")
INTERVAL_SECONDS = float(os.environ.get("FRAME_INTERVAL_SECONDS", "3"))
CAPTURE_TIMEOUT_SECONDS = float(os.environ.get("CAPTURE_TIMEOUT_SECONDS", "4.5"))

# Subproceso aislado para evitar que OpenCV/FFmpeg bloquee el productor principal si un canal se cuelga
CAPTURE_HELPER = r"""
import base64, os, sys, cv2
os.environ["OPENCV_FFMPEG_CAPTURE_OPTIONS"] = "rtsp_transport;tcp|stimeout;2500000|rw_timeout;2500000"
urls = sys.argv[1:]
for url in urls:
    cap = cv2.VideoCapture(url, cv2.CAP_FFMPEG)
    try:
        cap.set(cv2.CAP_PROP_OPEN_TIMEOUT_MSEC, 2500)
        cap.set(cv2.CAP_PROP_READ_TIMEOUT_MSEC, 2500)
    except Exception:
        pass
    if not cap.isOpened():
        cap.release()
        continue
    ret, frame = cap.read()
    cap.release()
    if ret and frame is not None:
        frame = cv2.resize(frame, (640, 360))
        ok, buf = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), 72])
        if ok:
            sys.stdout.write(base64.b64encode(buf.tobytes()).decode("utf-8"))
            sys.exit(0)
sys.exit(1)
"""


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_live_streams() -> list:
    """Consulta a app.py que canales estan EN VIVO para evitar sondear canales offline."""
    try:
        resp = httpx.get(f"{APP_API_BASE}/api/streams", timeout=3.0)
        if resp.status_code == 200:
            channels = resp.json().get("channels", [])
            return [ch for ch in channels if ch.get("is_live")]
    except Exception as exc:
        print(f"[Frame Producer][WARN] No se pudo consultar /api/streams: {exc}", flush=True)
    return []


def capture_frame_safe(channel: str):
    """Captura 1 frame via RTSP (soporta H.264, VP8, VP9, WebRTC y RTMP) con fallback HLS y timeout duro."""
    rtsp_url = f"{MEDIAMTX_RTSP_BASE}/live/{channel}"
    hls_url = f"{MEDIAMTX_HLS_BASE}/live/{channel}/index.m3u8"
    try:
        res = subprocess.run(
            [sys.executable, "-c", CAPTURE_HELPER, rtsp_url, hls_url],
            capture_output=True,
            text=True,
            timeout=CAPTURE_TIMEOUT_SECONDS,
        )
        if res.returncode == 0 and res.stdout:
            return res.stdout.strip()
    except subprocess.TimeoutExpired:
        print(f"[Frame Producer][TIMEOUT] canal={channel} supero {CAPTURE_TIMEOUT_SECONDS}s (omitido)", flush=True)
    except Exception as exc:
        print(f"[Frame Producer][ERR] canal={channel} err={exc}", flush=True)
    return None


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        max_request_size=5242880,
    )
    print("[Frame Producer V2] Captura paralela RTSP/HLS con timeout activo para canales EN VIVO...", flush=True)

    with ThreadPoolExecutor(max_workers=5) as pool:
        while True:
            t0 = time.time()
            live_streams = get_live_streams()
            if live_streams:
                futures = {pool.submit(capture_frame_safe, st["channel"]): st for st in live_streams}
                sent = 0
                for fut in as_completed(futures):
                    st = futures[fut]
                    ch = st["channel"]
                    streamer = st.get("streamer") or "desconocido"
                    session_id = st.get("session_id")
                    b64_img = fut.result()
                    if b64_img:
                        now = time.time()
                        payload = {
                            "session_id": session_id,
                            "channel": ch,
                            "streamer": streamer,
                            "ts": now,
                            "iso_time": utc_iso(),
                            "frame_b64": b64_img,
                        }
                        producer.send("video-frames", payload)
                        sent += 1
                        print(
                            f"[Frame Producer] Frame -> canal={ch} streamer={streamer} ({len(b64_img)} bytes)",
                            flush=True,
                        )
                if sent:
                    producer.flush()

            elapsed = time.time() - t0
            sleep_time = max(0.5, INTERVAL_SECONDS - elapsed)
            time.sleep(sleep_time)


if __name__ == "__main__":
    main()
