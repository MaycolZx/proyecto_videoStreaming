import base64
import json
import time
import cv2
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
CHANNELS = ["canal1", "canal2", "canal3"]
INTERVAL_SECONDS = 3

def capture_frame(channel: str):
    """Captura un frame del stream HLS local de MediaMTX."""
    url = f"http://localhost:8888/live/{channel}/index.m3u8"
    cap = cv2.VideoCapture(url)
    if not cap.isOpened():
        return None
    ret, frame = cap.read()
    cap.release()
    if not ret or frame is None:
        return None
    # Redimensionar para mantener mensajes ligeros en Kafka
    frame = cv2.resize(frame, (640, 360))
    ok, buf = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), 70])
    if not ok:
        return None
    return base64.b64encode(buf.tobytes()).decode("utf-8")

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        max_request_size=5242880
    )
    print("[Frame Producer] Monitoreando canales activos en MediaMTX...")

    while True:
        for ch in CHANNELS:
            b64_img = capture_frame(ch)
            if b64_img:
                payload = {
                    "channel": ch,
                    "ts": time.time(),
                    "frame_b64": b64_img
                }
                producer.send("video-frames", payload)
                print(f"[Frame Producer] Frame enviado a Kafka -> canal={ch} ({len(b64_img)} bytes)")
        producer.flush()
        time.sleep(INTERVAL_SECONDS)

if __name__ == "__main__":
    main()
