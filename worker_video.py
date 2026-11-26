import base64
import json
import subprocess
import time
from datetime import datetime
import cv2
import numpy as np
from kafka import KafkaConsumer, KafkaProducer
from ultralytics import YOLO

KAFKA_BROKER = "localhost:9092"

# Clases COCO asociadas a objetos peligrosos / violencia para demo en tiempo real
DANGEROUS_CLASSES = {"knife", "scissors", "baseball bat"}
CONF_THRESHOLD = 0.35

def save_alert_to_hdfs(alert_data: dict):
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", "/kick-peru/video_alerts"], check=False)
    ts_tag = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    tmp = f"/tmp/video_alert_{ts_tag}.json"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(json.dumps(alert_data, ensure_ascii=False) + "\n")
    subprocess.run(
        ["hdfs", "dfs", "-put", "-f", tmp, f"/kick-peru/video_alerts/alert_{ts_tag}.json"],
        check=False
    )

def main():
    print("[Worker Video] Cargando modelo preentrenado YOLOv8n...")
    model = YOLO("yolov8n.pt")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    consumer = KafkaConsumer(
        "video-frames",
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="video-violence-group"
    )
    print("[Worker Video] Escuchando 'video-frames' en tiempo real...")

    for msg in consumer:
        data = msg.value
        channel = data.get("channel", "canal1")
        b64_img = data.get("frame_b64")
        if not b64_img:
            continue

        img_bytes = base64.b64decode(b64_img)
        np_arr = np.frombuffer(img_bytes, np.uint8)
        frame = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
        if frame is None:
            continue

        results = model(frame, verbose=False)[0]
        detected_labels = []
        danger_found = []

        for box in results.boxes:
            cls_id = int(box.cls[0])
            conf = float(box.conf[0])
            label = model.names[cls_id]
            if conf >= CONF_THRESHOLD:
                detected_labels.append(f"{label}({conf:.2f})")
                if label in DANGEROUS_CLASSES:
                    danger_found.append(f"{label} ({conf*100:.0f}%)")

        print(f"[Worker Video] canal={channel} | detectado={detected_labels}")

        if danger_found:
            reason = "Objeto peligroso / posible violencia detectada: " + ", ".join(danger_found)
            alert_payload = {
                "channel": channel,
                "reason": reason,
                "objects": danger_found,
                "ts": time.time()
            }
            producer.send("alerts", alert_payload)
            producer.flush()
            save_alert_to_hdfs(alert_payload)
            print(f"[ALERTA ENVIADA] canal={channel} -> {reason}")

if __name__ == "__main__":
    main()
