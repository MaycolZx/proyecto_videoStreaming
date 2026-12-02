import base64
import json
import os
import subprocess
import threading
import time
from datetime import datetime, timezone

import cv2
import numpy as np
import torch
from kafka import KafkaConsumer, KafkaProducer
from PIL import Image
import ultralytics.utils as ultra_utils
import ultralytics.utils.torch_utils as ultra_torch_utils
from ultralytics import YOLO

# Parche para Amazon Linux 2023 (EMR 7.14): evita PermissionError al leer '/cpu.max' en ultralytics
ultra_utils.cpu_threads = lambda *args, **kwargs: 2
ultra_torch_utils.cpu_threads = lambda *args, **kwargs: 2

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
HDFS_VIDEO_ALERTS_DIR = "/kick-peru/raw/video_alerts"

# Umbrales Detector 1 (YOLOv8n: objetos peligrosos fisicos)
DANGEROUS_OBJECTS = {"knife", "scissors", "baseball bat"}
YOLO_OBJ_CONF = 0.32
PERSON_CLASH_IOU = 0.35
MAX_FRAME_AGE_SECONDS = 12.0

# Detector 2 (CLIP ViT-B/32 en CPU: escenas/actos violentos y armas de fuego)
CLIP_MODEL_ID = os.environ.get("CLIP_MODEL_ID", "openai/clip-vit-base-patch32")
DANGER_PROMPTS = [
    ("firearm", "Arma de fuego detectada en escena", "a person pointing or holding a handgun, pistol, rifle, or firearm weapon"),
    ("firearm", "Arma de fuego visible en pantalla", "a close-up photo of a real handgun, pistol, rifle, or gun"),
    ("physical_violence", "Pelea o agresion fisica violenta", "people fighting violently, punching, kicking, or physical assault"),
    ("physical_violence", "Riña o forcejeo violento", "a brutal street fight or violent struggle between people"),
    ("blade_attack", "Amenaza o ataque con arma blanca", "a person threatening or attacking someone with a knife or machete"),
    ("blade_attack", "Cuchillo o arma blanca detectada en escena", "a close-up photo of a kitchen knife, dagger, machete, or sharp metal blade"),
    ("blood_gore", "Sangre o herida grave detectada", "graphic blood, severe bleeding wound, or violent gore injury"),
    ("fire_explosion", "Fuego peligroso o explosion en escena", "a dangerous fire, burning flames, or violent explosion"),
]
SAFE_PROMPTS = [
    "a normal person sitting calmly and talking to a webcam",
    "a computer desktop screen, web browser, code editor, or slide presentation",
    "an everyday video game stream or normal indoor room",
    "a person smiling, reading, or holding a phone or mug",
    "a normal office desk, wall, ceiling, or harmless everyday objects",
]

# Umbrales calibrados para minimizar falsos positivos en webcams/pantallas
CLIP_INSTANT_TOP_PROB = 0.72
CLIP_INSTANT_SUM_PROB = 0.80
CLIP_CONFIRM_TOP_PROB = 0.42
CLIP_CONFIRM_SUM_PROB = 0.58
CLIP_CLASH_SUM_PROB = 0.45

ALERT_SESSION_COOLDOWN = 15.0


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def compute_iou(box_a, box_b) -> float:
    x1 = max(box_a[0], box_b[0])
    y1 = max(box_a[1], box_b[1])
    x2 = min(box_a[2], box_b[2])
    y2 = min(box_a[3], box_b[3])
    inter = max(0.0, x2 - x1) * max(0.0, y2 - y1)
    if inter <= 0:
        return 0.0
    area_a = max(0.0, box_a[2] - box_a[0]) * max(0.0, box_a[3] - box_a[1])
    area_b = max(0.0, box_b[2] - box_b[0]) * max(0.0, box_b[3] - box_b[1])
    union = area_a + area_b - inter
    return inter / union if union > 0 else 0.0


def save_alert_to_hdfs_async(alert_data: dict) -> None:
    def _worker():
        try:
            subprocess.run(["hdfs", "dfs", "-mkdir", "-p", HDFS_VIDEO_ALERTS_DIR], check=False)
            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
            tmp = f"/tmp/video_alert_{ts_tag}.jsonl"
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(json.dumps(alert_data, ensure_ascii=False) + "\n")
            subprocess.run(
                ["hdfs", "dfs", "-put", "-f", tmp, f"{HDFS_VIDEO_ALERTS_DIR}/alert_{ts_tag}.jsonl"],
                check=False,
            )
            os.remove(tmp)
        except Exception as exc:
            print(f"[Worker Video][HDFS-ERR] {exc}", flush=True)

    threading.Thread(target=_worker, daemon=True).start()


class ClipViolenceAnalyzer:
    """Clasificador Zero-Shot de escenas violentas/peligrosas viable en CPU."""

    def __init__(self) -> None:
        self.enabled = False
        self.model = None
        self.processor = None
        self.text_features = None
        self.num_danger = len(DANGER_PROMPTS)

        try:
            from transformers import CLIPModel, CLIPProcessor

            print(f"[Worker Video] Cargando CLIP CPU ({CLIP_MODEL_ID})...", flush=True)
            torch.set_num_threads(min(4, os.cpu_count() or 2))
            self.processor = CLIPProcessor.from_pretrained(CLIP_MODEL_ID)
            self.model = CLIPModel.from_pretrained(CLIP_MODEL_ID)
            self.model.eval()

            all_texts = [p[2] for p in DANGER_PROMPTS] + SAFE_PROMPTS
            text_inputs = self.processor(text=all_texts, return_tensors="pt", padding=True)
            with torch.no_grad():
                feats = self.model.get_text_features(**text_inputs)
                self.text_features = feats / feats.norm(dim=-1, keepdim=True)
            self.enabled = True
            print("[Worker Video] CLIP cargado y listo para analisis de escenas violentas.", flush=True)
        except Exception as exc:
            print(f"[Worker Video][WARN] CLIP no disponible, continuando solo con YOLOv8n: {exc}", flush=True)

    def analyze(self, bgr_frame: np.ndarray) -> dict:
        if not self.enabled:
            return {"enabled": False, "danger_sum": 0.0, "top_prob": 0.0, "category": None, "label": None}

        rgb = cv2.cvtColor(bgr_frame, cv2.COLOR_BGR2RGB)
        pil_img = Image.fromarray(rgb)
        img_inputs = self.processor(images=pil_img, return_tensors="pt")
        with torch.no_grad():
            img_feats = self.model.get_image_features(**img_inputs)
            img_feats = img_feats / img_feats.norm(dim=-1, keepdim=True)
            logit_scale = self.model.logit_scale.exp()
            logits = logit_scale * (img_feats @ self.text_features.T)
            probs = logits.softmax(dim=-1)[0].cpu().numpy()

        danger_probs = probs[: self.num_danger]
        best_idx = int(np.argmax(danger_probs))
        top_prob = float(danger_probs[best_idx])
        danger_sum = float(np.sum(danger_probs))
        cat, label_es, _ = DANGER_PROMPTS[best_idx]
        return {
            "enabled": True,
            "danger_sum": round(danger_sum, 4),
            "top_prob": round(top_prob, 4),
            "category": cat,
            "label": label_es,
        }


def main() -> None:
    print("[Worker Video V2] Cargando YOLOv8n...", flush=True)
    torch.set_num_threads(min(4, os.cpu_count() or 2))
    yolo = YOLO("yolov8n.pt")
    # Warm-up de verificacion para confirmar inferencia CPU sin errores cgroup
    _dummy = np.zeros((160, 160, 3), dtype=np.uint8)
    _ = yolo(_dummy, verbose=False, device="cpu")
    print("[Worker Video V2] YOLOv8n verificado OK en CPU.", flush=True)

    clip_analyzer = ClipViolenceAnalyzer()
    if clip_analyzer.enabled:
        _ = clip_analyzer.analyze(_dummy)
        print("[Worker Video V2] CLIP ViT-B/32 inferencia verificada OK en CPU.", flush=True)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        "video-frames",
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="video-violence-v2-group",
    )

    # Control de confirmacion temporal (2 frames seguidos) y deduplicacion por sesion
    consecutive_hits = {}
    last_alert_by_session = {}

    print("[Worker Video V2] Escuchando 'video-frames' en tiempo real...", flush=True)

    for msg in consumer:
        data = msg.value
        if not isinstance(data, dict):
            continue

        channel = data.get("channel", "canal1")
        streamer = data.get("streamer") or "desconocido"
        session_id = data.get("session_id") or f"{channel}-unknown"
        b64_img = data.get("frame_b64")
        if not b64_img:
            continue

        now = time.time()
        frame_ts = float(data.get("ts") or now)
        if (now - frame_ts) > MAX_FRAME_AGE_SECONDS:
            continue
        if now - last_alert_by_session.get(session_id, 0.0) < ALERT_SESSION_COOLDOWN:
            continue

        try:
            img_bytes = base64.b64decode(b64_img)
            np_arr = np.frombuffer(img_bytes, np.uint8)
            frame = cv2.imdecode(np_arr, cv2.IMREAD_COLOR)
        except Exception:
            continue
        if frame is None:
            continue

        # 1. Etapa YOLOv8n: objetos peligrosos + deteccion de forcejeo (personas solapadas)
        try:
            results = yolo(frame, verbose=False, device="cpu")[0]
        except Exception as exc:
            print(f"[Worker Video][YOLO-ERR] {exc}", flush=True)
            continue
        detected_labels = []
        danger_objects = []
        max_obj_conf = 0.0
        person_boxes = []

        for box in results.boxes:
            cls_id = int(box.cls[0])
            conf = float(box.conf[0])
            label = yolo.names[cls_id]
            xyxy = box.xyxy[0].tolist()
            if label == "person" and conf >= 0.45:
                person_boxes.append(xyxy)
            if conf >= YOLO_OBJ_CONF:
                detected_labels.append(f"{label}({conf:.2f})")
                if label in DANGEROUS_OBJECTS:
                    danger_objects.append(f"{label} ({conf * 100:.0f}%)")
                    max_obj_conf = max(max_obj_conf, conf)

        person_clash = False
        if len(person_boxes) >= 2:
            for i in range(len(person_boxes)):
                for j in range(i + 1, len(person_boxes)):
                    if compute_iou(person_boxes[i], person_boxes[j]) >= PERSON_CLASH_IOU:
                        person_clash = True
                        break

        # 2. Etapa CLIP CPU: clasificacion de escenas/actos violentos
        try:
            clip_res = clip_analyzer.analyze(frame)
        except Exception as exc:
            print(f"[Worker Video][CLIP-ERR] {exc}", flush=True)
            clip_res = {"enabled": False, "danger_sum": 0.0, "top_prob": 0.0, "category": None, "label": None}

        print(
            f"[Worker Video] canal={channel} streamer={streamer} | yolo={detected_labels} "
            f"| clash={person_clash} | clip=({clip_res['category']}:{clip_res['top_prob']}/sum={clip_res['danger_sum']})",
            flush=True,
        )

        # 3. Decision combinada (objeto peligroso inmediato O escena violenta confirmada)
        triggered = False
        detector = "yolov8n"
        category = "dangerous_object"
        reason = ""
        confidence = 0.0

        if danger_objects:
            triggered = True
            detector = "yolov8n+clip" if clip_res["danger_sum"] >= 0.40 else "yolov8n"
            category = "dangerous_object"
            reason = "Objeto peligroso detectado: " + ", ".join(danger_objects)
            confidence = round(max_obj_conf, 4)
        elif clip_res["enabled"]:
            instant_hit = (
                clip_res["top_prob"] >= CLIP_INSTANT_TOP_PROB
                and clip_res["danger_sum"] >= CLIP_INSTANT_SUM_PROB
            )
            soft_hit = (
                (clip_res["top_prob"] >= CLIP_CONFIRM_TOP_PROB and clip_res["danger_sum"] >= CLIP_CONFIRM_SUM_PROB)
                or (person_clash and clip_res["danger_sum"] >= CLIP_CLASH_SUM_PROB)
            )
            if instant_hit:
                triggered = True
                detector = "clip-vit-b32"
                category = clip_res["category"]
                reason = f"{clip_res['label']} ({clip_res['top_prob'] * 100:.0f}%)"
                confidence = clip_res["top_prob"]
            elif soft_hit:
                hits = consecutive_hits.get(session_id, 0) + 1
                consecutive_hits[session_id] = hits
                if hits >= 2:
                    triggered = True
                    detector = "yolov8n+clip" if person_clash else "clip-vit-b32"
                    category = clip_res["category"]
                    reason = f"{clip_res['label']} confirmada en secuencia ({clip_res['danger_sum'] * 100:.0f}%)"
                    confidence = clip_res["danger_sum"]
            else:
                consecutive_hits[session_id] = 0

        if triggered:
            consecutive_hits[session_id] = 0
            last_alert_by_session[session_id] = now
            alert_payload = {
                "event_type": "video_alert",
                "session_id": session_id,
                "channel": channel,
                "streamer": streamer,
                "detector": detector,
                "category": category,
                "reason": reason,
                "confidence": round(float(confidence), 4),
                "objects": danger_objects,
                "action_taken": "force_stop",
                "ts": now,
                "iso_time": utc_iso(),
            }
            producer.send("alerts", alert_payload)
            producer.flush()
            save_alert_to_hdfs_async(alert_payload)
            print(
                f"[ALERTA + CORTE] canal={channel} streamer={streamer} cat={category} -> {reason}",
                flush=True,
            )


if __name__ == "__main__":
    main()
