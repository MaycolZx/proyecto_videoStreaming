import json
import re
import subprocess
import threading
import time
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer

KAFKA_BROKER = "localhost:9092"

# Patrones de chat malicioso (insultos, amenazas, spam/phishing)
TOXIC_WORDS = {
    "idiota", "estupido", "estúpido", "imbecil", "imbécil", "basura",
    "matar", "muere", "matate", "mátate", "golpear", "violencia", "arma",
    "puta", "mierda", "carajo", "conchetumare", "ctm", "huevon", "huevón",
    "webon", "webón", "maldito", "asco", "ladron", "ladrón", "estafa"
}

URL_PATTERN = re.compile(r"(https?://\S+|www\.\S+|bit\.ly/\S+)", re.IGNORECASE)

def evaluate_message(text: str):
    """Retorna (es_malicioso, motivo)."""
    lower = text.lower()
    if URL_PATTERN.search(lower):
        return True, "Enlace sospechoso / posible phishing"
    tokens = re.findall(r"[a-zA-ZáéíóúÁÉÍÓÚñÑ]+", lower)
    for tok in tokens:
        if tok in TOXIC_WORDS:
            return True, f"Lenguaje toxico detectado ({tok})"
    if len(text) >= 12 and sum(1 for c in text if c.isupper()) / len(text) > 0.85:
        return True, "Spam en mayusculas"
    return False, "ok"

clean_buffer = []
malicious_buffer = []
buffer_lock = threading.Lock()

def flush_to_hdfs():
    """Cada 10 segundos guarda los registros acumulados en HDFS distribuido."""
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", "/kick-peru/chat_clean"], check=False)
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", "/kick-peru/chat_malicioso"], check=False)

    while True:
        time.sleep(10)
        with buffer_lock:
            c_batch = list(clean_buffer)
            m_batch = list(malicious_buffer)
            clean_buffer.clear()
            malicious_buffer.clear()

        ts_tag = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        if c_batch:
            tmp = f"/tmp/chat_clean_{ts_tag}.jsonl"
            with open(tmp, "w", encoding="utf-8") as f:
                for item in c_batch:
                    f.write(json.dumps(item, ensure_ascii=False) + "\n")
            subprocess.run(["hdfs", "dfs", "-put", "-f", tmp, f"/kick-peru/chat_clean/batch_{ts_tag}.jsonl"], check=False)
            print(f"[HDFS] Guardados {len(c_batch)} mensajes limpios.")

        if m_batch:
            tmp = f"/tmp/chat_malicioso_{ts_tag}.jsonl"
            with open(tmp, "w", encoding="utf-8") as f:
                for item in m_batch:
                    f.write(json.dumps(item, ensure_ascii=False) + "\n")
            subprocess.run(["hdfs", "dfs", "-put", "-f", tmp, f"/kick-peru/chat_malicioso/batch_{ts_tag}.jsonl"], check=False)
            print(f"[HDFS] Guardados {len(m_batch)} mensajes maliciosos.")

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    consumer = KafkaConsumer(
        "chat-raw",
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="chat-moderation-group"
    )

    threading.Thread(target=flush_to_hdfs, daemon=True).start()
    print("[Worker Chat] Escuchando 'chat-raw' y filtrando en tiempo real...")

    for msg in consumer:
        data = msg.value
        text = data.get("text", "")
        is_bad, reason = evaluate_message(text)

        if is_bad:
            data["blocked_reason"] = reason
            print(f"[BLOQUEADO] {data.get('user')} en {data.get('channel')}: '{text}' -> {reason}")
            with buffer_lock:
                malicious_buffer.append(data)
            producer.send("chat-clean", {
                "channel": data.get("channel", "canal1"),
                "user": "[Moderador IA]",
                "text": f"Mensaje de {data.get('user')} bloqueado ({reason}).",
                "ts": time.time()
            })
        else:
            print(f"[OK] {data.get('user')} en {data.get('channel')}: '{text}'")
            producer.send("chat-clean", data)
            with buffer_lock:
                clean_buffer.append(data)

if __name__ == "__main__":
    main()
