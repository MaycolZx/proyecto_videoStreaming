import json
import os
import re
import subprocess
import threading
import time
import unicodedata
from collections import deque
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")

HDFS_CHAT_CLEAN = "/kick-peru/raw/chat_clean"
HDFS_CHAT_MALICIOUS = "/kick-peru/raw/chat_malicioso"
HDFS_STREAM_SESSIONS = "/kick-peru/raw/stream_sessions"

# Mapa de sustituciones comunes usadas para evadir filtros (leetspeak / simbolos)
LEET_TABLE = str.maketrans({
    "0": "o",
    "1": "i",
    "3": "e",
    "4": "a",
    "5": "s",
    "7": "t",
    "@": "a",
    "$": "s",
    "!": "i",
    "|": "i",
    "+": "t",
})

# Palabras/jergas bloqueadas por categoria (ya normalizadas sin tildes)
THREAT_WORDS = {
    "matar", "matate", "suicidate", "muere", "muerete", "disparar", "acuchillar",
    "tiroteo", "bomba", "violar", "violacion", "secuestrar", "doxeo", "doxear",
    "golpear", "matarlo", "matarla", "matarte", "degollar", "balear",
}

PROFANITY_WORDS = {
    # Jergas peruanas / latinoamericanas / espanol general
    "conchetumare", "conchatumare", "conchatumadre", "reconchatumare", "reconchetumare",
    "chuchatumadre", "ctm", "ctmr", "ctmre", "csm", "ptm", "ptmr", "hdp", "hdpm",
    "hijodeputa", "hijueputa", "puta", "puto", "putita", "putazo", "prostituta",
    "perra", "zorra", "mierda", "mierdero", "carajo", "cojudo", "cojuda",
    "huevon", "huevona", "huevonazo", "webon", "webona", "webonazo", "wevon", "wevonazo", "weon", "weona", "weonazo",
    "boludo", "boluda", "pelotudo", "pelotuda", "pendejo", "pendeja", "cojudazo",
    "cabron", "cabrona", "culero", "culera", "chingar", "chingada", "chinga",
    "verga", "vergazo", "pinga", "pichula", "chucha", "concha", "cagada", "cagar",
    "maricon", "marica", "mariconazo", "cabro", "rosca",
    "idiota", "estupido", "estupida", "imbecil", "tarado", "tarada",
    "retrasado", "mongol", "mongolo", "baboso", "babosa", "basura", "escoria",
    "maldito", "maldita", "malparido", "gonorrea", "gilipollas", "mamaguevo",
    "mmg", "lacra", "ladron", "estafador", "estafa", "porno", "pornografia",
    "xxx", "nudes", "asco", "mrd", "mrda", "pta", "pto", "ptas",
}

PHRASE_PATTERNS = [
    (re.compile(r"\b(te\s+voy\s+a\s+matar|ojala\s+te\s+mueras|voy\s+a\s+tu\s+casa)\b"), "Amenaza directa", "high", "threat_phrase"),
    (re.compile(r"\b(hijo\s+de\s+puta|hija\s+de\s+puta|la\s+concha\s+de\s+tu\s+madre|vete\s+a\s+la\s+mierda)\b"), "Insulto grave", "high", "profanity_phrase"),
    (re.compile(r"\b(gana\s+dinero\s+facil|crypto\s+gratis|regalo\s+nitro|haz\s+clic\s+aqui)\b"), "Posible estafa / spam comercial", "medium", "scam_phrase"),
]

# Deteccion de evasiones con asteriscos/puntos/simbolos dentro de una palabra (ej. p*ta, m*erda, h.d.p)
OBFUSCATED_PATTERNS = [
    (re.compile(r"(?:^|\s)p[\W_0-9]*u?[\W_0-9]*t[\W_0-9]*[ao](?:s)?(?:\s|$)"), "Lenguaje ofensivo evadido (p*ta)", "high", "obfuscated_profanity"),
    (re.compile(r"(?:^|\s)m[\W_0-9]*[i1!]?[\W_0-9]*[e3]?[\W_0-9]*r[\W_0-9]*d[\W_0-9]*[a4@](?:s)?(?:\s|$)"), "Lenguaje ofensivo evadido (m*erda)", "high", "obfuscated_profanity"),
    (re.compile(r"(?:^|\s)c[\W_]*t[\W_]*m(?:r)?(?:\s|$)"), "Jerga ofensiva evadida (c.t.m)", "high", "obfuscated_profanity"),
    (re.compile(r"(?:^|\s)h[\W_]*d[\W_]*p(?:\s|$)"), "Insulto evadido (h.d.p)", "high", "obfuscated_profanity"),
    (re.compile(r"(?:^|\s)(?:w|hu)[\W_0-9]*[e3][\W_0-9]*[bv][\W_0-9]*[o0][\W_0-9]*n(?:a|es|azo|aza)?(?:\s|$)"), "Jerga ofensiva evadida (w*bon)", "medium", "obfuscated_profanity"),
]

URL_PATTERN = re.compile(
    r"(https?://\S+|www\.\S+|bit\.ly/\S+|tinyurl\.com/\S+|t\.me/\S+|wa\.me/\S+|discord\.gg/\S+|\b\S+\.(?:xyz|tk|ru|click|top|gq)\b)",
    re.IGNORECASE,
)

# Ventana deslizante por (canal, usuario) para control de flood/spam
user_msg_times = {}
FLOOD_WINDOW_SEC = 5.0
FLOOD_MAX_MSGS = 4


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def strip_accents(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch))


def collapse_repeats(word: str) -> str:
    """Colapsa letras repetidas exageradamente: 'miiiieeerrrdaa' -> 'mierda'."""
    return re.sub(r"(.)\1{1,}", r"\1", word)


def normalize_token(raw_token: str) -> str:
    clean = strip_accents(raw_token.lower()).translate(LEET_TABLE)
    clean = re.sub(r"[^a-z]", "", clean)
    return clean


def evaluate_message(text: str, channel: str, user: str):
    """Retorna (es_malicioso, motivo, severidad, regla)."""
    now = time.time()
    key = (channel, user)
    q = user_msg_times.setdefault(key, deque())
    while q and (now - q[0]) > FLOOD_WINDOW_SEC:
        q.popleft()
    q.append(now)
    if len(q) > FLOOD_MAX_MSGS:
        return True, "Flood / envio masivo de mensajes", "medium", "rate_limit_flood"

    raw_lower = strip_accents(text.lower())

    # 1. Enlaces sospechosos / phishing
    if URL_PATTERN.search(raw_lower):
        return True, "Enlace sospechoso o posible phishing", "high", "malicious_url"

    # 2. Frases toxicas / amenazas / estafas
    leet_sentence = raw_lower.translate(LEET_TABLE)
    for pattern, reason, sev, rule in PHRASE_PATTERNS:
        if pattern.search(leet_sentence):
            return True, reason, sev, rule

    # 3. Evasiones con simbolos intercalados (p*ta, m*erda, c.t.m, h.d.p)
    for pattern, reason, sev, rule in OBFUSCATED_PATTERNS:
        if pattern.search(raw_lower):
            return True, reason, sev, rule

    # 4. Evaluacion token por token (normalizado + leetspeak + letras repetidas)
    raw_tokens = re.findall(r"[^\s]+", text)
    for rt in raw_tokens:
        norm = normalize_token(rt)
        if not norm:
            continue
        collapsed = collapse_repeats(norm)
        for candidate in (norm, collapsed):
            if candidate in THREAT_WORDS:
                return True, f"Amenaza o incitacion a violencia ({candidate})", "high", "threat_lexicon"
            if candidate in PROFANITY_WORDS:
                return True, f"Lenguaje ofensivo / no apto ({candidate})", "medium", "profanity_lexicon"

    # 5. Spam de letras separadas por espacios (ej. "p u t a" o "c t m")
    single_chars = [normalize_token(t) for t in raw_tokens if len(normalize_token(t)) == 1]
    if len(single_chars) >= 3 and len(single_chars) == len(raw_tokens):
        joined = "".join(single_chars)
        if joined in THREAT_WORDS or joined in PROFANITY_WORDS:
            return True, f"Evasion espaciada detectada ({joined})", "high", "spaced_evasion"

    # 6. Spam en mayusculas (>80% en textos >= 12 letras)
    letters = [c for c in text if c.isalpha()]
    if len(letters) >= 12 and (sum(1 for c in letters if c.isupper()) / len(letters)) > 0.80:
        return True, "Spam en mayusculas", "low", "caps_spam"

    # 7. Repeticion extrema de un mismo simbolo o letra (excepto risas 'jaja')
    if re.search(r"(.)\1{7,}", raw_lower) and not re.search(r"(ja){3,}", raw_lower):
        return True, "Spam de caracteres repetidos", "low", "repeat_spam"

    return False, "ok", "none", "clean"


clean_buffer = []
malicious_buffer = []
sessions_buffer = []
buffer_lock = threading.Lock()


def put_jsonl_hdfs(records: list, hdfs_dir: str, prefix: str, ts_tag: str) -> None:
    if not records:
        return
    tmp = f"/tmp/{prefix}_{ts_tag}.jsonl"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            for item in records:
                f.write(json.dumps(item, ensure_ascii=False) + "\n")
        subprocess.run(
            ["hdfs", "dfs", "-put", "-f", tmp, f"{hdfs_dir}/{prefix}_{ts_tag}.jsonl"],
            check=False,
        )
        print(f"[HDFS] Guardados {len(records)} registros en {hdfs_dir}", flush=True)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def flush_to_hdfs() -> None:
    """Cada 10 segundos guarda micro-lotes JSONL en HDFS distribuido."""
    for d in (HDFS_CHAT_CLEAN, HDFS_CHAT_MALICIOUS, HDFS_STREAM_SESSIONS):
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", d], check=False)

    while True:
        time.sleep(10)
        with buffer_lock:
            c_batch = list(clean_buffer)
            m_batch = list(malicious_buffer)
            s_batch = list(sessions_buffer)
            clean_buffer.clear()
            malicious_buffer.clear()
            sessions_buffer.clear()

        ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        put_jsonl_hdfs(c_batch, HDFS_CHAT_CLEAN, "chat_clean", ts_tag)
        put_jsonl_hdfs(m_batch, HDFS_CHAT_MALICIOUS, "chat_malicioso", ts_tag)
        put_jsonl_hdfs(s_batch, HDFS_STREAM_SESSIONS, "stream_sessions", ts_tag)


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    consumer = KafkaConsumer(
        "chat-raw",
        "stream-events",
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        group_id="chat-moderation-v2-group",
    )

    threading.Thread(target=flush_to_hdfs, daemon=True).start()
    print("[Worker Chat V2] Escuchando 'chat-raw' y 'stream-events'...", flush=True)

    for msg in consumer:
        data = msg.value
        if not isinstance(data, dict):
            continue

        if msg.topic == "stream-events":
            with buffer_lock:
                sessions_buffer.append(data)
            print(
                f"[STREAM EVENT] {data.get('event_type')} canal={data.get('channel')} streamer={data.get('streamer')}",
                flush=True,
            )
            continue

        # Topico chat-raw
        channel = data.get("channel", "canal1")
        user = data.get("user", "anonimo")
        session_id = data.get("session_id")
        text = str(data.get("text", "")).strip()
        ts = data.get("ts") or time.time()
        iso_time = data.get("iso_time") or utc_iso()

        is_bad, reason, severity, rule = evaluate_message(text, channel, user)

        if is_bad:
            bad_record = {
                "session_id": session_id,
                "channel": channel,
                "user": user,
                "text": text,
                "blocked_reason": reason,
                "severity": severity,
                "matched_rule": rule,
                "ts": ts,
                "iso_time": iso_time,
            }
            with buffer_lock:
                malicious_buffer.append(bad_record)

            print(f"[BLOQUEADO][{severity}] @{user} en {channel}: '{text}' -> {reason}", flush=True)
            producer.send("chat-clean", {
                "session_id": session_id,
                "channel": channel,
                "user": "[Moderador IA]",
                "text": f"Mensaje de @{user} bloqueado ({reason}).",
                "is_moderation": True,
                "ts": time.time(),
                "iso_time": utc_iso(),
            })
        else:
            clean_record = {
                "session_id": session_id,
                "channel": channel,
                "user": user,
                "text": text,
                "is_moderation": False,
                "ts": ts,
                "iso_time": iso_time,
            }
            producer.send("chat-clean", clean_record)
            with buffer_lock:
                clean_buffer.append(clean_record)
            print(f"[OK] @{user} en {channel}: '{text}'", flush=True)


if __name__ == "__main__":
    main()
