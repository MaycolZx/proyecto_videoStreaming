#!/bin/bash
# Script de evidencias tecnicas para Kick-Peru V2 (AWS EMR: YARN, HDFS, Spark, Flink, Kafka, IA, MediaMTX)

BASE_DIR="${KICK_DIR:-$HOME/kick-peru}"
if [ -d "$BASE_DIR/kafka_2.13-3.8.0/bin" ]; then
  KAFKA_BIN="$BASE_DIR/kafka_2.13-3.8.0/bin"
else
  KAFKA_BIN="$(dirname "$(find "$HOME" /opt /usr -name "kafka-topics.sh" 2>/dev/null | head -n 1)" 2>/dev/null)"
fi

echo "============================================================"
echo "   EVIDENCIA TECNICA - KICK-PERU V2 (AWS EMR)"
echo "   Fecha UTC: $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
echo "   Host: $(hostname) | IP Publica: $(curl -s --max-time 3 http://checkip.amazonaws.com || echo N/A)"
echo "============================================================"

echo ""
echo "============================================================"
echo "1. NODOS WORKER DEL CLUSTER (YARN y HDFS)"
echo "============================================================"
yarn node -list -all 2>/dev/null
echo ""
hdfs dfsadmin -report 2>/dev/null | head -n 35

echo ""
echo "============================================================"
echo "2. APACHE SPARK EN YARN (JOBS RUNNING / FINISHED)"
echo "============================================================"
yarn application -list -appStates RUNNING,FINISHED 2>/dev/null

echo ""
echo "============================================================"
echo "3. APACHE FLINK (PYFLINK STREAMING + TOPICO trending-top)"
echo "============================================================"
echo "--- Proceso PyFlink activo ---"
pgrep -af "flink_trending.py" || echo "PyFlink no esta corriendo"
echo ""
echo "--- Log de PyFlink ($BASE_DIR/flink_trending.log) ---"
tail -n 15 "$BASE_DIR/flink_trending.log" 2>/dev/null || echo "Sin flink_trending.log"
echo ""
echo "--- Flink CLI / Web UI (si hay sesion standalone) ---"
timeout 5 flink list 2>/dev/null | grep -vE "HBASE_CONF_DIR|hadoop classpath|SLF4J" || echo "(PyFlink corre en modo embebido local sin JobManager standalone en 8081)"
curl -s --max-time 2 http://localhost:8081/overview | python3 -m json.tool 2>/dev/null || true
echo ""
echo "--- Muestra de ventanas 1m emitidas por Flink en HDFS (/kick-peru/curated/trending_1m) ---"
hdfs dfs -cat /kick-peru/curated/trending_1m/part-* 2>/dev/null | tail -n 10 || echo "Aun sin ventanas cerradas en trending_1m"

echo ""
echo "============================================================"
echo "4. APACHE KAFKA (TOPICOS, PARTICIONES Y CONSUMER GROUPS)"
echo "============================================================"
if [ -n "$KAFKA_BIN" ] && [ -x "$KAFKA_BIN/kafka-topics.sh" ]; then
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server localhost:9092 --describe
  echo ""
  "$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server localhost:9092 --describe --all-groups
else
  echo "No se encontro kafka-topics.sh."
fi

echo ""
echo "============================================================"
echo "5. PROCESOS ACTIVOS (WORKERS IA, CHAT, MEDIAMTX, FLINK, BATCH)"
echo "============================================================"
ps -ef | grep -E "mediamtx|uvicorn|frame_producer|worker_video|worker_chat|flink_trending|batch_loop|kafka\.Kafka|cloudflared" | grep -v grep | sed 's/-cp [^ ]* /-cp ... /'

echo ""
echo "--- URL Publica HTTPS (Cloudflare Tunnel) ---"
grep -o 'https://[a-zA-Z0-9.-]*\.trycloudflare\.com' "$BASE_DIR/tunnel.log" 2>/dev/null | head -n 1 || echo "Sin tunnel.log"

echo ""
echo "--- Ultimas 15 lineas de video_worker.log (YOLOv8n + CLIP CPU) ---"
tail -n 15 "$BASE_DIR/video_worker.log" 2>/dev/null || echo "Sin video_worker.log"

echo ""
echo "--- Ultimas 15 lineas de chat_worker.log (Moderacion + Sesiones) ---"
tail -n 15 "$BASE_DIR/chat_worker.log" 2>/dev/null || echo "Sin chat_worker.log"

echo ""
echo "--- Ultimas 10 lineas de frame_producer.log (Captura RTSP/HLS) ---"
tail -n 10 "$BASE_DIR/frame_producer.log" 2>/dev/null || echo "Sin frame_producer.log"

echo ""
echo "--- Ultimas 10 lineas de batch_loop.log (Spark Batch sobre YARN) ---"
tail -n 10 "$BASE_DIR/batch_loop.log" 2>/dev/null || echo "Sin batch_loop.log"

echo ""
echo "============================================================"
echo "6. ALMACENAMIENTO DISTRIBUIDO EN HDFS (/kick-peru/)"
echo "============================================================"
echo "--- Uso de espacio por capa ---"
hdfs dfs -du -h /kick-peru/raw /kick-peru/curated /kick-peru/reports 2>/dev/null
echo ""
echo "--- Arbol de archivos en HDFS (primeras 40 lineas) ---"
hdfs dfs -ls -h -R /kick-peru/ 2>/dev/null | head -n 40

echo ""
echo "--- Muestra de stream_sessions en HDFS (/kick-peru/raw/stream_sessions) ---"
hdfs dfs -cat /kick-peru/raw/stream_sessions/* 2>/dev/null | tail -n 5 || echo "Sin sesiones aun"

echo ""
echo "--- Muestra de viewer_events escritos por Flink (/kick-peru/raw/viewer_events) ---"
hdfs dfs -cat /kick-peru/raw/viewer_events/part-* 2>/dev/null | tail -n 5 || echo "Sin viewer_events aun"

echo ""
echo "--- Muestra de video_alerts en HDFS (/kick-peru/raw/video_alerts) ---"
hdfs dfs -cat /kick-peru/raw/video_alerts/* 2>/dev/null | tail -n 5 || echo "Sin alertas de video aun"

echo ""
echo "--- Muestra de chat_malicioso en HDFS (/kick-peru/raw/chat_malicioso) ---"
hdfs dfs -cat /kick-peru/raw/chat_malicioso/* 2>/dev/null | tail -n 5 || echo "Sin chat malicioso aun"

echo ""
echo "============================================================"
echo "7. METRICAS CONSOLIDADAS (Spark Batch YARN -> metrics.json)"
echo "============================================================"
if [ -f "$BASE_DIR/metrics.json" ]; then
  python3 -c '
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as f:
    d = json.load(f)
print("Generado:", d.get("generated_at"), "| Motor:", d.get("engine"))
print("Resumen:", json.dumps(d.get("summary", {}), ensure_ascii=False))
print("Top 5 Streamers:", json.dumps(d.get("streamers", [])[:5], ensure_ascii=False))
print("Top 5 Canales:", json.dumps(d.get("channels_ranking", [])[:5], ensure_ascii=False))
print("Top 5 Toxicos:", json.dumps(d.get("toxic_users", [])[:5], ensure_ascii=False))
print("Alertas Video recientes:", json.dumps(d.get("video_alerts_recent", [])[:5], ensure_ascii=False))
' "$BASE_DIR/metrics.json"
else
  echo "Aun no existe $BASE_DIR/metrics.json"
fi
echo "============================================================"
