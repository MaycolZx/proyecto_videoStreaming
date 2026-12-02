#!/bin/bash
set -e
mkdir -p ~/kick-peru/jars && cd ~/kick-peru

if [ "${SKIP_S3_SYNC:-0}" != "1" ]; then
  echo "=== 1. Sincronizando codigo V2 desde s3://finalbig/codigos ==="
  aws s3 sync s3://finalbig/codigos ~/kick-peru/
fi

echo "=== 2. Instalando dependencias Python (PyTorch CPU + CLIP + PyFlink sin cache) ==="
pip3 install --no-cache-dir -q fastapi uvicorn websockets kafka-python-ng httpx pillow
pip3 install --no-cache-dir -q torch torchvision --index-url https://download.pytorch.org/whl/cpu
pip3 install --no-cache-dir -q opencv-python-headless ultralytics transformers
pip3 install --no-cache-dir -q "apache-flink==1.20.0"

echo "=== 3. Preparando conector Kafka para Apache Flink 1.20 ==="
FLINK_KAFKA_JAR=~/kick-peru/jars/flink-sql-connector-kafka-3.3.0-1.20.jar
if [ ! -f "$FLINK_KAFKA_JAR" ]; then
  curl -sL "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar" -o "$FLINK_KAFKA_JAR"
fi

echo "=== 4. Creando estructura de carpetas V2 en HDFS ==="
hdfs dfs -mkdir -p \
  /kick-peru/raw/stream_sessions \
  /kick-peru/raw/viewer_events \
  /kick-peru/raw/chat_clean \
  /kick-peru/raw/chat_malicioso \
  /kick-peru/raw/video_alerts \
  /kick-peru/curated/trending_1m \
  /kick-peru/reports/batch_metrics || true

echo "=== 5. Descargando y levantando MediaMTX (WebRTC + RTMP + API v3 local) ==="
if [ ! -f mediamtx ]; then
  wget -q https://github.com/bluenviron/mediamtx/releases/download/v1.9.3/mediamtx_v1.9.3_linux_amd64.tar.gz
  tar -xzf mediamtx_v1.9.3_linux_amd64.tar.gz
fi
if [ -f mediamtx.yml ]; then
  PUBLIC_IP=$(curl -s --max-time 5 http://checkip.amazonaws.com || true)
  sed -i 's/^api:.*/api: yes/' mediamtx.yml
  sed -i 's/^apiAddress:.*/apiAddress: 127.0.0.1:9997/' mediamtx.yml
  sed -i 's/^webrtcAddress:.*/webrtcAddress: 127.0.0.1:8891/' mediamtx.yml
  sed -i 's/^webrtcLocalUDPAddress:.*/webrtcLocalUDPAddress: :8889/' mediamtx.yml
  sed -i 's/^webrtcLocalTCPAddress:.*/webrtcLocalTCPAddress: :8889/' mediamtx.yml
  sed -i 's/^webrtcIPsFromInterfaces:.*/webrtcIPsFromInterfaces: no/' mediamtx.yml
  if [ -n "$PUBLIC_IP" ]; then
    sed -i "s/^webrtcAdditionalHosts:.*/webrtcAdditionalHosts: [$PUBLIC_IP]/" mediamtx.yml
  fi
fi
pkill -x mediamtx || true
nohup ./mediamtx > mediamtx.log 2>&1 < /dev/null &

echo "=== 6. Descargando y levantando Apache Kafka 3.8 (KRaft) ==="
if [ ! -d kafka_2.13-3.8.0 ]; then
  wget -q https://archive.apache.org/dist/kafka/3.8.0/kafka_2.13-3.8.0.tgz
  tar -xzf kafka_2.13-3.8.0.tgz
fi
cd kafka_2.13-3.8.0
if [ ! -d /tmp/kraft-combined-logs ]; then
  KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
  bin/kafka-storage.sh format -t "$KAFKA_CLUSTER_ID" -c config/kraft/server.properties
fi
pkill -f kafka.Kafka || true
nohup bin/kafka-server-start.sh config/kraft/server.properties > ~/kick-peru/kafka.log 2>&1 < /dev/null &
sleep 7

echo "=== 7. Creando los 7 topicos V2 de Kafka ==="
for t in stream-events viewer-events trending-top chat-raw chat-clean video-frames alerts; do
  bin/kafka-topics.sh --create --if-not-exists --topic "$t" --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1
done

cd ~/kick-peru
chmod +x batch_loop.sh start_kick.sh

echo "=== 8. Deteniendo Spark Streaming antiguo (reemplazado por Flink) ==="
pkill -f spark_trending.py || true

echo "=== 9. Levantando Web App FastAPI V2 (puerto 8000) ==="
pkill -f '^python3 -m uvicorn' || true
nohup python3 -m uvicorn app:app --host 0.0.0.0 --port 8000 > web.log 2>&1 < /dev/null &

echo "=== 10. Levantando Worker de Chat Malicioso + Sesiones HDFS ==="
pkill -f worker_chat.py || true
nohup python3 -u worker_chat.py > chat_worker.log 2>&1 < /dev/null &

echo "=== 11. Levantando Productor de Frames y Worker de Violencia (YOLOv8n + CLIP CPU) ==="
pkill -f frame_producer.py || true
nohup python3 -u frame_producer.py > frame_producer.log 2>&1 < /dev/null &
pkill -f worker_video.py || true
nohup python3 -u worker_video.py > video_worker.log 2>&1 < /dev/null &

echo "=== 12. Levantando Apache Flink Streaming (PyFlink: flink_trending.py) ==="
pkill -f flink_trending.py || true
FLINK_JAVA_HOME="/usr/lib/jvm/jre-17"
if [ ! -d "$FLINK_JAVA_HOME" ]; then
  FLINK_JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(which java)")")")"
fi
export HADOOP_CONF_DIR="/etc/hadoop/conf"
export HADOOP_CLASSPATH="$(hadoop classpath 2>/dev/null || true)"
nohup env JAVA_HOME="$FLINK_JAVA_HOME" PATH="$FLINK_JAVA_HOME/bin:$PATH" \
  HADOOP_CONF_DIR="$HADOOP_CONF_DIR" HADOOP_CLASSPATH="$HADOOP_CLASSPATH" \
  FLINK_KAFKA_JAR="$FLINK_KAFKA_JAR" \
  python3 -u ~/kick-peru/flink_trending.py > flink_trending.log 2>&1 < /dev/null &

echo "=== 13. Levantando Bucle Automatico Spark Batch sobre YARN (sleep 120s + flock) ==="
pkill -f batch_loop.sh || true
nohup bash ~/kick-peru/batch_loop.sh > batch_loop.log 2>&1 < /dev/null &

echo "=== 14. Levantando Tunel HTTPS temporal (cloudflared con reintentos) ==="
if [ ! -f cloudflared ]; then
  curl -sL https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -o cloudflared
  chmod +x cloudflared
fi
TUNNEL_URL=""
for attempt in 1 2 3; do
  pkill -x cloudflared || true
  nohup ./cloudflared tunnel --url http://localhost:8000 > tunnel.log 2>&1 < /dev/null &
  sleep 6
  TUNNEL_URL=$(grep -o 'https://[a-zA-Z0-9.-]*\.trycloudflare\.com' ~/kick-peru/tunnel.log | head -n 1 || true)
  if [ -n "$TUNNEL_URL" ]; then
    echo "URL PUBLICA HTTPS: $TUNNEL_URL"
    break
  fi
  echo "[WARN] Intento $attempt de cloudflared sin URL (posible 429), reintentando en 5s..."
  sleep 5
done

echo "=== TODO LISTO (KICK-PERU V2) ==="
