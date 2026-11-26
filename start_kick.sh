#!/bin/bash
set -e
mkdir -p ~/kick-peru && cd ~/kick-peru

if [ "${SKIP_S3_SYNC:-0}" != "1" ]; then
  echo "=== 1. Sincronizando codigo desde s3://finalbig/codigos ==="
  aws s3 sync s3://finalbig/codigos ~/kick-peru/
fi

echo "=== 2. Instalando dependencias Python (PyTorch CPU sin cache) ==="
pip3 install --no-cache-dir -q fastapi uvicorn websockets kafka-python-ng httpx
pip3 install --no-cache-dir -q torch torchvision --index-url https://download.pytorch.org/whl/cpu
pip3 install --no-cache-dir -q opencv-python-headless ultralytics

echo "=== 3. Descargando y levantando MediaMTX ==="
if [ ! -f mediamtx ]; then
  wget -q https://github.com/bluenviron/mediamtx/releases/download/v1.9.3/mediamtx_v1.9.3_linux_amd64.tar.gz
  tar -xzf mediamtx_v1.9.3_linux_amd64.tar.gz
fi
if [ -f mediamtx.yml ]; then
  PUBLIC_IP=$(curl -s --max-time 5 http://checkip.amazonaws.com || true)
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

echo "=== 4. Descargando y levantando Kafka ==="
if [ ! -d kafka_2.13-3.8.0 ]; then
  wget -q https://archive.apache.org/dist/kafka/3.8.0/kafka_2.13-3.8.0.tgz
  tar -xzf kafka_2.13-3.8.0.tgz
fi
cd kafka_2.13-3.8.0
if [ ! -d /tmp/kraft-combined-logs ]; then
  KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
  bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties
fi
pkill -f kafka.Kafka || true
nohup bin/kafka-server-start.sh config/kraft/server.properties > ~/kick-peru/kafka.log 2>&1 < /dev/null &
sleep 6

echo "=== 5. Creando topicos de Kafka ==="
for t in chat-raw chat-clean video-frames viewer-events alerts; do
  bin/kafka-topics.sh --create --if-not-exists --topic $t --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1
done

echo "=== 6. Levantando Web App (puerto 8000) ==="
cd ~/kick-peru
pkill -f '^python3 -m uvicorn' || true
nohup python3 -m uvicorn app:app --host 0.0.0.0 --port 8000 > web.log 2>&1 < /dev/null &

echo "=== 7. Levantando Worker de Chat Malicioso + HDFS ==="
pkill -f worker_chat.py || true
nohup python3 -u worker_chat.py > chat_worker.log 2>&1 < /dev/null &

echo "=== 8. Levantando Productor de Frames y Worker de Violencia (YOLOv8) ==="
pkill -f frame_producer.py || true
nohup python3 -u frame_producer.py > frame_producer.log 2>&1 < /dev/null &
pkill -f worker_video.py || true
nohup python3 -u worker_video.py > video_worker.log 2>&1 < /dev/null &

echo "=== 9. Levantando Spark Streaming (Viewers & Trending) ==="
pkill -f spark_trending.py || true
nohup spark-submit --master local[*] --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 ~/kick-peru/spark_trending.py > spark_trending.log 2>&1 < /dev/null &

echo "=== 10. Levantando Tunel HTTPS temporal (cloudflared) ==="
if [ ! -f cloudflared ]; then
  curl -sL https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -o cloudflared
  chmod +x cloudflared
fi
pkill -x cloudflared || true
nohup ./cloudflared tunnel --url http://localhost:8000 > tunnel.log 2>&1 < /dev/null &
sleep 5
grep -o 'https://[a-zA-Z0-9.-]*\.trycloudflare\.com' ~/kick-peru/tunnel.log | head -n 1 || true

echo "=== TODO LISTO ==="
