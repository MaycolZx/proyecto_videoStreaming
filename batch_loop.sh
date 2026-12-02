#!/bin/bash
# Bucle seguro para ejecutar Spark Batch sobre YARN sin solapamiento (comparte flock con app.py)
LOCK_FILE="${BATCH_LOCK_FILE:-/tmp/kick_batch.lock}"
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SLEEP_SEC="${BATCH_SLEEP_SECONDS:-120}"

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-/usr/bin/python3}"

echo "[Batch Loop] Iniciado (YARN + flock=$LOCK_FILE, descanso=${SLEEP_SEC}s)"

# Esperar unos segundos iniciales para que HDFS y los workers terminen de levantar
sleep 20

while true; do
  echo "[Batch Loop] $(date -u '+%Y-%m-%d %H:%M:%S UTC') -> Solicitando lock para Spark Batch (YARN)..."
  flock -n "$LOCK_FILE" spark-submit \
    --master yarn \
    --deploy-mode client \
    --driver-memory 1g \
    --executor-memory 1g \
    --num-executors 2 \
    "$BASE_DIR/batch_report.py"
  RC=$?
  if [ "$RC" -eq 0 ]; then
    echo "[Batch Loop] $(date -u '+%Y-%m-%d %H:%M:%S UTC') -> Spark Batch completado OK."
  else
    echo "[Batch Loop] $(date -u '+%Y-%m-%d %H:%M:%S UTC') -> Omitido (lock ocupado) o fallo (rc=$RC)."
  fi
  echo "[Batch Loop] Descansando ${SLEEP_SEC}s antes de la siguiente ejecucion..."
  sleep "$SLEEP_SEC"
done
