import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
METRICS_FILE = os.environ.get("METRICS_FILE", os.path.join(BASE_DIR, "metrics.json"))
METRICS_TMP_FILE = os.environ.get("METRICS_TMP_FILE", os.path.join(BASE_DIR, "metrics_tmp.json"))

HDFS_SESSIONS = "/kick-peru/raw/stream_sessions"
HDFS_VIEWERS = "/kick-peru/raw/viewer_events"
HDFS_CHAT_CLEAN = "/kick-peru/raw/chat_clean"
HDFS_CHAT_MALICIOUS = "/kick-peru/raw/chat_malicioso"
HDFS_VIDEO_ALERTS = "/kick-peru/raw/video_alerts"
HDFS_PARQUET_REPORTS = "/kick-peru/reports/batch_metrics"

SCHEMA_SESSIONS = StructType([
    StructField("event_type", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("streamer", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("started_at", DoubleType(), True),
    StructField("ended_at", DoubleType(), True),
    StructField("duration_sec", DoubleType(), True),
    StructField("ts", DoubleType(), True),
    StructField("iso_time", StringType(), True),
])

SCHEMA_VIEWERS = StructType([
    StructField("event_type", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("user", StringType(), True),
    StructField("ts", DoubleType(), True),
    StructField("iso_time", StringType(), True),
])

SCHEMA_CHAT_CLEAN = StructType([
    StructField("session_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("user", StringType(), True),
    StructField("text", StringType(), True),
    StructField("ts", DoubleType(), True),
    StructField("iso_time", StringType(), True),
])

SCHEMA_CHAT_MALICIOUS = StructType([
    StructField("session_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("user", StringType(), True),
    StructField("text", StringType(), True),
    StructField("blocked_reason", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("matched_rule", StringType(), True),
    StructField("ts", DoubleType(), True),
    StructField("iso_time", StringType(), True),
])

SCHEMA_VIDEO_ALERTS = StructType([
    StructField("event_type", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("streamer", StringType(), True),
    StructField("detector", StringType(), True),
    StructField("category", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("confidence", DoubleType(), True),
    StructField("objects", ArrayType(StringType()), True),
    StructField("action_taken", StringType(), True),
    StructField("ts", DoubleType(), True),
    StructField("iso_time", StringType(), True),
])


def safe_read_json(spark: SparkSession, path: str, schema: StructType):
    """Lee archivos JSON comprometidos en HDFS ignorando archivos .inprogress y directorios vacios."""
    try:
        df = (
            spark.read.schema(schema)
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", "[!.]*")
            .json(path)
        )
        # Forzar validacion ligera
        _ = df.take(1)
        return df
    except Exception:
        return spark.createDataFrame([], schema)


def write_metrics_atomically(payload: dict) -> None:
    """Escribe en metrics_tmp.json y renombra atomicamente a metrics.json (POSIX os.replace)."""
    os.makedirs(os.path.dirname(os.path.abspath(METRICS_FILE)), exist_ok=True)
    with open(METRICS_TMP_FILE, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(METRICS_TMP_FILE, METRICS_FILE)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("KickPeru-Batch-Analytics-V2")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    now_ts = time.time()
    df_sessions_raw = safe_read_json(spark, HDFS_SESSIONS, SCHEMA_SESSIONS).cache()
    df_viewers = safe_read_json(spark, HDFS_VIEWERS, SCHEMA_VIEWERS).cache()
    df_clean = safe_read_json(spark, HDFS_CHAT_CLEAN, SCHEMA_CHAT_CLEAN).cache()
    df_mal = safe_read_json(spark, HDFS_CHAT_MALICIOUS, SCHEMA_CHAT_MALICIOUS).cache()
    df_alerts = safe_read_json(spark, HDFS_VIDEO_ALERTS, SCHEMA_VIDEO_ALERTS).cache()

    # 1. Consolidar sesiones por session_id (inicio, fin, duracion y cortes forzados)
    df_sessions = (
        df_sessions_raw.filter(F.col("session_id").isNotNull())
        .groupBy("session_id")
        .agg(
            F.first("channel", ignorenulls=True).alias("channel"),
            F.first("streamer", ignorenulls=True).alias("streamer"),
            F.min(F.coalesce(F.col("started_at"), F.col("ts"))).alias("started_at"),
            F.max("ended_at").alias("ended_at"),
            F.max("duration_sec").alias("reported_duration"),
            F.max(F.when(F.col("event_type") == "stream_forced_stop", F.lit(1)).otherwise(F.lit(0))).alias("was_forced_stop"),
        )
        .withColumn(
            "duration_sec",
            F.when(F.col("reported_duration") > 0, F.col("reported_duration"))
            .when(F.col("ended_at").isNotNull(), F.greatest(F.lit(0.0), F.col("ended_at") - F.col("started_at")))
            .otherwise(F.greatest(F.lit(0.0), F.lit(now_ts) - F.col("started_at"))),
        )
        .cache()
    )

    # 2. Calcular pico y promedio de espectadores concurrentes por session_id usando ventanas Spark SQL
    df_v_clean = df_viewers.filter(
        F.col("session_id").isNotNull() & F.col("event_type").isin("viewer_join", "viewer_leave")
    )
    w_conc = Window.partitionBy("session_id").orderBy(F.col("ts").asc_nulls_last())
    df_session_viewers = (
        df_v_clean.withColumn(
            "delta",
            F.when(F.col("event_type") == "viewer_join", F.lit(1)).otherwise(F.lit(-1)),
        )
        .withColumn("concurrent", F.greatest(F.lit(0), F.sum("delta").over(w_conc)))
        .groupBy("session_id")
        .agg(
            F.max("concurrent").alias("peak_viewers"),
            F.round(F.avg(F.when(F.col("concurrent") > 0, F.col("concurrent"))), 2).alias("avg_concurrent"),
            F.countDistinct(F.when(F.col("event_type") == "viewer_join", F.col("user"))).alias("unique_session_viewers"),
        )
    )

    # 3. Metricas por Streamer (tiempo total, sesiones, promedio/pico viewers, cortes por peligro)
    df_streamers_full = (
        df_sessions.join(df_session_viewers, on="session_id", how="left")
        .fillna({"peak_viewers": 0, "avg_concurrent": 0.0, "unique_session_viewers": 0})
        .groupBy("streamer")
        .agg(
            F.count("*").alias("total_sessions"),
            F.round(F.sum("duration_sec") / 60.0, 2).alias("total_minutes"),
            F.round(F.avg("avg_concurrent"), 2).alias("avg_viewers_per_stream"),
            F.max("peak_viewers").alias("peak_viewers"),
            F.sum("was_forced_stop").alias("forced_stops"),
        )
        .orderBy(F.col("total_minutes").desc())
    )

    # 4. Ranking historico de canales (visitas, viewers unicos, chat limpio/bloqueado, alertas)
    base_channels = spark.createDataFrame([(f"canal{i}",) for i in range(1, 11)], ["channel"])
    ch_viewers = (
        df_viewers.filter(F.col("event_type") == "viewer_join")
        .groupBy("channel")
        .agg(
            F.count("*").alias("total_joins"),
            F.countDistinct("user").alias("unique_viewers"),
        )
    )
    ch_clean = df_clean.groupBy("channel").agg(F.count("*").alias("chat_clean"))
    ch_blocked = df_mal.groupBy("channel").agg(F.count("*").alias("chat_blocked"))
    ch_alerts = df_alerts.groupBy("channel").agg(F.count("*").alias("video_alerts"))

    df_channels_ranking = (
        base_channels
        .join(ch_viewers, "channel", "left")
        .join(ch_clean, "channel", "left")
        .join(ch_blocked, "channel", "left")
        .join(ch_alerts, "channel", "left")
        .fillna(0)
        .orderBy(F.col("total_joins").desc(), F.col("chat_clean").desc())
    )

    # 5. Usuarios mas toxicos
    w_user_last = Window.partitionBy("user").orderBy(F.col("ts").desc_nulls_last())
    df_last_reason = (
        df_mal.withColumn("rn", F.row_number().over(w_user_last))
        .filter(F.col("rn") == 1)
        .select("user", F.col("blocked_reason").alias("last_reason"))
    )
    df_toxic = (
        df_mal.filter(F.col("user").isNotNull())
        .groupBy("user")
        .agg(
            F.count("*").alias("blocked_count"),
            F.sum(F.when(F.col("severity") == "high", F.lit(1)).otherwise(F.lit(0))).alias("high_severity_count"),
        )
        .join(df_last_reason, "user", "left")
        .orderBy(F.col("blocked_count").desc())
        .limit(20)
    )

    # 6. Alertas recientes de violencia / peligro en video
    df_alerts_recent = (
        df_alerts.orderBy(F.col("ts").desc_nulls_last())
        .select("channel", "streamer", "category", "detector", "reason", "confidence", "iso_time", "ts")
        .limit(30)
    )

    # Guardar tablas curadas en Parquet en HDFS para analitica/BI futura
    try:
        df_streamers_full.write.mode("overwrite").parquet(f"{HDFS_PARQUET_REPORTS}/streamers_summary")
        df_channels_ranking.write.mode("overwrite").parquet(f"{HDFS_PARQUET_REPORTS}/channels_ranking")
    except Exception as exc:
        print(f"[Batch][WARN] No se pudo guardar Parquet en HDFS: {exc}", flush=True)

    # Recolectar resultados compactos al driver y escribir metrics.json atomicamente
    summary = {
        "total_sessions": int(df_sessions.count()),
        "total_viewer_joins": int(df_viewers.filter(F.col("event_type") == "viewer_join").count()),
        "total_chat_clean": int(df_clean.count()),
        "total_chat_malicious": int(df_mal.count()),
        "total_video_alerts": int(df_alerts.count()),
    }

    metrics_payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "engine": f"Apache Spark {spark.version} ({spark.sparkContext.master})",
        "summary": summary,
        "streamers": [row.asDict() for row in df_streamers_full.collect()],
        "channels_ranking": [row.asDict() for row in df_channels_ranking.collect()],
        "toxic_users": [row.asDict() for row in df_toxic.collect()],
        "video_alerts_recent": [row.asDict() for row in df_alerts_recent.collect()],
    }

    write_metrics_atomically(metrics_payload)
    print(f"[Batch V2] metrics.json actualizado atomicamente -> {METRICS_FILE}", flush=True)
    print(f"[Batch V2] Resumen: {json.dumps(summary)}", flush=True)

    spark.stop()


if __name__ == "__main__":
    main()
