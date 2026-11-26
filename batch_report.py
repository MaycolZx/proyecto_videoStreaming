from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col

def safe_read_json(spark, path):
    try:
        return spark.read.json(path)
    except Exception:
        return None

def main():
    spark = (
        SparkSession.builder
        .appName("KickPeru-Batch-Analytics")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    print("\n==========================================")
    print("   REPORTE BATCH - KICK-PERU (HDFS)")
    print("==========================================\n")

    # 1. Mensajes limpios por canal
    df_clean = safe_read_json(spark, "/kick-peru/chat_clean/*")
    if df_clean is not None and df_clean.count() > 0:
        print("--- 1. Mensajes aprobados por canal ---")
        df_clean.groupBy("channel").agg(count("*").alias("mensajes_ok")).show()
    else:
        print("--- 1. Sin mensajes aprobados en HDFS todavia ---")

    # 2. Mensajes maliciosos bloqueados por motivo y usuario
    df_bad = safe_read_json(spark, "/kick-peru/chat_malicioso/*")
    if df_bad is not None and df_bad.count() > 0:
        print("--- 2. Mensajes maliciosos bloqueados ---")
        df_bad.groupBy("channel", "blocked_reason").agg(count("*").alias("total_bloqueados")).show(truncate=False)
    else:
        print("--- 2. Sin mensajes maliciosos en HDFS todavia ---")

    # 3. Alertas de violencia en video
    df_alerts = safe_read_json(spark, "/kick-peru/video_alerts/*")
    if df_alerts is not None and df_alerts.count() > 0:
        print("--- 3. Alertas de violencia detectadas en video ---")
        df_alerts.select("channel", "reason").show(truncate=False)
    else:
        print("--- 3. Sin alertas de violencia en HDFS todavia ---")

    # 4. Actividad de espectadores (Top Canales)
    df_viewers = safe_read_json(spark, "/kick-peru/viewer_events/*")
    if df_viewers is not None and df_viewers.count() > 0:
        print("--- 4. Top Canales por conexiones de viewers ---")
        (
            df_viewers.filter(col("action") == "join")
            .groupBy("channel")
            .agg(count("*").alias("total_visitas"))
            .orderBy(col("total_visitas").desc())
            .show()
        )
    else:
        print("--- 4. Sin eventos de viewers en HDFS todavia ---")

    spark.stop()

if __name__ == "__main__":
    main()
