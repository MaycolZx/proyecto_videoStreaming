from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

def main():
    spark = (
        SparkSession.builder
        .appName("KickPeru-SparkStreaming-Trending")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("channel", StringType(), True),
        StructField("user", StringType(), True),
        StructField("action", StringType(), True),
        StructField("ts", DoubleType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "viewer-events")
        .option("startingOffsets", "latest")
        .load()
    )

    events_df = (
        raw_df
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", current_timestamp())
    )

    # 1. Guardar todos los eventos de viewers en HDFS distribuido (usa fs.defaultFS de EMR)
    hdfs_query = (
        events_df.writeStream
        .format("json")
        .option("path", "/kick-peru/viewer_events")
        .option("checkpointLocation", "/kick-peru/checkpoints/viewer_events")
        .outputMode("append")
        .trigger(processingTime="15 seconds")
        .start()
    )

    # 2. Calcular Top Canales en ventanas de 1 minuto (Real-Time Analytics)
    trending_df = (
        events_df
        .filter(col("action") == "join")
        .groupBy(
            window(col("event_time"), "1 minute"),
            col("channel")
        )
        .agg(count("*").alias("conexiones_recientes"))
        .orderBy(col("conexiones_recientes").desc())
    )

    console_query = (
        trending_df.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
