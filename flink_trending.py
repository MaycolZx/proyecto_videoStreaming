import os
import subprocess
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
KAFKA_JAR = os.environ.get(
    "FLINK_KAFKA_JAR",
    os.path.expanduser("~/kick-peru/jars/flink-sql-connector-kafka-3.3.0-1.20.jar"),
)


def detect_hdfs_base() -> str:
    """Obtiene fs.defaultFS de Amazon EMR (ej. hdfs://ip-172-31-x-x.ec2.internal:8020)."""
    env_base = os.environ.get("HDFS_BASE", "").strip()
    if env_base:
        return env_base.rstrip("/")
    try:
        out = subprocess.check_output(
            ["hdfs", "getconf", "-confKey", "fs.defaultFS"],
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=5,
        ).strip()
        if out:
            return out.rstrip("/")
    except Exception:
        pass
    return "hdfs://localhost:8020"


def ensure_hdfs_dirs() -> None:
    """Crea las carpetas destino en HDFS si aun no existen."""
    for path in ("/kick-peru/raw/viewer_events", "/kick-peru/curated/trending_1m"):
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", path], check=False)


def main() -> None:
    hdfs_base = detect_hdfs_base()
    ensure_hdfs_dirs()

    print(f"[PyFlink] Iniciando KickPeru-Flink-Trending | Kafka={KAFKA_BROKER} | HDFS={hdfs_base}", flush=True)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    # Checkpointing cada 15s: obligatorio para que el FileSystem Sink confirme (commit) archivos en HDFS
    env.enable_checkpointing(15000)

    settings = EnvironmentSettings.in_streaming_mode()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    cfg = t_env.get_config()
    cfg.set("pipeline.name", "KickPeru-Flink-Trending-V2")
    cfg.set("table.exec.source.idle-timeout", "10 s")
    if os.path.isfile(KAFKA_JAR):
        cfg.set("pipeline.jars", f"file://{os.path.abspath(KAFKA_JAR)}")
    else:
        print(f"[PyFlink][WARN] No se encontro el conector Kafka en {KAFKA_JAR}", flush=True)

    # 1. Fuente Kafka: eventos de espectadores (viewer_join / viewer_leave)
    t_env.execute_sql(f"""
        CREATE TABLE viewer_events_src (
            event_type STRING,
            session_id STRING,
            channel STRING,
            `user` STRING,
            ts DOUBLE,
            iso_time STRING,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'viewer-events',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink-trending-v2-group',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # 2. Sink HDFS Raw: todos los eventos de espectadores (join/leave) para Spark Batch
    t_env.execute_sql(f"""
        CREATE TABLE hdfs_viewer_events_sink (
            event_type STRING,
            session_id STRING,
            channel STRING,
            `user` STRING,
            ts DOUBLE,
            iso_time STRING
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{hdfs_base}/kick-peru/raw/viewer_events',
            'format' = 'json',
            'sink.rolling-policy.rollover-interval' = '30 s',
            'sink.rolling-policy.inactivity-interval' = '15 s',
            'sink.rolling-policy.check-interval' = '10 s'
        )
    """)

    # 3. Sink Kafka: ranking de canales en ventanas Tumbling de 1 minuto -> topico trending-top
    t_env.execute_sql(f"""
        CREATE TABLE kafka_trending_top_sink (
            window_start STRING,
            window_end STRING,
            channel STRING,
            joins_1m BIGINT,
            unique_viewers_1m BIGINT,
            updated_ts BIGINT
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'trending-top',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'format' = 'json'
        )
    """)

    # 4. Sink HDFS Curated: historico de ventanas de trending 1m para reportes Spark Batch
    t_env.execute_sql(f"""
        CREATE TABLE hdfs_trending_1m_sink (
            window_start STRING,
            window_end STRING,
            channel STRING,
            joins_1m BIGINT,
            unique_viewers_1m BIGINT,
            updated_ts BIGINT
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{hdfs_base}/kick-peru/curated/trending_1m',
            'format' = 'json',
            'sink.rolling-policy.rollover-interval' = '60 s',
            'sink.rolling-policy.inactivity-interval' = '30 s',
            'sink.rolling-policy.check-interval' = '15 s'
        )
    """)

    # Vista intermedia: ventana deslizante de 1 minuto actualizada cada 15 segundos (Processing Time)
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW trending_1m_view AS
        SELECT
            DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss') AS window_start,
            DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss') AS window_end,
            channel,
            COUNT(*) AS joins_1m,
            COUNT(DISTINCT `user`) AS unique_viewers_1m,
            UNIX_TIMESTAMP() AS updated_ts
        FROM TABLE(
            HOP(TABLE viewer_events_src, DESCRIPTOR(proc_time), INTERVAL '15' SECOND, INTERVAL '1' MINUTE)
        )
        WHERE event_type = 'viewer_join' AND channel IS NOT NULL
        GROUP BY window_start, window_end, channel
    """)

    # StatementSet unificado: ejecuta los 3 sinks en un solo job Flink eficiente
    stmt_set = t_env.create_statement_set()

    stmt_set.add_insert_sql("""
        INSERT INTO hdfs_viewer_events_sink
        SELECT event_type, session_id, channel, `user`, ts, iso_time
        FROM viewer_events_src
        WHERE channel IS NOT NULL
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO kafka_trending_top_sink
        SELECT window_start, window_end, channel, joins_1m, unique_viewers_1m, updated_ts
        FROM trending_1m_view
    """)

    stmt_set.add_insert_sql("""
        INSERT INTO hdfs_trending_1m_sink
        SELECT window_start, window_end, channel, joins_1m, unique_viewers_1m, updated_ts
        FROM trending_1m_view
    """)

    print("[PyFlink] Pipeline activo: viewer-events -> (HDFS raw + Kafka trending-top + HDFS curated)", flush=True)
    result = stmt_set.execute()
    result.wait()


if __name__ == "__main__":
    main()
