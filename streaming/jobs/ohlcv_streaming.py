import os
from typing import Dict, List

import numpy as np
import pandas as pd
import pymysql
from pyspark.sql import SparkSession, functions as F, types as T


def ensure_ansi_quotes(url: str) -> str:
    if "sessionVariables=" in url:
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}sessionVariables=sql_mode=ANSI_QUOTES"


def parse_jdbc_url(url: str) -> Dict[str, str]:
    import re

    match = re.match(r"jdbc:(?:mysql|mariadb)://([^:/]+)(?::(\d+))?/([^?]+)(?:\?(.*))?", url)
    if not match:
        raise ValueError(f"Unsupported JDBC URL: {url}")
    host, port, database, query = match.groups()
    params: Dict[str, str] = {}
    if query:
        for part in query.split("&"):
            if "=" in part:
                key, value = part.split("=", 1)
                params[key] = value
    params.setdefault("user", os.getenv("MARIADB_USER", "cryptouser"))
    params.setdefault("password", os.getenv("MARIADB_PASSWORD", "cryptopass"))
    return {
        "host": host,
        "port": int(port or 3306),
        "database": database,
        "user": params["user"],
        "password": params["password"],
    }


KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
RAW_TOPIC = os.getenv("TICKS_TOPIC", "ticks_raw")
CANDLES_TOPIC_PREFIX = os.getenv("CANDLES_TOPIC_PREFIX", "candles")
FEATURES_TOPIC = os.getenv("FEATURES_TOPIC", "features")

MARIADB_URL = ensure_ansi_quotes(
    os.getenv(
        "MARIADB_URL",
        "jdbc:mysql://mariadb:3306/cryptovizz?user=cryptouser&password=cryptopass",
    )
)
DB_CONFIG = parse_jdbc_url(MARIADB_URL)

CHECKPOINT_ROOT = os.getenv("CHECKPOINT", "/tmp/ckp/ohlcv_streaming")
CANDLES_CHECKPOINTS = {
    "1s": os.path.join(CHECKPOINT_ROOT, "candles_1s"),
    "1m": os.path.join(CHECKPOINT_ROOT, "candles_1m"),
    "1h": os.path.join(CHECKPOINT_ROOT, "candles_1h"),
    "1d": os.path.join(CHECKPOINT_ROOT, "candles_1d"),
}
RAW_CHECKPOINT = os.environ.get("RAW_CHECKPOINT", os.path.join(CHECKPOINT_ROOT, "ticks_raw"))

S3A_ENDPOINT = os.environ.get("S3A_ENDPOINT")
S3A_ACCESS_KEY = os.environ.get("S3A_ACCESS_KEY")
S3A_SECRET_KEY = os.environ.get("S3A_SECRET_KEY")
S3A_BUCKET = os.environ.get("S3A_BUCKET")
S3_BASE_PATH = f"s3a://{S3A_BUCKET}" if S3A_BUCKET else None
CANDLES_LAKE_BASE = f"{S3_BASE_PATH}/candles" if S3_BASE_PATH else None
FEATURES_LAKE_PATH = f"{S3_BASE_PATH}/features" if S3_BASE_PATH else None

RAW_LAKE_PATH = os.environ.get("RAW_LAKE_PATH") or (f"{S3_BASE_PATH}/ticks_raw" if S3_BASE_PATH else None)
FEATURE_TIMEFRAMES = {tf.strip() for tf in os.getenv("FEATURE_TIMEFRAMES", "1m").split(",") if tf.strip()}

for path in [CHECKPOINT_ROOT, *CANDLES_CHECKPOINTS.values(), RAW_CHECKPOINT]:
    os.makedirs(path, exist_ok=True)


spark = SparkSession.builder.appName("ohlcv_streaming").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

if S3A_ENDPOINT:
    hconf = spark._jsc.hadoopConfiguration()
    hconf.set("fs.s3a.endpoint", S3A_ENDPOINT)
    hconf.set("fs.s3a.path.style.access", "true")
    hconf.set("fs.s3a.connection.ssl.enabled", "false")
    if S3A_ACCESS_KEY:
        hconf.set("fs.s3a.access.key", S3A_ACCESS_KEY)
    if S3A_SECRET_KEY:
        hconf.set("fs.s3a.secret.key", S3A_SECRET_KEY)


schema = T.StructType(
    [
        T.StructField("ts_ms", T.LongType()),
        T.StructField("exchange", T.StringType()),
        T.StructField("symbol", T.StringType()),
        T.StructField("price", T.DoubleType()),
        T.StructField("volume", T.DoubleType()),
    ]
)


def base_stream():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", RAW_TOPIC)
        .option("startingOffsets", "latest")
        .load()
        .selectExpr("CAST(value AS STRING) AS json")
        .select(F.from_json("json", schema).alias("j"))
        .select("j.*")
        .withColumn("ts", F.to_timestamp(F.from_unixtime(F.col("ts_ms") / 1000)))
        .withWatermark("ts", "30 seconds")
        .filter(F.col("symbol").isNotNull())
    )


def build_ohlc(source_df, window_size: str, tf_label: str):
    return (
        source_df
        .groupBy("symbol", F.window("ts", window_size))
        .agg(
            F.first("price", ignorenulls=True).alias("o"),
            F.max("price").alias("h"),
            F.min("price").alias("l"),
            F.last("price", ignorenulls=True).alias("c"),
            F.sum("volume").alias("v"),
        )
        .withColumn("ts", F.col("window").getField("start"))
        .drop("window")
        .withColumn("o", F.col("o").cast(T.DecimalType(18, 8)))
        .withColumn("h", F.col("h").cast(T.DecimalType(18, 8)))
        .withColumn("l", F.col("l").cast(T.DecimalType(18, 8)))
        .withColumn("c", F.col("c").cast(T.DecimalType(18, 8)))
        .withColumn("v", F.col("v").cast(T.DecimalType(28, 8)))
        .withColumn("tf", F.lit(tf_label))
        .select("symbol", "tf", "ts", "o", "h", "l", "c", "v")
    )


FEATURES_SCHEMA = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("tf", T.StringType()),
        T.StructField("ts", T.TimestampType()),
        T.StructField("rsi_14", T.DoubleType()),
        T.StructField("ema_20", T.DoubleType()),
        T.StructField("vwap", T.DoubleType()),
    ]
)


def write_to_db(table: str, df):
    (
        df.write.format("jdbc")
        .option("driver", "org.mariadb.jdbc.Driver")
        .option("url", MARIADB_URL)
        .option("dbtable", table)
        .mode("append")
        .save()
    )


def upsert_features(records: List[Dict[str, object]]):
    if not records:
        return
    connection = pymysql.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
        database=DB_CONFIG["database"],
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO features (symbol, tf, ts, rsi_14, ema_20, vwap)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE
                    rsi_14 = VALUES(rsi_14),
                    ema_20 = VALUES(ema_20),
                    vwap = VALUES(vwap)
                """,
                [
                    (
                        rec["symbol"],
                        rec["tf"],
                        rec["ts"],
                        rec["rsi_14"],
                        rec["ema_20"],
                        rec["vwap"],
                    )
                    for rec in records
                ],
            )
        connection.commit()
    finally:
        connection.close()


def distribute_kafka(df, topic: str, value_expr: List[str]):
    payload = df.selectExpr("symbol AS key", *value_expr)
    (
        payload.write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", topic)
        .mode("append")
        .save()
    )


def write_candles_batch(batch_df, epoch_id: int, tf_label: str):
    if batch_df.rdd.isEmpty():
        return

    batch_df = batch_df.cache()

    write_to_db(
        "candles",
        batch_df.select("symbol", "tf", "ts", "o", "h", "l", "c", "v"),
    )

    kafka_ready = (
        batch_df
        .withColumn("ts_iso", F.date_format("ts", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"))
        .withColumn("o_val", F.col("o").cast("double"))
        .withColumn("h_val", F.col("h").cast("double"))
        .withColumn("l_val", F.col("l").cast("double"))
        .withColumn("c_val", F.col("c").cast("double"))
        .withColumn("v_val", F.col("v").cast("double"))
        .select(
            "symbol",
            "tf",
            "ts_iso",
            "o_val",
            "h_val",
            "l_val",
            "c_val",
            "v_val",
        )
    )

    distribute_kafka(
        kafka_ready,
        f"{CANDLES_TOPIC_PREFIX}_{tf_label}",
        [
            "to_json(named_struct('symbol', symbol, 'tf', tf, 'ts', ts_iso, 'o', o_val, 'h', h_val, 'l', l_val, 'c', c_val, 'v', v_val)) AS value",
        ],
    )

    if CANDLES_LAKE_BASE:
        (
            batch_df
            .withColumn("dt", F.date_format("ts", "yyyy-MM-dd"))
            .withColumn("symbol_key", F.regexp_replace(F.col("symbol"), "[^A-Za-z0-9]+", "_"))
            .write.mode("append")
            .format("parquet")
            .partitionBy("dt", "symbol_key")
            .option("path", f"{CANDLES_LAKE_BASE}/{tf_label}")
            .save()
        )

    if tf_label in FEATURE_TIMEFRAMES:
        generate_features(batch_df)

    batch_df.unpersist()


def generate_features(batch_df):
    pdf = (
        batch_df
        .select("symbol", "tf", "ts", F.col("c").cast("double").alias("c"), F.col("v").cast("double").alias("v"))
        .orderBy("symbol", "ts")
        .toPandas()
    )
    if pdf.empty:
        return

    pdf["ts"] = pd.to_datetime(pdf["ts"])  # ensure pandas datetime
    records: List[Dict[str, object]] = []

    for (symbol, tf_label), group in pdf.groupby(["symbol", "tf"], sort=True):
        group = group.sort_values("ts")
        close = group["c"].astype(float)
        volume = group["v"].astype(float)

        ema20 = close.ewm(span=20, adjust=False).mean()
        delta = close.diff()
        gain = delta.clip(lower=0).fillna(0.0)
        loss = (-delta.clip(upper=0)).fillna(0.0)
        avg_gain = gain.ewm(alpha=1 / 14, adjust=False).mean()
        avg_loss = loss.ewm(alpha=1 / 14, adjust=False).mean()
        rs = avg_gain / avg_loss.replace(0, np.nan)
        rsi = 100 - (100 / (1 + rs))
        rsi = rsi.fillna(100).clip(lower=0, upper=100)

        rolling = 20
        vwap = (
            (close * volume).rolling(window=rolling, min_periods=1).sum()
            / volume.rolling(window=rolling, min_periods=1).sum()
        )
        vwap = vwap.replace([np.inf, -np.inf], np.nan).fillna(close)

        for idx, row in group.iterrows():
            records.append(
                {
                    "symbol": symbol,
                    "tf": tf_label,
                    "ts": row["ts"].to_pydatetime(),
                    "rsi_14": float(rsi.loc[idx]) if np.isfinite(rsi.loc[idx]) else None,
                    "ema_20": float(ema20.loc[idx]) if np.isfinite(ema20.loc[idx]) else None,
                    "vwap": float(vwap.loc[idx]) if np.isfinite(vwap.loc[idx]) else None,
                }
            )

    if not records:
        return

    upsert_features(records)

    features_df = spark.createDataFrame(records, schema=FEATURES_SCHEMA)

    distribute_kafka(
        features_df.withColumn("ts_iso", F.date_format("ts", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")),
        FEATURES_TOPIC,
        [
            "to_json(named_struct('symbol', symbol, 'tf', tf, 'ts', ts_iso, 'rsi_14', rsi_14, 'ema_20', ema_20, 'vwap', vwap)) AS value",
        ],
    )

    if FEATURES_LAKE_PATH:
        (
            features_df
            .withColumn("dt", F.date_format("ts", "yyyy-MM-dd"))
            .write.mode("append")
            .format("parquet")
            .partitionBy("dt", "tf", "symbol")
            .option("path", FEATURES_LAKE_PATH)
            .save()
        )


source_stream = base_stream()

queries = []

if RAW_LAKE_PATH:
    raw_stream = (
        source_stream
        .withColumn("dt", F.date_format("ts", "yyyy-MM-dd"))
        .withColumn("symbol_key", F.regexp_replace(F.col("symbol"), "[^A-Za-z0-9]+", "_"))
    )
    queries.append(
        raw_stream.writeStream
        .format("parquet")
        .option("path", RAW_LAKE_PATH)
        .option("checkpointLocation", RAW_CHECKPOINT)
        .partitionBy("dt", "symbol_key")
        .outputMode("append")
        .start()
    )

candles_streams = {
    "1s": build_ohlc(source_stream, "1 second", "1s"),
    "1m": build_ohlc(source_stream, "1 minute", "1m"),
    "1h": build_ohlc(source_stream, "1 hour", "1h"),
    "1d": build_ohlc(source_stream, "1 day", "1d"),
}

for tf_label, dataset in candles_streams.items():
    queries.append(
        dataset.writeStream
        .outputMode("append")
        .foreachBatch(lambda df, epoch_id, tf=tf_label: write_candles_batch(df, epoch_id, tf))
        .option("checkpointLocation", CANDLES_CHECKPOINTS[tf_label])
        .start()
    )

spark.streams.awaitAnyTermination()
