import json
import os
import re
from collections import Counter
from typing import Dict, List, Optional, Tuple

import pymysql
from langdetect import DetectorFactory, LangDetectException, detect
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

DetectorFactory.seed = 0

# --- Configuration ---
KAFKA_BROKERS = os.environ.get("KAFKA_BROKERS", "redpanda:9092")
NEWS_RAW_TOPIC = os.environ.get("KAFKA_TOPIC", "news_raw")
NEWS_ENRICHED_TOPIC = os.environ.get("NEWS_ENRICHED_TOPIC", "news_enriched")
NEWS_ANALYTICS_TOPIC = os.environ.get("NEWS_ANALYTICS_TOPIC", "news_analytics")

MARIADB_URL = os.environ.get(
    "MARIADB_URL",
    "jdbc:mariadb://mariadb:3306/cryptovizz?user=cryptouser&password=cryptopass",
)
CHECKPOINT_BASE = os.environ.get("CHECKPOINT_DIR", "/tmp/news_checkpoint")
ENRICHED_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "enriched")
ANALYTICS_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "analytics")
LAKE_ENRICHED_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "lake", "news_enriched")
LAKE_ANALYTICS_CHECKPOINT = os.path.join(CHECKPOINT_BASE, "lake", "news_analytics")

S3A_ENDPOINT = os.environ.get("S3A_ENDPOINT")
S3A_ACCESS_KEY = os.environ.get("S3A_ACCESS_KEY")
S3A_SECRET_KEY = os.environ.get("S3A_SECRET_KEY")
S3A_BUCKET = os.environ.get("S3A_BUCKET")
S3_BASE_PATH = f"s3a://{S3A_BUCKET}" if S3A_BUCKET else None
ENRICHED_LAKE_PATH = f"{S3_BASE_PATH}/news_enriched" if S3_BASE_PATH else None
ANALYTICS_LAKE_PATH = f"{S3_BASE_PATH}/news_analytics" if S3_BASE_PATH else None

for cp in [ENRICHED_CHECKPOINT, ANALYTICS_CHECKPOINT, LAKE_ENRICHED_CHECKPOINT, LAKE_ANALYTICS_CHECKPOINT]:
    os.makedirs(cp, exist_ok=True)

SYMBOL_ALLOWLIST = os.environ.get(
    "SYMBOL_ALLOWLIST",
    "BTCUSDT:btc,bitcoin,BTC;ETHUSDT:eth,ethereum,ETH;BNBUSDT:bnb,BNB;XRPUSDT:xrp,XRP;SOLUSDT:sol,SOL",
)

WINDOW_SPECS: List[Tuple[str, str]] = [
    ("15m", "15 minutes"),
    ("1h", "1 hour"),
    ("24h", "24 hours"),
]

STOPWORDS_EN = {
    "the",
    "and",
    "for",
    "with",
    "from",
    "that",
    "have",
    "this",
    "will",
    "about",
    "into",
    "over",
    "after",
    "into",
    "your",
    "more",
    "been",
    "their",
    "than",
}
STOPWORDS_FR = {
    "les",
    "des",
    "une",
    "dans",
    "pour",
    "avec",
    "plus",
    "etre",
    "sont",
    "mais",
    "comme",
    "cela",
    "cette",
}
STOPWORDS_BY_LANG = {"en": STOPWORDS_EN, "fr": STOPWORDS_FR}

POSITIVE_WORDS = {
    "gain",
    "gains",
    "bull",
    "bullish",
    "haussier",
    "surge",
    "rally",
    "profit",
    "positive",
    "win",
    "record",
}
NEGATIVE_WORDS = {
    "fall",
    "falls",
    "bear",
    "bearish",
    "baisse",
    "drop",
    "loss",
    "down",
    "negative",
    "risk",
    "crash",
}


def parse_symbol_aliases(raw: str) -> Dict[str, str]:
    mapping: Dict[str, str] = {}
    for block in raw.split(";"):
        block = block.strip()
        if not block:
            continue
        if ":" in block:
            canonical, aliases = block.split(":", 1)
            canonical = canonical.strip().upper()
            alias_tokens = [alias.strip().lower() for alias in aliases.split(",") if alias.strip()]
        else:
            canonical = block.strip().upper()
            alias_tokens = []
        mapping[canonical.lower()] = canonical
        for alias in alias_tokens:
            mapping[alias] = canonical
    return mapping


SYMBOL_ALIAS_MAP = parse_symbol_aliases(SYMBOL_ALLOWLIST)


def parse_jdbc_url(url: str) -> Dict[str, str]:
    match = re.match(r"jdbc:(?:mysql|mariadb)://([^:/]+)(?::(\d+))?/([^?]+)(?:\?(.*))?", url)
    if not match:
        raise ValueError(f"Unsupported JDBC URL: {url}")
    host, port, database, query = match.groups()
    params = {}
    if query:
        for part in query.split("&"):
            if "=" in part:
                key, value = part.split("=", 1)
                params[key] = value
    params.setdefault("user", os.environ.get("MARIADB_USER", "cryptouser"))
    params.setdefault("password", os.environ.get("MARIADB_PASSWORD", "cryptopass"))
    return {
        "host": host,
        "port": int(port or 3306),
        "database": database,
        "user": params["user"],
        "password": params["password"],
    }


DB_CONFIG = parse_jdbc_url(MARIADB_URL)


def parse_iso_timestamp(column: str):
    return F.coalesce(
        F.to_timestamp(F.col(column), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
        F.to_timestamp(F.col(column), "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(F.col(column), "yyyy-MM-dd'T'HH:mm:ss.SSS"),
        F.to_timestamp(F.col(column)),
    )


def detect_language(title: Optional[str], text: Optional[str], hint: Optional[str]) -> str:
    if hint:
        normalized = hint.lower()
        if len(normalized) > 2:
            normalized = normalized[:2]
        return normalized
    corpus = " ".join(part for part in [title, text] if part)
    if not corpus.strip():
        return "en"
    try:
        return detect(corpus)
    except LangDetectException:
        return "en"


def tokenize(text: str) -> List[str]:
    return re.findall(r"[a-zA-Z]{3,}", text.lower())


def extract_symbols(title: Optional[str], text: Optional[str]) -> List[str]:
    corpus = " ".join(part for part in [title, text] if part).lower()
    tokens = re.findall(r"[a-z0-9#+]{2,}", corpus)
    found = {SYMBOL_ALIAS_MAP[token] for token in tokens if token in SYMBOL_ALIAS_MAP}
    return sorted(found)


def extract_topics(title: Optional[str], text: Optional[str], lang: str) -> List[str]:
    body = " ".join(part for part in [title, text] if part)
    tokens = tokenize(body)
    stopwords = STOPWORDS_BY_LANG.get(lang, STOPWORDS_EN)
    filtered = [tok for tok in tokens if tok not in stopwords]
    counts = Counter(filtered)
    return [word for word, _ in counts.most_common(6)]


def sentiment_score(title: Optional[str], text: Optional[str], lang: str) -> float:
    body = " ".join(part for part in [title, text] if part)
    tokens = tokenize(body)
    if not tokens:
        return 0.0
    pos_hits = sum(1 for token in tokens if token in POSITIVE_WORDS)
    neg_hits = sum(1 for token in tokens if token in NEGATIVE_WORDS)
    total_hits = pos_hits + neg_hits
    if total_hits == 0:
        return 0.0
    return (pos_hits - neg_hits) / total_hits


def aggregate_topics(tokens: List[str]) -> List[str]:
    if not tokens:
        return []
    counts = Counter(tokens)
    return [word for word, _ in counts.most_common(6)]


detect_language_udf = F.udf(detect_language, T.StringType())
extract_symbols_udf = F.udf(extract_symbols, T.ArrayType(T.StringType()))
extract_topics_udf = F.udf(extract_topics, T.ArrayType(T.StringType()))
sentiment_udf = F.udf(sentiment_score, T.DoubleType())
aggregate_topics_udf = F.udf(aggregate_topics, T.ArrayType(T.StringType()))


spark = SparkSession.builder.appName("news_streaming").getOrCreate()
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
        T.StructField("id", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("url", T.StringType()),
        T.StructField("lang", T.StringType()),
        T.StructField("published_at", T.StringType()),
        T.StructField("fetched_at", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
        T.StructField("text", T.StringType()),
    ]
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKERS)
    .option("subscribe", NEWS_RAW_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed = raw.selectExpr("CAST(value AS STRING) AS json").select(F.from_json("json", schema).alias("obj"))

df = (
    parsed.select(
        F.col("obj.id").alias("id"),
        F.col("obj.source").alias("source"),
        F.col("obj.title").alias("title"),
        F.col("obj.url").alias("url"),
        F.col("obj.lang").alias("lang_hint"),
        F.col("obj.text").alias("text"),
        F.col("obj.ts_ms").cast("long").alias("ts_ms"),
        F.col("obj.published_at").alias("published_at_str"),
        F.col("obj.fetched_at").alias("fetched_at_str"),
    )
    .withColumn("published_at_ts", parse_iso_timestamp("published_at_str"))
    .withColumn("fetched_at_ts", parse_iso_timestamp("fetched_at_str"))
    .withColumn(
        "event_ts",
        F.coalesce(
            F.from_unixtime(F.col("ts_ms") / 1000).cast("timestamp"),
            F.col("published_at_ts"),
            F.col("fetched_at_ts"),
            F.current_timestamp(),
        ),
    )
    .withColumn("resolved_lang", detect_language_udf("title", "text", "lang_hint"))
    .withColumn("symbols", extract_symbols_udf("title", "text"))
    .withColumn("topics", extract_topics_udf("title", "text", "resolved_lang"))
    .withColumn("sentiment", sentiment_udf("title", "text", "resolved_lang"))
    .withColumn("published_at", F.coalesce("published_at_ts", "event_ts"))
    .withColumn("fetched_at", F.coalesce("fetched_at_ts", "event_ts"))
    .drop("published_at_str", "fetched_at_str", "published_at_ts", "fetched_at_ts")
    .filter(F.col("id").isNotNull())
    .withWatermark("event_ts", "6 hours")
    .dropDuplicates(["id"])
)

enriched_lake_df = (
    df.withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
      .withColumn(
          "source_key",
          F.regexp_replace(
              F.lower(F.coalesce(F.col("source"), F.lit("unknown"))),
              "[^a-z0-9]+",
              "_",
          ),
      )
      .select("dt", "source_key", "id", "source", "title", "url", "resolved_lang", "published_at", "fetched_at", "text", "symbols", "topics", "sentiment")
)


def upsert_articles(batch: DataFrame) -> None:
    cleaned = batch.dropDuplicates(["id"])
    if cleaned.rdd.isEmpty():
        return

    kafka_payload = (
        cleaned.select(
            F.col("source").alias("key"),
            F.struct(
                "id",
                "source",
                "url",
                "title",
                F.col("published_at").alias("published_at"),
                F.col("fetched_at").alias("fetched_at"),
                F.col("resolved_lang").alias("lang"),
                "text",
                "symbols",
                "topics",
                "sentiment",
            ).alias("payload"),
        )
        .selectExpr("CAST(key AS STRING)", "to_json(payload) AS value")
    )

    kafka_payload.write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKERS).option(
        "topic", NEWS_ENRICHED_TOPIC
    ).mode("append").save()

    rows = [row.asDict(recursive=True) for row in cleaned.collect()]
    if not rows:
        return

    article_rows = [
        (
            r["id"],
            r["source"],
            r["url"],
            r["title"],
            r["published_at"],
            r["fetched_at"],
            r["resolved_lang"],
        )
        for r in rows
    ]
    text_rows = [(r["id"], r.get("text")) for r in rows if r.get("text")]
    entity_rows = [
        (r["id"], symbol, 0.9) for r in rows for symbol in (r.get("symbols") or []) if symbol
    ]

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
            if article_rows:
                cursor.executemany(
                    """
                    INSERT INTO articles (id, source, url, title, published_at, fetched_at, lang)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON DUPLICATE KEY UPDATE
                        source=VALUES(source),
                        url=VALUES(url),
                        title=VALUES(title),
                        published_at=VALUES(published_at),
                        fetched_at=VALUES(fetched_at),
                        lang=VALUES(lang)
                    """,
                    article_rows,
                )
            if text_rows:
                cursor.executemany(
                    """
                    INSERT INTO article_texts (article_id, text)
                    VALUES (%s,%s)
                    ON DUPLICATE KEY UPDATE text=VALUES(text)
                    """,
                    text_rows,
                )
            if entity_rows:
                cursor.executemany(
                    """
                    INSERT INTO article_entities (article_id, symbol, confidence)
                    VALUES (%s,%s,%s)
                    ON DUPLICATE KEY UPDATE confidence=VALUES(confidence)
                    """,
                    entity_rows,
                )
        connection.commit()
    finally:
        connection.close()


exploded = df.withColumn("symbol", F.explode("symbols")).filter(F.col("symbol").isNotNull())

analytics_frames = []
for label, duration in WINDOW_SPECS:
    windowed = (
        exploded.groupBy("symbol", F.window("event_ts", duration))
        .agg(
            F.avg("sentiment").alias("mean_sentiment"),
            F.count("*").alias("n"),
            F.flatten(F.collect_list("topics")).alias("topics_flat"),
        )
        .withColumn("window_struct", F.col("window"))
        .withColumn("window", F.lit(label))
        .withColumn("window_end", F.col("window_struct").getField("end"))
        .withColumn("top_topics", aggregate_topics_udf("topics_flat"))
        .withColumn("top_topics_json", F.to_json("top_topics"))
        .select(
            "symbol",
            "window",
            "window_end",
            "mean_sentiment",
            "n",
            "top_topics",
            "top_topics_json",
        )
        .drop("window_struct")
    )
    analytics_frames.append(windowed)

analytics_df = analytics_frames[0]
for frame in analytics_frames[1:]:
    analytics_df = analytics_df.unionByName(frame)

analytics_lake_df = (
    analytics_df.withColumn("dt", F.date_format("window_end", "yyyy-MM-dd"))
    .withColumn("symbol_key", F.regexp_replace(F.col("symbol"), "[^A-Z0-9]+", "_"))
    .select("dt", "symbol_key", "symbol", "window", "window_end", "mean_sentiment", "n", "top_topics", "top_topics_json")
)


def upsert_analytics(batch: DataFrame) -> None:
    if batch.rdd.isEmpty():
        return

    kafka_payload = (
        batch.select(
            F.concat_ws(":", "symbol", "window").alias("key"),
            F.struct(
                "symbol",
                "window",
                "window_end",
                "mean_sentiment",
                F.col("n").alias("count"),
                "top_topics",
            ).alias("payload"),
        )
        .selectExpr("CAST(key AS STRING)", "to_json(payload) AS value")
    )
    kafka_payload.write.format("kafka").option("kafka.bootstrap.servers", KAFKA_BROKERS).option(
        "topic", NEWS_ANALYTICS_TOPIC
    ).mode("append").save()

    rows = [row.asDict(recursive=True) for row in batch.collect()]
    if not rows:
        return

    analytics_rows = [
        (
            r["symbol"],
            r["window"],
            r["window_end"],
            float(r["mean_sentiment"]) if r["mean_sentiment"] is not None else 0.0,
            int(r["n"]),
            r.get("top_topics_json") or json.dumps([]),
        )
        for r in rows
    ]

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
                INSERT INTO sentiment_windows (symbol, window, window_end, mean_sentiment, n, top_topics_json)
                VALUES (%s,%s,%s,%s,%s,%s)
                ON DUPLICATE KEY UPDATE
                    mean_sentiment=VALUES(mean_sentiment),
                    n=VALUES(n),
                    top_topics_json=VALUES(top_topics_json)
                """,
                analytics_rows,
            )
        connection.commit()
    finally:
        connection.close()


enriched_query = (
    df.writeStream.outputMode("append")
    .option("checkpointLocation", ENRICHED_CHECKPOINT)
    .foreachBatch(lambda batch_df, _: upsert_articles(batch_df))
    .start()
)

analytics_query = (
    analytics_df.writeStream.outputMode("update")
    .option("checkpointLocation", ANALYTICS_CHECKPOINT)
    .foreachBatch(lambda batch_df, _: upsert_analytics(batch_df))
    .start()
)

lake_queries = []

if ENRICHED_LAKE_PATH:
    lake_enriched_query = (
        enriched_lake_df.writeStream.outputMode("append")
        .format("parquet")
        .option("path", ENRICHED_LAKE_PATH)
        .option("checkpointLocation", LAKE_ENRICHED_CHECKPOINT)
        .partitionBy("dt", "source_key")
        .start()
    )
    lake_queries.append(lake_enriched_query)

if ANALYTICS_LAKE_PATH:
    lake_analytics_query = (
        analytics_lake_df.writeStream.outputMode("append")
        .format("parquet")
        .option("path", ANALYTICS_LAKE_PATH)
        .option("checkpointLocation", LAKE_ANALYTICS_CHECKPOINT)
        .partitionBy("dt", "symbol_key")
        .start()
    )
    lake_queries.append(lake_analytics_query)

spark.streams.awaitAnyTermination()
