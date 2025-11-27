import json
import os
import time
from datetime import datetime
from typing import Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, Response, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest
from sqlalchemy import create_engine, text


DB_HOST = os.getenv("DB_HOST", "mariadb")
DB_PORT = int(os.getenv("DB_PORT", "3306"))
DB_NAME = os.getenv("DB_NAME", "cryptovizz")
DB_USER = os.getenv("DB_USER", "cryptouser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cryptopass")
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "*")
API_TOKEN = os.getenv("API_TOKEN", "devtoken")

ALLOWED_TF = {"1s", "1m", "1h", "1d"}
ALLOWED_FEATURE_TF = ALLOWED_TF
ALLOWED_SENTIMENT_WINDOWS = {"15m", "1h", "24h"}
MAX_LIMIT = 500


def clamp_limit(value: int, default: int = 100) -> int:
    value = value or default
    if value < 1:
        return 1
    return min(value, MAX_LIMIT)


def parse_iso_dt(value: Optional[str], field: str) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:  # pragma: no cover - FastAPI response only
        raise HTTPException(status_code=400, detail=f"invalid {field} datetime format") from exc


app = FastAPI(title="CryptoVizz BFF")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if CORS_ORIGINS == "*" else CORS_ORIGINS.split(","),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

engine = create_engine(
    f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
    pool_pre_ping=True,
)

REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "Request latency",
    ["method", "path", "status"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)


@app.middleware("http")
async def record_latency(request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    elapsed = time.perf_counter() - start
    REQUEST_LATENCY.labels(request.method, request.url.path, str(response.status_code)).observe(elapsed)
    return response


def check_token(token: Optional[str] = Query(None, alias="token")) -> None:
    if API_TOKEN and token != API_TOKEN:
        raise HTTPException(status_code=401, detail="invalid token")


@app.get("/healthz")
def healthz():
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    payload = generate_latest()
    return Response(content=payload, media_type=CONTENT_TYPE_LATEST)

@app.get("/candles")
def candles(
    symbol: str,
    tf: str = "1s",
    limit: int = Query(300, ge=1, le=MAX_LIMIT),
    from_ts: Optional[str] = Query(None, alias="from"),
    to_ts: Optional[str] = Query(None, alias="to"),
    token: Optional[str] = None,
):
    check_token(token)
    symbol = symbol.upper()
    if tf not in ALLOWED_TF:
        raise HTTPException(status_code=400, detail="unsupported timeframe")

    from_dt = parse_iso_dt(from_ts, "from")
    to_dt = parse_iso_dt(to_ts, "to")

    clauses = ["symbol = :symbol", "tf = :tf"]
    params: Dict[str, object] = {"symbol": symbol, "tf": tf, "limit": clamp_limit(limit)}

    if from_dt:
        clauses.append("ts >= :from_ts")
        params["from_ts"] = from_dt
    if to_dt:
        clauses.append("ts <= :to_ts")
        params["to_ts"] = to_dt

    sql = (
        "SELECT symbol, tf, ts, o, h, l, c, v "
        "FROM candles WHERE " + " AND ".join(clauses) + " ORDER BY ts DESC LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    payload = list(reversed([dict(row) for row in rows]))
    return payload


@app.get("/analytics/sentiment")
def sentiment(
    symbol: str,
    window: str = "15m",
    limit: int = Query(200, ge=1, le=MAX_LIMIT),
    from_ts: Optional[str] = Query(None, alias="from"),
    to_ts: Optional[str] = Query(None, alias="to"),
    token: Optional[str] = None,
):
    check_token(token)
    symbol = symbol.upper()
    if window not in ALLOWED_SENTIMENT_WINDOWS:
        raise HTTPException(status_code=400, detail="unsupported window")

    from_dt = parse_iso_dt(from_ts, "from")
    to_dt = parse_iso_dt(to_ts, "to")

    clauses = ["symbol = :symbol", "window = :window"]
    params: Dict[str, object] = {
        "symbol": symbol,
        "window": window,
        "limit": clamp_limit(limit, default=200),
    }
    if from_dt:
        clauses.append("window_end >= :from_ts")
        params["from_ts"] = from_dt
    if to_dt:
        clauses.append("window_end <= :to_ts")
        params["to_ts"] = to_dt

    sql = (
        "SELECT symbol, window, window_end, mean_sentiment, n, top_topics_json "
        "FROM sentiment_windows WHERE "
        + " AND ".join(clauses)
        + " ORDER BY window_end DESC LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    ordered = list(reversed([dict(row) for row in rows]))
    for row in ordered:
        topics = row.get("top_topics_json")
        if topics:
            try:
                row["top_topics"] = json.loads(topics)
            except json.JSONDecodeError:
                row["top_topics"] = []
        else:
            row["top_topics"] = []
    return ordered


@app.get("/tops")
def tops(
    window: str = Query("15m"),
    limit: int = Query(10, ge=1, le=MAX_LIMIT),
    token: Optional[str] = None,
):
    check_token(token)
    if window not in ALLOWED_SENTIMENT_WINDOWS:
        raise HTTPException(status_code=400, detail="unsupported window")

    sql = text(
        """
        WITH latest AS (
            SELECT symbol, MAX(window_end) AS max_end
            FROM sentiment_windows
            WHERE window = :window
            GROUP BY symbol
        )
        SELECT s.symbol, s.window, s.window_end, s.mean_sentiment, s.n, s.top_topics_json
        FROM sentiment_windows s
        JOIN latest l ON l.symbol = s.symbol AND l.max_end = s.window_end
        WHERE s.window = :window
        ORDER BY s.n DESC
        LIMIT :limit
        """
    )

    params = {"window": window, "limit": clamp_limit(limit, default=10)}
    with engine.connect() as conn:
        rows = conn.execute(sql, params).mappings().all()

    payload: List[Dict[str, object]] = []
    for row in rows:
        record = dict(row)
        topics_raw = record.pop("top_topics_json", None)
        if topics_raw:
            try:
                record["top_topics"] = json.loads(topics_raw)
            except json.JSONDecodeError:
                record["top_topics"] = []
        else:
            record["top_topics"] = []
        payload.append(record)
    return payload


@app.get("/features")
def features_endpoint(
    symbol: str,
    tf: str = "1m",
    limit: int = Query(200, ge=1, le=MAX_LIMIT),
    from_ts: Optional[str] = Query(None, alias="from"),
    to_ts: Optional[str] = Query(None, alias="to"),
    token: Optional[str] = None,
):
    check_token(token)
    symbol = symbol.upper()
    if tf not in ALLOWED_FEATURE_TF:
        raise HTTPException(status_code=400, detail="unsupported timeframe")

    from_dt = parse_iso_dt(from_ts, "from")
    to_dt = parse_iso_dt(to_ts, "to")

    clauses = ["symbol = :symbol", "tf = :tf"]
    params: Dict[str, object] = {
        "symbol": symbol,
        "tf": tf,
        "limit": clamp_limit(limit, default=200),
    }
    if from_dt:
        clauses.append("ts >= :from_ts")
        params["from_ts"] = from_dt
    if to_dt:
        clauses.append("ts <= :to_ts")
        params["to_ts"] = to_dt

    sql = (
        "SELECT symbol, tf, ts, rsi_14, ema_20, vwap "
        "FROM features WHERE "
        + " AND ".join(clauses)
        + " ORDER BY ts DESC LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    return list(reversed([dict(row) for row in rows]))


@app.get("/articles")
def articles(
    symbol: Optional[str] = None,
    q: Optional[str] = None,
    from_ts: Optional[str] = Query(None, alias="from"),
    to_ts: Optional[str] = Query(None, alias="to"),
    limit: int = Query(50, ge=1, le=MAX_LIMIT),
    token: Optional[str] = None,
):
    check_token(token)
    from_dt = parse_iso_dt(from_ts, "from")
    to_dt = parse_iso_dt(to_ts, "to")
    clauses: List[str] = []
    params: Dict[str, object] = {"limit": clamp_limit(limit, default=50)}

    joins = ["LEFT JOIN article_texts t ON t.article_id = a.id"]
    if symbol:
        joins.append("JOIN article_entities e ON e.article_id = a.id AND e.symbol = :symbol")
        params["symbol"] = symbol.upper()

    if from_dt:
        clauses.append("a.published_at >= :from_ts")
        params["from_ts"] = from_dt
    if to_dt:
        clauses.append("a.published_at <= :to_ts")
        params["to_ts"] = to_dt
    if q:
        params["query"] = f"%{q}%"
        clauses.append("(a.title LIKE :query OR t.text LIKE :query)")

    where_sql = " WHERE " + " AND ".join(clauses) if clauses else ""
    sql = (
        "SELECT a.id, a.source, a.url, a.title, a.published_at, a.lang, "
        "SUBSTRING(t.text, 1, 400) AS snippet "
        "FROM articles a "
        + " ".join(joins)
        + where_sql
        + " ORDER BY a.published_at DESC LIMIT :limit"
    )

    with engine.connect() as conn:
        rows = conn.execute(text(sql), params).mappings().all()

    results = []
    for row in rows:
        record = dict(row)
        if record.get("snippet"):
            record["snippet"] = record["snippet"].strip()
        results.append(record)
    return results


@app.get("/articles/{article_id}")
def article_detail(article_id: str, token: Optional[str] = None):
    check_token(token)

    sql = text(
        """
        SELECT a.id, a.source, a.url, a.title, a.published_at, a.fetched_at, a.lang,
               t.text,
               GROUP_CONCAT(DISTINCT e.symbol ORDER BY e.symbol) AS symbols
        FROM articles a
        LEFT JOIN article_texts t ON t.article_id = a.id
        LEFT JOIN article_entities e ON e.article_id = a.id
        WHERE a.id = :article_id
        GROUP BY a.id
        """
    )

    with engine.connect() as conn:
        row = conn.execute(sql, {"article_id": article_id}).mappings().first()

    if not row:
        raise HTTPException(status_code=404, detail="article not found")

    record = dict(row)
    symbols_raw = record.pop("symbols", None)
    if symbols_raw:
        record["symbols"] = symbols_raw.split(",")
    else:
        record["symbols"] = []
    return record


@app.websocket("/ws/analytics")
async def ws_analytics(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_json({"ts": int(time.time() * 1000), "ping": True})
            await ws.receive_text()
    except Exception:  # pragma: no cover - websocket shutdown
        pass
