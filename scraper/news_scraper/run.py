import os
import time
import json
import hashlib
from datetime import datetime, timezone
from typing import Iterable, List, Optional

import feedparser
import requests
from bs4 import BeautifulSoup
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from dateutil import parser as dtp

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "news_raw")
USER_AGENT = os.getenv("SCRAPER_USER_AGENT", "cryptovizz-bot/1.0 (+https://localhost)")
SCRAPE_INTERVAL = int(os.getenv("SCRAPER_INTERVAL_SEC", "60"))


def ensure_topic(topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": KAFKA_BROKERS})
    md = admin.list_topics(timeout=5)
    if topic in md.topics:
        return
    fs = admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
    for _, future in fs.items():
        try:
            future.result()
        except Exception as exc:  # pragma: no cover - log only
            print("topic create error:", exc)


def scrape_feeds() -> Iterable[dict]:
    rss_file = os.path.join(os.path.dirname(__file__), "sources", "rss_list.txt")
    with open(rss_file, "r", encoding="utf-8") as handle:
        urls = [u.strip() for u in handle if u.strip() and not u.strip().startswith("#")]
    for url in urls:
        yield from parse_rss(url)


def parse_rss(url: str) -> Iterable[dict]:
    feed = feedparser.parse(url)
    feed_lang = normalize_lang(feed.feed.get("language"))
    for entry in feed.entries:
        title = entry.get("title") or ""
        link = entry.get("link") or ""
        published = entry.get("published") or entry.get("updated") or ""
        published_dt = parse_datetime(published)
        fetched_dt = datetime.now(timezone.utc)
        ts_ms = datetime_to_ts_ms(published_dt or fetched_dt)
        doc_id = hashlib.sha256((link or title).encode()).hexdigest()[:40]
        lang = normalize_lang(entry.get("language")) or feed_lang
        text = extract_text(entry, link)

        yield {
            "id": doc_id,
            "source": feed.feed.get("title", "rss"),
            "url": link,
            "title": title,
            "published_at": format_datetime(published_dt),
            "fetched_at": format_datetime(fetched_dt),
            "ts_ms": ts_ms,
            "lang": lang,
            "text": text,
        }


def normalize_lang(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    return value.split("-")[0].lower()


def parse_datetime(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = dtp.parse(value)
    except Exception:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def datetime_to_ts_ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def format_datetime(value: Optional[datetime]) -> Optional[str]:
    if value is None:
        return None
    return value.isoformat(timespec="milliseconds")


def strip_html(raw: str) -> str:
    soup = BeautifulSoup(raw, "html.parser")
    return " ".join(soup.stripped_strings)


def extract_text(entry, link: Optional[str]) -> Optional[str]:
    html_fragments: List[str] = []
    summary = entry.get("summary")
    if summary:
        html_fragments.append(summary)
    for content in entry.get("content", []):
        if isinstance(content, dict) and content.get("value"):
            html_fragments.append(content["value"])

    for fragment in html_fragments:
        cleaned = strip_html(fragment)
        if cleaned:
            return cleaned[:5000]

    body = fetch_article_body(link)
    if body:
        return body[:5000]
    return None


def fetch_article_body(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    try:
        response = requests.get(
            url,
            headers={"User-Agent": USER_AGENT},
            timeout=10,
        )
        response.raise_for_status()
    except Exception:
        return None

    soup = BeautifulSoup(response.text, "html.parser")
    blocks = soup.find_all(["p", "li"])
    if not blocks:
        return None
    sentences: List[str] = []
    for block in blocks:
        txt = block.get_text(separator=" ", strip=True)
        if txt:
            sentences.append(txt)
        if len(sentences) >= 120:
            break
    if not sentences:
        return None
    return " ".join(sentences)


def main() -> None:
    ensure_topic(TOPIC)
    producer = Producer({"bootstrap.servers": KAFKA_BROKERS, "enable.idempotence": True, "acks": "all"})
    while True:
        produced = 0
        for item in scrape_feeds():
            key = (item.get("source") or "rss").encode()
            producer.produce(TOPIC, key=key, value=json.dumps(item).encode("utf-8"))
            produced += 1
        producer.flush(10)
        print(f"[scraper] pushed {produced} records")
        time.sleep(SCRAPE_INTERVAL)


if __name__ == "__main__":
    main()
