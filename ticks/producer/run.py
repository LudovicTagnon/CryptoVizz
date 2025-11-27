import os, json, asyncio, time
import websockets
from confluent_kafka import Producer
from dateutil import tz

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ticks_raw")
SYMBOLS = [s.strip() for s in os.getenv("SYMBOLS","btcusdt,ethusdt").split(",")]

WS_BASE = "wss://stream.binance.com:9443/stream?streams=" + "/".join(f"{s}@trade" for s in SYMBOLS)

async def run():
    p = Producer({"bootstrap.servers": KAFKA_BROKERS, "enable.idempotence": True, "acks": "all"})
    while True:
        try:
            async with websockets.connect(WS_BASE, ping_interval=20) as ws:
                print("[ticks] connected to binance")
                async for msg in ws:
                    data = json.loads(msg)
                    if "data" not in data:
                        continue
                    d = data["data"]
                    payload = {
                        "ts_ms": d["T"],
                        "exchange": "binance",
                        "symbol": d["s"],
                        "price": float(d["p"]),
                        "volume": float(d["q"])
                    }
                    p.produce(TOPIC, key=d["s"].encode(), value=json.dumps(payload).encode("utf-8"))
        except Exception as e:
            print("[ticks] reconnect in 5s:", e)
            await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(run())
