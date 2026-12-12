"""
Lesson 10 - STREAMING, part 1: the PRODUCER.

Publishes a live price "tick" for each commodity every half second into the Kafka
topic "commodity_ticks". Prices are SIMULATED (a random walk starting from the last
close in PostgreSQL): the point of this lesson is Kafka, not the data source.
In production, the producer would read a market data feed (Bloomberg, an exchange
websocket...) instead.

Run with:  python src/stream_producer.py   (Ctrl+C to stop)
"""

import json
import logging
import os
import random
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Producer

log = logging.getLogger(__name__)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")   # the EXTERNAL door of Kafka
TOPIC = "commodity_ticks"
DSN = os.environ.get("WAREHOUSE_DSN", "postgresql://warehouse:warehouse@localhost:5432/warehouse")

LAST_CLOSE_SQL = """
SELECT DISTINCT ON (d.ticker) d.ticker, f.close
FROM fact_daily_price f
JOIN dim_commodity d USING (commodity_id)
ORDER BY d.ticker, f.trade_date DESC
"""


def load_start_prices(dsn: str) -> dict[str, float]:
    """Last known close per ticker, from the warehouse built in lessons 3-9."""
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(LAST_CLOSE_SQL)
        return {ticker: float(close) for ticker, close in cur.fetchall()}


def next_price(price: float, rng: random.Random, volatility: float = 0.0005) -> float:
    """One step of a random walk: the price moves by a small random percentage."""
    return round(price * (1 + rng.gauss(0, volatility)), 4)


def make_tick(ticker: str, price: float, size: int, now: datetime) -> dict:
    """The message we publish. JSON, with an explicit UTC timestamp."""
    return {"ticker": ticker, "ts": now.isoformat(), "price": price, "size": size}


def delivery_report(err, msg) -> None:
    """Called by Kafka once per message: did the broker really store it?"""
    if err is not None:
        log.error("Delivery failed for %s: %s", msg.key(), err)


def main() -> None:
    prices = load_start_prices(DSN)
    log.info("Starting prices: %s", prices)
    rng = random.Random()

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",                  # the broker confirms only once the message is safely stored
        "enable.idempotence": True,     # a retried send never creates a duplicate in the topic
    })

    sent = 0
    try:
        while True:
            for ticker in prices:
                prices[ticker] = next_price(prices[ticker], rng)
                tick = make_tick(ticker, prices[ticker], rng.randint(1, 50), datetime.now(timezone.utc))

                # key=ticker -> all ticks of one ticker go to the SAME partition, so they stay
                # in order. produce() is asynchronous: it queues the message and returns at once;
                # delivery_report is called later with the broker's answer.
                producer.produce(TOPIC, key=ticker, value=json.dumps(tick), callback=delivery_report)

                sent += 1
            producer.poll(0)            # lets Kafka call delivery_report for finished sends
            if sent % 100 < len(prices):
                log.info("%d ticks sent", sent)
            time.sleep(0.5)
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        producer.flush(10)              # wait until every pending message is delivered


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
