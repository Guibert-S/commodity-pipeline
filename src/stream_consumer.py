"""
Lesson 10 - STREAMING, part 2: the CONSUMER.

Reads the ticks from Kafka and writes them into ClickHouse IN BATCHES
(every 500 messages or every 2 seconds, whichever comes first).

Delivery guarantee: AT-LEAST-ONCE. We tell Kafka "I have processed up to here"
(commit the offsets) only AFTER the batch is safely stored in ClickHouse.
If the consumer crashes in between, the batch is read again after restart:
possibly a duplicate, but never a lost tick.

Run with:  python src/stream_consumer.py   (Ctrl+C to stop)
"""

import json
import logging
import os
import time
from datetime import datetime

import clickhouse_connect
from confluent_kafka import Consumer

log = logging.getLogger(__name__)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = "commodity_ticks"
GROUP_ID = "clickhouse-writer"        # consumers with the same group share the partitions
BATCH_SIZE = 500
FLUSH_SECONDS = 2.0
COLUMNS = ["ticker", "ts", "price", "size"]


def parse_message(value: bytes) -> tuple:
    """Kafka message (JSON bytes) -> one row for ClickHouse, in COLUMNS order."""
    tick = json.loads(value)
    return (tick["ticker"], datetime.fromisoformat(tick["ts"]), float(tick["price"]), int(tick["size"]))


def should_flush(batch: list, last_flush: float, now: float) -> bool:
    """Flush when the batch is full, or when it is not empty and old enough."""
    return len(batch) >= BATCH_SIZE or (len(batch) > 0 and now - last_flush >= FLUSH_SECONDS)


def main() -> None:
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",   # first start: read the topic from the beginning
        "enable.auto.commit": False,       # WE decide when an offset is committed
    })
    consumer.subscribe([TOPIC])

    client = clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"), port=8123,
        username="warehouse", password="warehouse", database="market",
    )

    batch: list[tuple] = []
    last_flush = time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)                 # wait up to 1 s for a message
            if msg is not None:
                if msg.error():
                    log.error("Kafka error: %s", msg.error())
                else:
                    batch.append(parse_message(msg.value()))

            if should_flush(batch, last_flush, time.monotonic()):
                # The ORDER is the whole point of at-least-once:
                # 1. write the batch into ClickHouse (one insert for the whole batch)
                # 2. THEN tell Kafka "processed up to here" (commit the offsets, synchronously)
                # A crash between 1 and 2 -> the batch is re-read after restart: a possible
                # duplicate, never a lost tick. The reverse order could lose ticks.
                client.insert("ticks", batch, column_names=COLUMNS)
                consumer.commit(asynchronous=False)
                log.info("%d ticks written to ClickHouse", len(batch))
                batch = []
                last_flush = time.monotonic()
    except KeyboardInterrupt:
        log.info("Stopping...")
    finally:
        consumer.close()                    # leaves the group cleanly -> fast rebalance


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
