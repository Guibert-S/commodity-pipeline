"""
Lesson 10 - unit tests for the streaming logic. No Kafka, no ClickHouse needed:
we only test the pure functions (message format, random walk, batching rule).
"""

import json
import random
from datetime import datetime, timezone

from stream_consumer import BATCH_SIZE, FLUSH_SECONDS, parse_message, should_flush
from stream_producer import make_tick, next_price


def test_message_round_trip():
    # What the producer sends must be exactly what the consumer reads back
    now = datetime(2026, 12, 12, 20, 0, 0, 123000, tzinfo=timezone.utc)
    tick = make_tick("CL=F", 77.2, 10, now)
    row = parse_message(json.dumps(tick).encode())

    assert row == ("CL=F", now, 77.2, 10)


def test_random_walk_moves_a_little():
    rng = random.Random(42)                 # fixed seed -> the test is reproducible
    price = 100.0
    for _ in range(1000):
        price = next_price(price, rng)
    assert 80 < price < 120                 # 0.05% steps: no crazy jump in 1000 ticks


def test_flush_when_batch_is_full():
    assert should_flush([("x",)] * BATCH_SIZE, last_flush=0.0, now=0.1)


def test_flush_when_batch_is_old():
    assert should_flush([("x",)], last_flush=0.0, now=FLUSH_SECONDS + 0.1)


def test_no_flush_when_batch_is_empty():
    assert not should_flush([], last_flush=0.0, now=100.0)
