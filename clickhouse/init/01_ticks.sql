-- Runs once, when the ClickHouse volume is empty. The "market" database is
-- created by CLICKHOUSE_DB in docker-compose.yml.

-- One row per price tick received from Kafka.
-- MergeTree = ClickHouse's main engine: data is stored by column, sorted by ORDER BY,
-- and split into partitions (here: one per day) that can be dropped or rebuilt.
CREATE TABLE IF NOT EXISTS market.ticks
(
    ticker       LowCardinality(String),        -- few distinct values -> stored as a dictionary
    ts           DateTime64(3, 'UTC'),          -- millisecond precision, always UTC
    price        Float64,                       -- fine for charts/analytics; use Decimal for money sums
    size         UInt32,
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (ticker, ts);
