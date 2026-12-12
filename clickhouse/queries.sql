-- Lesson 10 - analytical queries on the ticks, in ClickHouse SQL.
-- Run them in the ClickHouse web UI: http://localhost:8123/play
-- (user: warehouse, password: warehouse)

-- 1. How many ticks per commodity, and the latest price
SELECT ticker, count() AS ticks, argMax(price, ts) AS last_price, max(ts) AS last_tick
FROM market.ticks
GROUP BY ticker
ORDER BY ticker;

-- 2. 1-minute candles (open, high, low, close) for CL=F, latest first
SELECT
    toStartOfMinute(ts)  AS minute,
    argMin(price, ts)    AS open,      -- price of the FIRST tick of the minute
    max(price)           AS high,
    min(price)           AS low,
    argMax(price, ts)    AS close,     -- price of the LAST tick of the minute
    count()              AS ticks,
    sum(size)            AS volume
FROM market.ticks
WHERE ticker = 'CL=F'
GROUP BY minute
ORDER BY minute DESC
LIMIT 20;

-- 3. Going further: comparing the live price with yesterday's close (in PostgreSQL)
--    means joining two databases. In production, the daily closes would also be
--    copied into ClickHouse, or read through ClickHouse's PostgreSQL table engine.
