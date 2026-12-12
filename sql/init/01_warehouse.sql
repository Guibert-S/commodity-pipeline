-- =============================================================================
-- Warehouse schema. Runs automatically ONCE, when the Postgres volume is empty
-- (files in /docker-entrypoint-initdb.d). To replay it: docker compose down -v
-- =============================================================================

-- Dimension: one row per commodity (lesson 3)
CREATE TABLE dim_commodity (
    commodity_id  SERIAL PRIMARY KEY,                 -- surrogate key
    ticker        TEXT NOT NULL UNIQUE,               -- natural key (Yahoo symbol)
    name          TEXT NOT NULL,
    category      TEXT NOT NULL,
    unit          TEXT NOT NULL,                      -- quotation unit, e.g. USD/bbl
    CONSTRAINT chk_category CHECK (category IN ('energy', 'metals', 'grains', 'softs'))
);

-- Fact: one row per commodity per trading day (the grain) (lesson 3)
CREATE TABLE fact_daily_price (
    commodity_id  INTEGER NOT NULL REFERENCES dim_commodity (commodity_id),
    trade_date    DATE NOT NULL,
    close         NUMERIC(14, 4) NOT NULL,            -- exact decimals, never FLOAT for prices
    volume        BIGINT,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now(), -- when the pipeline loaded the row
    PRIMARY KEY (commodity_id, trade_date)            -- composite key = the grain = idempotent upserts
);

CREATE INDEX idx_fact_trade_date ON fact_daily_price (trade_date);

-- Analyst view: fact + dimension + daily return (window function LAG)
CREATE VIEW v_daily_price AS
SELECT d.ticker,
       d.name,
       f.trade_date,
       f.close,
       f.close / LAG(f.close) OVER (PARTITION BY f.commodity_id ORDER BY f.trade_date) - 1 AS daily_return
FROM fact_daily_price f
JOIN dim_commodity d USING (commodity_id);

-- Seed data
INSERT INTO dim_commodity (ticker, name, category, unit) VALUES
    ('CL=F', 'WTI Crude Oil',         'energy', 'USD/bbl'),
    ('BZ=F', 'Brent Crude Oil',       'energy', 'USD/bbl'),
    ('NG=F', 'Henry Hub Natural Gas', 'energy', 'USD/MMBtu'),
    ('GC=F', 'Gold',                  'metals', 'USD/oz'),
    ('HG=F', 'Copper',                'metals', 'USD/lb'),
    ('ZC=F', 'Corn',                  'grains', 'USc/bu'),
    ('ZW=F', 'Wheat',                 'grains', 'USc/bu'),
    ('KC=F', 'Coffee Arabica',        'softs',  'USc/lb'),
    ('CC=F', 'Cocoa',                 'softs',  'USD/t');
