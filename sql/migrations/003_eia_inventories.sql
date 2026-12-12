-- =============================================================================
-- Migration 003 - EIA weekly inventories (lesson 14, part 2). Idempotent.
-- =============================================================================

-- Which EIA series we follow. series_id is EIA's own identifier.
CREATE TABLE IF NOT EXISTS dim_eia_series (
    series_id    TEXT PRIMARY KEY,
    route        TEXT NOT NULL,              -- EIA API v2 route the series lives under
    name         TEXT NOT NULL,
    unit         TEXT NOT NULL,
    ticker       TEXT REFERENCES dim_commodity (ticker)   -- the futures contract it drives
);

INSERT INTO dim_eia_series (series_id, route, name, unit, ticker) VALUES
    ('WCESTUS1', 'petroleum/stoc/wstk', 'US commercial crude oil stocks (excl. SPR)', 'thousand barrels', 'CL=F'),
    ('WGTSTUS1', 'petroleum/stoc/wstk', 'US total motor gasoline stocks',             'thousand barrels', 'CL=F'),
    ('WDISTUS1', 'petroleum/stoc/wstk', 'US distillate fuel oil stocks',              'thousand barrels', 'CL=F'),
    ('NW2_EPG0_SWO_R48_BCF', 'natural-gas/stor/wkly', 'Lower 48 working gas in underground storage', 'Bcf', 'NG=F')
ON CONFLICT (series_id) DO NOTHING;

-- Grain: one value per series per week (the "period" is the end of the report week)
CREATE TABLE IF NOT EXISTS fact_eia_inventory (
    series_id    TEXT NOT NULL REFERENCES dim_eia_series (series_id),
    week_ending  DATE NOT NULL,
    value        NUMERIC(14, 2) NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (series_id, week_ending)
);

-- Analyst view: weekly change and distance to the 5-year average of the same week,
-- exactly how the market reads the report ("crude stocks 6% below the 5-year average")
CREATE OR REPLACE VIEW v_eia_inventory AS
SELECT
    s.series_id,
    s.name,
    s.unit,
    s.ticker,
    f.week_ending,
    f.value,
    f.value - LAG(f.value) OVER (PARTITION BY f.series_id ORDER BY f.week_ending) AS weekly_change,
    avg5.value_5y_avg,
    round(100 * (f.value / NULLIF(avg5.value_5y_avg, 0) - 1), 1)                  AS pct_vs_5y_avg
FROM fact_eia_inventory f
JOIN dim_eia_series s USING (series_id)
LEFT JOIN LATERAL (
    SELECT avg(h.value) AS value_5y_avg
    FROM fact_eia_inventory h
    WHERE h.series_id = f.series_id
      AND extract(week FROM h.week_ending) = extract(week FROM f.week_ending)
      AND h.week_ending <  date_trunc('year', f.week_ending)                    -- previous years only
      AND h.week_ending >= date_trunc('year', f.week_ending) - interval '5 years'
) avg5 ON true;
