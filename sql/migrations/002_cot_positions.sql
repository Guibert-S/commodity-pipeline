-- =============================================================================
-- Migration 002 - CFTC Commitments of Traders (lesson 14).
-- IDEMPOTENT: every statement can run again without error or change, so
-- src/migrate.py can apply all migrations at every DAG run.
-- =============================================================================

-- CFTC code of each futures contract (the key used by the CFTC API)
ALTER TABLE dim_commodity ADD COLUMN IF NOT EXISTS cftc_code TEXT;

UPDATE dim_commodity d SET cftc_code = m.code
FROM (VALUES
    ('CL=F', '067651'),   -- WTI crude oil, NYMEX
    ('BZ=F', '06765T'),   -- Brent last day, NYMEX
    ('NG=F', '023651'),   -- Henry Hub natural gas, NYMEX
    ('GC=F', '088691'),   -- Gold, COMEX
    ('HG=F', '085692'),   -- Copper, COMEX
    ('ZC=F', '002602'),   -- Corn, CBOT
    ('ZW=F', '001602'),   -- Wheat (SRW), CBOT
    ('KC=F', '083731'),   -- Coffee C, ICE US
    ('CC=F', '073732'),   -- Cocoa, ICE US
    ('SB=F', '080732')    -- Sugar No. 11, ICE US
) AS m (ticker, code)
WHERE d.ticker = m.ticker AND d.cftc_code IS DISTINCT FROM m.code;

-- Grain: one row per commodity per weekly report (positions as of Tuesday)
CREATE TABLE IF NOT EXISTS fact_cot_positions (
    commodity_id    INTEGER NOT NULL REFERENCES dim_commodity (commodity_id),
    report_date     DATE NOT NULL,
    open_interest   BIGINT NOT NULL,
    prod_long       BIGINT,          -- producers / merchants / processors / users (hedgers)
    prod_short      BIGINT,
    swap_long       BIGINT,          -- swap dealers (banks)
    swap_short      BIGINT,
    mm_long         BIGINT,          -- managed money (hedge funds, CTAs): the "speculators"
    mm_short        BIGINT,
    mm_spread       BIGINT,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (commodity_id, report_date)
);

-- Analyst view: net speculative positioning and its weekly change
CREATE OR REPLACE VIEW v_cot_net AS
SELECT
    d.ticker,
    d.name,
    c.report_date,
    c.open_interest,
    c.mm_long - c.mm_short                                                 AS mm_net,
    round(100.0 * (c.mm_long - c.mm_short) / NULLIF(c.open_interest, 0), 2) AS mm_net_pct_oi,
    (c.mm_long - c.mm_short)
        - LAG(c.mm_long - c.mm_short) OVER (PARTITION BY c.commodity_id ORDER BY c.report_date) AS mm_net_change,
    c.prod_long - c.prod_short                                             AS producers_net
FROM fact_cot_positions c
JOIN dim_commodity d USING (commodity_id);
