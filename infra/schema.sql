-- Trading OS Database Schema (PostgreSQL + pgvector)
-- Derived from docs/NARRATIVE_SPEC.md §6 and docs/RULES.md

-- Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "vector";

-- 1. Raw Ingested Social Events (append-only)
CREATE TABLE IF NOT EXISTS raw_social_events (
    id BIGSERIAL PRIMARY KEY,
    source VARCHAR(32) NOT NULL,              -- 'telegram', 'reddit', 'dex_stream'
    channel_or_sub VARCHAR(128) NOT NULL,
    external_id VARCHAR(256) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event_timestamp TIMESTAMPTZ NOT NULL,
    raw_payload JSONB NOT NULL,               -- Immutable original payload
    text_content TEXT,
    author_id VARCHAR(128),
    author_account_age_days INT,
    engagement_metrics JSONB,                 -- {upvotes, views, shares, replies}
    UNIQUE (source, external_id)
);

CREATE INDEX IF NOT EXISTS idx_raw_social_recorded ON raw_social_events (recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_raw_social_source ON raw_social_events (source, channel_or_sub);

-- 1b. Collector gaps (so research can exclude holes in the record)
CREATE TABLE IF NOT EXISTS collector_gaps (
    id BIGSERIAL PRIMARY KEY,
    source VARCHAR(32) NOT NULL,
    channel_or_sub VARCHAR(128),
    gap_start TIMESTAMPTZ NOT NULL,
    gap_end TIMESTAMPTZ,
    severity VARCHAR(16) NOT NULL             -- 'warning', 'critical'
);

CREATE INDEX IF NOT EXISTS idx_collector_gaps_source ON collector_gaps (source, gap_start DESC);

-- 2. Narrative identity (immutable once created)
CREATE TABLE IF NOT EXISTS detected_narratives (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    first_detected_at TIMESTAMPTZ NOT NULL,
    canonical_name VARCHAR(128) NOT NULL,
    keywords TEXT[] NOT NULL
);

-- 2b. Narrative state over time (append-only; never UPDATE)
CREATE TABLE IF NOT EXISTS narrative_snapshots (
    narrative_id UUID NOT NULL REFERENCES detected_narratives(id),
    snapshot_at TIMESTAMPTZ NOT NULL,
    embedding VECTOR(1536),                   -- text-embedding-3-small
    source_diversity_count INT NOT NULL,
    velocity_score NUMERIC(10, 4) NOT NULL,
    status VARCHAR(32) NOT NULL,              -- 'emerging', 'active', 'decaying'
    PRIMARY KEY (narrative_id, snapshot_at)
);

-- 3. Tracked Tokens (Migration & Discovery Registry)
CREATE TABLE IF NOT EXISTS tracked_tokens (
    mint_address VARCHAR(44) PRIMARY KEY,
    pool_address VARCHAR(44) NOT NULL,
    venue VARCHAR(32) NOT NULL,               -- 'raydium', 'meteora', 'pumpswap'
    symbol VARCHAR(32),
    name VARCHAR(128),
    migrated_at TIMESTAMPTZ NOT NULL,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status VARCHAR(32) NOT NULL DEFAULT 'tracking', -- 'tracking', 'completed', 'dead'
    stop_tracking_at TIMESTAMPTZ NOT NULL,
    initial_liquidity_usd NUMERIC(16, 2),
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_tracked_tokens_status ON tracked_tokens (status);
CREATE INDEX IF NOT EXISTS idx_tracked_tokens_stop ON tracked_tokens (stop_tracking_at);

-- 4. On-Chain Token Snapshots (point-in-time token state, zero-survivorship bias)
CREATE TABLE IF NOT EXISTS token_snapshots (
    mint_address VARCHAR(44) NOT NULL,
    snapshot_at TIMESTAMPTZ NOT NULL,
    pool_address VARCHAR(44) NOT NULL,
    venue VARCHAR(32) NOT NULL,               -- 'raydium', 'meteora', 'pumpswap', ...
    created_at TIMESTAMPTZ NOT NULL,
    price_usd NUMERIC(24, 10),
    liquidity_usd NUMERIC(16, 2) NOT NULL,
    fdv_usd NUMERIC(18, 2),
    volume_1h_usd NUMERIC(16, 2) NOT NULL,
    volume_5m_usd NUMERIC(16, 2),
    reserve_base NUMERIC(28, 6),
    reserve_quote NUMERIC(28, 6),
    buys_5m INT,
    sells_5m INT,
    holder_count INT NOT NULL DEFAULT 0,
    top_10_holder_percent NUMERIC(5, 2) NOT NULL DEFAULT 0,
    mint_authority_revoked BOOLEAN NOT NULL DEFAULT TRUE,
    freeze_authority_revoked BOOLEAN NOT NULL DEFAULT TRUE,
    lp_burned_or_locked BOOLEAN NOT NULL DEFAULT TRUE,
    gatekeeper_passed BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (mint_address, snapshot_at)
);

-- Safe additive migration for existing databases
ALTER TABLE token_snapshots ADD COLUMN IF NOT EXISTS volume_5m_usd NUMERIC(16, 2);
ALTER TABLE token_snapshots ADD COLUMN IF NOT EXISTS reserve_base NUMERIC(28, 6);
ALTER TABLE token_snapshots ADD COLUMN IF NOT EXISTS reserve_quote NUMERIC(28, 6);
ALTER TABLE token_snapshots ADD COLUMN IF NOT EXISTS buys_5m INT;
ALTER TABLE token_snapshots ADD COLUMN IF NOT EXISTS sells_5m INT;

CREATE INDEX IF NOT EXISTS idx_token_snapshots_lookup ON token_snapshots (mint_address, snapshot_at DESC);
CREATE INDEX IF NOT EXISTS idx_token_snapshots_time ON token_snapshots (snapshot_at DESC);

-- Optional TimescaleDB hypertable if extension exists
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb') THEN
        BEGIN
            CREATE EXTENSION IF NOT EXISTS timescaledb;
            PERFORM create_hypertable('token_snapshots', 'snapshot_at', if_not_exists => TRUE);
        EXCEPTION WHEN OTHERS THEN
            NULL; -- Continue with standard partitioned/indexed Postgres table
        END;
    END IF;
END $$;

-- 5. Narrative-to-Token Link Decisions (append-only, versioned)
CREATE TABLE IF NOT EXISTS narrative_token_links (
    id BIGSERIAL PRIMARY KEY,
    narrative_id UUID NOT NULL REFERENCES detected_narratives(id),
    mint_address VARCHAR(44) NOT NULL,
    version INT NOT NULL DEFAULT 1,
    decided_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    score SMALLINT NOT NULL,                  -- 0-100 disambiguation score
    match_rationale JSONB NOT NULL,           -- per-component breakdown
    is_canonical BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (narrative_id, mint_address, version)
);

CREATE INDEX IF NOT EXISTS idx_links_narrative ON narrative_token_links (narrative_id, decided_at DESC);
CREATE INDEX IF NOT EXISTS idx_links_mint ON narrative_token_links (mint_address);

-- 6. Gate N-1 control pairs (research only; never exposed to strategies)
CREATE TABLE IF NOT EXISTS gate_control_pairs (
    link_id BIGINT PRIMARY KEY REFERENCES narrative_token_links(id),
    control_mint VARCHAR(44) NOT NULL,
    selected_at TIMESTAMPTZ NOT NULL,
    match_quality JSONB NOT NULL              -- liquidity/age/volume deltas
);

-- 7. Paper & Live Positions (Bot 3 Execution & Smart Exit Watcher)
CREATE TABLE IF NOT EXISTS positions (
    id BIGSERIAL PRIMARY KEY,
    mint_address VARCHAR(44) NOT NULL,
    pool_address VARCHAR(44),
    symbol VARCHAR(32),
    venue VARCHAR(32),
    mode VARCHAR(16) NOT NULL DEFAULT 'paper', -- 'paper', 'live'
    strategy VARCHAR(32) NOT NULL,             -- 'exp-002', 'manual_tg'
    status VARCHAR(16) NOT NULL DEFAULT 'open',-- 'open', 'closed'
    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    entry_sol NUMERIC(14, 6) NOT NULL,
    remaining_pct NUMERIC(5, 2) NOT NULL DEFAULT 100.00,
    entry_price_usd NUMERIC(24, 10) NOT NULL,
    entry_liquidity_usd NUMERIC(16, 2) NOT NULL,
    peak_price_usd NUMERIC(24, 10) NOT NULL,
    peak_liquidity_usd NUMERIC(16, 2) NOT NULL,
    last_price_usd NUMERIC(24, 10) NOT NULL,
    last_liquidity_usd NUMERIC(16, 2) NOT NULL,
    tp1_taken BOOLEAN NOT NULL DEFAULT FALSE,
    tp2_taken BOOLEAN NOT NULL DEFAULT FALSE,
    realized_sol NUMERIC(14, 6) NOT NULL DEFAULT 0,
    net_pnl_pct NUMERIC(10, 2),
    exit_reason VARCHAR(64),
    exit_metrics JSONB,
    -- Experiment cohort label. Rows from before the exit-timing/pricing fixes are 'v0-pre-fix'; the
    -- default is deliberately the OLD label so a stale worker can never write into a clean cohort.
    cohort VARCHAR(32) NOT NULL DEFAULT 'v0-pre-fix'
);

CREATE INDEX IF NOT EXISTS idx_positions_status ON positions (status, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_positions_cohort ON positions (cohort, strategy);
CREATE INDEX IF NOT EXISTS idx_positions_mint ON positions (mint_address, status);

-- 8. Position Lifecycle Events (partial TPs, trailing stops, rug escapes)
CREATE TABLE IF NOT EXISTS position_events (
    id BIGSERIAL PRIMARY KEY,
    position_id BIGINT NOT NULL REFERENCES positions(id),
    event_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    event_type VARCHAR(32) NOT NULL,
    sold_pct NUMERIC(5, 2) NOT NULL DEFAULT 0,
    price_usd NUMERIC(24, 10) NOT NULL,
    liquidity_usd NUMERIC(16, 2) NOT NULL,
    sol_value NUMERIC(14, 6) NOT NULL DEFAULT 0,
    reason TEXT NOT NULL,
    metrics JSONB
);

CREATE INDEX IF NOT EXISTS idx_position_events_pos ON position_events (position_id, event_at ASC);

-- Safe additive column for exact raw token balance (used for live Jupiter reverse quotes)
ALTER TABLE positions ADD COLUMN IF NOT EXISTS raw_tokens_held NUMERIC(36, 0);

-- 9. Stage 4 Paper-Fill Realism & Latency Telemetry (T+0s, T+5s, T+15s + Jupiter vs Constant-Product Impact)
CREATE TABLE IF NOT EXISTS paper_fills (
    id BIGSERIAL PRIMARY KEY,
    position_id BIGINT REFERENCES positions(id),
    mint_address VARCHAR(44) NOT NULL,
    strategy VARCHAR(32) NOT NULL,
    side VARCHAR(8) NOT NULL,                  -- 'BUY', 'SELL'
    sol_amount NUMERIC(14, 6) NOT NULL,
    trigger_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    price_t0_usd NUMERIC(24, 10),
    price_t5s_usd NUMERIC(24, 10),
    price_t15s_usd NUMERIC(24, 10),
    liquidity_usd NUMERIC(16, 2),
    jupiter_quoted_impact_pct NUMERIC(8, 4),
    cp_modeled_impact_pct NUMERIC(8, 4),
    latency_drift_5s_pct NUMERIC(8, 4),
    latency_drift_15s_pct NUMERIC(8, 4),
    fill_ok BOOLEAN NOT NULL DEFAULT TRUE,
    notes TEXT
);

CREATE INDEX IF NOT EXISTS idx_paper_fills_pos ON paper_fills (position_id, trigger_at DESC);

-- 10. GeckoTerminal 1-Minute OHLCV Pool Candles (PROTOCOL.md §2: source='live' vs 'backfill')
CREATE TABLE IF NOT EXISTS pool_candles_1m (
    pool_address VARCHAR(44) NOT NULL,
    mint_address VARCHAR(44) NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    open NUMERIC(24, 10) NOT NULL,
    high NUMERIC(24, 10) NOT NULL,
    low NUMERIC(24, 10) NOT NULL,
    close NUMERIC(24, 10) NOT NULL,
    volume_usd NUMERIC(18, 2) NOT NULL DEFAULT 0,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(16) NOT NULL DEFAULT 'live', -- 'live' (valid evidence) | 'backfill' (debug only)
    PRIMARY KEY (pool_address, bucket_start)
);

CREATE INDEX IF NOT EXISTS idx_pool_candles_1m_mint ON pool_candles_1m (mint_address, bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_pool_candles_1m_source ON pool_candles_1m (source, bucket_start DESC);

-- 11. GeckoTerminal Pool Trades (fast tier & open positions; immutable on-chain facts)
CREATE TABLE IF NOT EXISTS pool_trades (
    pool_address VARCHAR(44) NOT NULL,
    tx_signature VARCHAR(128) NOT NULL,
    block_timestamp TIMESTAMPTZ NOT NULL,
    side VARCHAR(8) NOT NULL,                   -- 'buy' | 'sell'
    price_usd NUMERIC(24, 10) NOT NULL,
    volume_usd NUMERIC(18, 2) NOT NULL DEFAULT 0,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(16) NOT NULL DEFAULT 'live', -- 'live' | 'backfill'
    PRIMARY KEY (pool_address, tx_signature)
);

CREATE INDEX IF NOT EXISTS idx_pool_trades_pool_time ON pool_trades (pool_address, block_timestamp DESC);

-- ============================================================================
-- Phase 2: On-Chain Swap Capture, Candles, Checkpoints & Pool State Reserves
-- Provenance invariant (PROTOCOL.md §2): source IN ('live', 'recovered', 'derived')
-- ============================================================================

-- 12. Raw On-Chain Executed Swap Events (immutable; ON CONFLICT DO NOTHING)
CREATE TABLE IF NOT EXISTS swap_events (
    signature VARCHAR(128) NOT NULL,
    slot BIGINT NOT NULL,
    tx_index INT NOT NULL,
    instruction_index INT NOT NULL,
    event_index INT NOT NULL,
    block_time TIMESTAMPTZ,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    pool_address VARCHAR(44) NOT NULL,
    program_id VARCHAR(44) NOT NULL,
    base_mint VARCHAR(44) NOT NULL,
    quote_mint VARCHAR(44) NOT NULL,
    side VARCHAR(8) NOT NULL CHECK (side IN ('buy', 'sell')),
    base_amount NUMERIC(32, 10) NOT NULL,
    quote_amount NUMERIC(32, 10) NOT NULL,
    price_quote NUMERIC(30, 14) NOT NULL,
    price_usd NUMERIC(30, 14),
    price_usd_source VARCHAR(64) NOT NULL DEFAULT 'unavailable',
    commitment VARCHAR(16) NOT NULL CHECK (commitment IN ('processed', 'confirmed', 'finalized')),
    source VARCHAR(16) NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'recovered', 'derived')),
    PRIMARY KEY (signature, instruction_index, event_index)
);

CREATE INDEX IF NOT EXISTS idx_swap_events_pool_block_time
    ON swap_events (pool_address, block_time DESC);
CREATE INDEX IF NOT EXISTS idx_swap_events_pool_det_order
    ON swap_events (pool_address, slot ASC, tx_index ASC, instruction_index ASC, event_index ASC);
CREATE INDEX IF NOT EXISTS idx_swap_events_slot
    ON swap_events (slot DESC);
CREATE INDEX IF NOT EXISTS idx_swap_events_source
    ON swap_events (source, block_time DESC);

-- 13. On-Chain Derived 1-Minute Candles (rebuildable deterministically from swap_events)
CREATE TABLE IF NOT EXISTS onchain_candles_1m (
    pool_address VARCHAR(44) NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    open NUMERIC(30, 14) NOT NULL,
    high NUMERIC(30, 14) NOT NULL,
    low NUMERIC(30, 14) NOT NULL,
    close NUMERIC(30, 14) NOT NULL,
    volume_base NUMERIC(32, 10) NOT NULL DEFAULT 0,
    volume_quote_usd NUMERIC(20, 4) NOT NULL DEFAULT 0,
    trade_count INT NOT NULL DEFAULT 0,
    first_slot BIGINT NOT NULL,
    last_slot BIGINT NOT NULL,
    source VARCHAR(16) NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'recovered', 'derived')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_complete BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (pool_address, bucket_start)
);

CREATE INDEX IF NOT EXISTS idx_onchain_candles_1m_bucket
    ON onchain_candles_1m (bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_onchain_candles_1m_source
    ON onchain_candles_1m (source, bucket_start DESC);

-- 14. On-Chain Derived 5-Minute Candles (rebuildable deterministically from swap_events)
CREATE TABLE IF NOT EXISTS onchain_candles_5m (
    pool_address VARCHAR(44) NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    open NUMERIC(30, 14) NOT NULL,
    high NUMERIC(30, 14) NOT NULL,
    low NUMERIC(30, 14) NOT NULL,
    close NUMERIC(30, 14) NOT NULL,
    volume_base NUMERIC(32, 10) NOT NULL DEFAULT 0,
    volume_quote_usd NUMERIC(20, 4) NOT NULL DEFAULT 0,
    trade_count INT NOT NULL DEFAULT 0,
    first_slot BIGINT NOT NULL,
    last_slot BIGINT NOT NULL,
    source VARCHAR(16) NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'recovered', 'derived')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_complete BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (pool_address, bucket_start)
);

CREATE INDEX IF NOT EXISTS idx_onchain_candles_5m_bucket
    ON onchain_candles_5m (bucket_start DESC);
CREATE INDEX IF NOT EXISTS idx_onchain_candles_5m_source
    ON onchain_candles_5m (source, bucket_start DESC);

-- 15. Stream Ingestion Checkpoints (persisted last processed slot per stream)
CREATE TABLE IF NOT EXISTS stream_checkpoints (
    stream_name VARCHAR(64) PRIMARY KEY,
    last_slot BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(16) NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'recovered', 'derived'))
);

-- 16. Pool State / Reserve Observations (inputs for slippage modeling in Phase 4)
CREATE TABLE IF NOT EXISTS pool_state_observations (
    pool_address VARCHAR(44) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    slot BIGINT NOT NULL,
    base_reserve NUMERIC(32, 10),
    quote_reserve NUMERIC(32, 10),
    reserve_status VARCHAR(32) NOT NULL DEFAULT 'ok',
    active_bin_id INT,
    source VARCHAR(16) NOT NULL DEFAULT 'live' CHECK (source IN ('live', 'recovered', 'derived')),
    PRIMARY KEY (pool_address, observed_at, slot)
);

CREATE INDEX IF NOT EXISTS idx_pool_state_obs_pool_time
    ON pool_state_observations (pool_address, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_pool_state_obs_slot
    ON pool_state_observations (slot DESC);

-- 17. Closed-Candle Revision Audit Log (Phase 3 invariant: never rewrite a closed candle silently)
CREATE TABLE IF NOT EXISTS onchain_candle_revisions (
    id BIGSERIAL PRIMARY KEY,
    table_name VARCHAR(32) NOT NULL CHECK (table_name IN ('onchain_candles_1m', 'onchain_candles_5m')),
    pool_address VARCHAR(44) NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    previous_values JSONB NOT NULL,
    new_values JSONB NOT NULL,
    reason VARCHAR(64) NOT NULL DEFAULT 'rebuild',
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_onchain_candle_revisions_lookup
    ON onchain_candle_revisions (table_name, pool_address, bucket_start DESC);

-- ============================================================================
-- Trading OS Gateway: Bot Settings, Limit Orders, Watchlist & Wallet Copy Tracker
-- ============================================================================

-- 18. Per-chat Trading OS bot settings (presets, slippage, Jito tip, auto-buy)
CREATE TABLE IF NOT EXISTS bot_settings (
    chat_id VARCHAR(64) PRIMARY KEY,
    buy_presets_sol JSONB NOT NULL DEFAULT '[0.05, 0.1, 0.25, 0.5]'::jsonb,
    sell_presets_pct JSONB NOT NULL DEFAULT '[25, 50, 100]'::jsonb,
    slippage_bps INT NOT NULL DEFAULT 250,
    jito_tip_sol NUMERIC(10, 6) NOT NULL DEFAULT 0.001,
    auto_buy_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    auto_buy_sol NUMERIC(10, 6) NOT NULL DEFAULT 0.1,
    default_tp_pct NUMERIC(8, 2),
    default_sl_pct NUMERIC(8, 2),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 19. Limit orders (Dip Buys, Take-Profits, Stop-Losses)
CREATE TABLE IF NOT EXISTS limit_orders (
    id BIGSERIAL PRIMARY KEY,
    chat_id VARCHAR(64) NOT NULL,
    mint_address VARCHAR(44) NOT NULL,
    pool_address VARCHAR(44),
    symbol VARCHAR(32) NOT NULL,
    venue VARCHAR(32) NOT NULL DEFAULT 'unknown',
    order_type VARCHAR(24) NOT NULL CHECK (order_type IN ('BUY_DIP', 'TAKE_PROFIT', 'STOP_LOSS')),
    target_price_usd NUMERIC(24, 10) NOT NULL,
    sol_amount NUMERIC(14, 6),
    sell_pct NUMERIC(5, 2),
    position_id BIGINT REFERENCES positions(id),
    slippage_bps INT NOT NULL DEFAULT 250,
    status VARCHAR(16) NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'triggered', 'filled', 'cancelled', 'failed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ,
    triggered_at TIMESTAMPTZ,
    notes TEXT
);

CREATE INDEX IF NOT EXISTS idx_limit_orders_status ON limit_orders (status, mint_address);
CREATE INDEX IF NOT EXISTS idx_limit_orders_chat ON limit_orders (chat_id, status, created_at DESC);

-- 20. Token Watchlist & Price / Gatekeeper Alerts
CREATE TABLE IF NOT EXISTS token_watchlist (
    chat_id VARCHAR(64) NOT NULL,
    mint_address VARCHAR(44) NOT NULL,
    symbol VARCHAR(32) NOT NULL,
    pool_address VARCHAR(44),
    venue VARCHAR(32) NOT NULL DEFAULT 'unknown',
    alert_above_usd NUMERIC(24, 10),
    alert_below_usd NUMERIC(24, 10),
    alert_on_gk_pass BOOLEAN NOT NULL DEFAULT FALSE,
    added_price_usd NUMERIC(24, 10) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_alerted_at TIMESTAMPTZ,
    PRIMARY KEY (chat_id, mint_address)
);

-- 21. Watched / Smart-Money Wallets for Copy-Trade Alerts & Gatekeeper-Gated Copy Buys
CREATE TABLE IF NOT EXISTS watched_wallets (
    chat_id VARCHAR(64) NOT NULL,
    wallet_address VARCHAR(44) NOT NULL,
    label VARCHAR(64) NOT NULL,
    copy_buy_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    copy_sol_amount NUMERIC(14, 6) NOT NULL DEFAULT 0.1,
    last_signature VARCHAR(128),
    last_checked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chat_id, wallet_address)
);

-- ============================================================================
-- Deterministic Risk Engine (packages/risk/) & Predictive Shield (packages/shield/)
-- ============================================================================

-- 22. Persisted Risk Engine State per mode ('paper' | 'live')
CREATE TABLE IF NOT EXISTS risk_state (
    mode VARCHAR(16) PRIMARY KEY CHECK (mode IN ('paper', 'live')),
    working_capital_sol NUMERIC(14, 6) NOT NULL DEFAULT 10.0,
    peak_equity_sol NUMERIC(14, 6) NOT NULL DEFAULT 10.0,
    day_start_equity_sol NUMERIC(14, 6) NOT NULL DEFAULT 10.0,
    day_start_date DATE NOT NULL DEFAULT CURRENT_DATE,
    halted_until TIMESTAMPTZ,
    kill_switch_active BOOLEAN NOT NULL DEFAULT FALSE,
    kill_switch_reason TEXT,
    total_swept_sol NUMERIC(14, 6) NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 23. Immutable Risk Audit Events (halts, kill switches, manual unlocks, sweeps, rejections)
CREATE TABLE IF NOT EXISTS risk_events (
    id BIGSERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    mode VARCHAR(16) NOT NULL CHECK (mode IN ('paper', 'live')),
    event_type VARCHAR(48) NOT NULL,
    sleeve VARCHAR(24),
    details JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_risk_events_time ON risk_events (created_at DESC);

-- 24. Predictive Shield Model Registry (Champion / Challenger walk-forward weights)
CREATE TABLE IF NOT EXISTS shield_models (
    model_version VARCHAR(64) PRIMARY KEY,
    trained_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status VARCHAR(24) NOT NULL CHECK (status IN ('challenger', 'champion', 'retired')),
    train_samples INT NOT NULL,
    oos_samples INT NOT NULL,
    metrics JSONB NOT NULL,
    incumbent_metrics JSONB,
    deltas JSONB,
    cadence_hours NUMERIC(8, 2),
    artifact_path TEXT NOT NULL
);

ALTER TABLE shield_models ADD COLUMN IF NOT EXISTS incumbent_metrics JSONB;
ALTER TABLE shield_models ADD COLUMN IF NOT EXISTS deltas JSONB;
ALTER TABLE shield_models ADD COLUMN IF NOT EXISTS cadence_hours NUMERIC(8, 2);

-- 25. Point-in-Time Predictive Shield Scores (for self-learning audit & outcomes)
CREATE TABLE IF NOT EXISTS shield_predictions (
    id BIGSERIAL PRIMARY KEY,
    mint_address VARCHAR(44) NOT NULL,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    model_version VARCHAR(64) NOT NULL,
    context VARCHAR(24) NOT NULL CHECK (context IN ('pre_entry', 'mid_trade')),
    p_rug NUMERIC(6, 4) NOT NULL,
    p_dump_5m NUMERIC(6, 4) NOT NULL,
    p_winner_2x NUMERIC(6, 4) NOT NULL,
    features JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shield_predictions_mint ON shield_predictions (mint_address, scored_at DESC);

-- 26. Isolated EXP-001 Smart-Money Wallet Cursors (never collides with watched_wallets copy-trade cursors)
CREATE TABLE IF NOT EXISTS exp001_wallet_cursors (
    wallet_address VARCHAR(44) PRIMARY KEY,
    last_signature VARCHAR(128),
    source VARCHAR(32) NOT NULL DEFAULT 'curated',
    avg_6h_return NUMERIC(10, 4),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 27. Counterfactual Gatekeeper Flag Audit Log (learns which flags predict rugs vs. false positives)
CREATE TABLE IF NOT EXISTS gatekeeper_audits (
    id BIGSERIAL PRIMARY KEY,
    mint_address VARCHAR(44) NOT NULL,
    pool_address VARCHAR(44),
    source VARCHAR(32) NOT NULL DEFAULT 'manual_tg',
    passed BOOLEAN NOT NULL,
    price_usd_at_audit NUMERIC(24, 10),
    liquidity_usd_at_audit NUMERIC(16, 2),
    failure_flags TEXT[] NOT NULL DEFAULT '{}',
    warning_flags TEXT[] NOT NULL DEFAULT '{}',
    latency_ms INT,
    audited_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gatekeeper_audits_mint ON gatekeeper_audits (mint_address, audited_at DESC);
CREATE INDEX IF NOT EXISTS idx_gatekeeper_audits_time ON gatekeeper_audits (audited_at DESC);
