# Narrative Engine Specification: Meme Detection, Token Matching & Schema

**Package:** `packages/narrative/`  
**Purpose:** Detect emerging viral internet narratives, link them to authentic on-chain Solana tokens, and output a filtered watchlist for strategy consumption.

> Numbers marked **(provisional)** are placeholders. Calibrate them from recorder data before the gate in [`RULES.md`](RULES.md) is run, and log the change in `docs/experiments/`.

---

## 1. System Overview & Pipeline

The Narrative Engine operates on five decoupled steps. Only Step 5 emits data to the trading system.

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  1. Collect │ ──► │  2. Detect  │ ──► │  3. Match   │ ──► │   4. Rank   │ ──► │  5. Output  │
│ Social/Meme │     │ Clustering  │     │ Token Link  │     │ Gatekeeper  │     │  Watchlist  │
│  Payloads   │     │ & Velocity  │     │ & Resolving │     │ & Liquidity │     │ (No Direct  │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘     │    Buys)    │
                                                                                └─────────────┘
```

- **Step 1 (Collect):** Ingest raw social feeds (Telegram channels, Reddit) and DEX metadata streams.
- **Step 2 (Detect):** Clean text, generate embeddings, cluster into distinct narratives, and compute velocity/cross-platform spread.
- **Step 3 (Match):** Map detected narratives to on-chain tokens using fuzzy, semantic, and on-chain verification heuristics.
- **Step 4 (Rank):** Apply deterministic gatekeeper filters (liquidity, authorities, concentration) and calculate final confidence.
- **Step 5 (Output):** Publish qualified candidates to `narrative_watchlist` for consumption by `packages/strategies/`.

**Point-in-time rule:** every decision uses only data recorded at or before its `decided_at`. Nothing is updated in place; changes are new rows (see Section 6).

---

## 2. Ingestion & Collectors (Step 1)

### v1 Data Channels
1. **On-Chain / DEX Metadata Streams (DEXScreener / Pump.fun):**
   - New token deployment metadata (ticker, name, description, social links) and attention signals such as boost/trending velocity.
   - Serves as the candidate pool for Step 3 and often leads external social platforms.
2. **Telegram Channels:**
   - Public meme-trading and trend channels, collected via MTProto client (`Telethon` or `Pyrogram`) with read-only accounts.
   - **Risk:** userbot accounts can be rate-limited or banned and may conflict with Telegram's ToS. Use a dedicated account, read public channels only, and treat the feed as replaceable.
3. **Reddit (targeted subreddits):**
   - e.g. `r/memes`, `r/dankmemes`, `r/solana`, monitored for post velocity and upvote momentum.
   - Subject to API terms and rate limits; budget for them.

### Deferred (not in v1)
Google Trends, YouTube, TikTok and X. They are brittle, rate-limited or costly. Add one only after the recorder and backtester are working and the narrative gate justifies it.

### Ingestion Invariants
- **Raw Payload Immutability:** The raw API or scraper payload is stored unparsed in `raw_social_events.raw_payload`. If parsing or embedding models change, the raw data can be reprocessed without loss.
- **Heartbeat & Gap Detection:** Every collector emits a heartbeat every 60 seconds. Markets run 24/7, so the thresholds are always on: no new messages for 15 minutes is a warning and 30 minutes is critical. Each gap is written to `collector_gaps` so research can exclude or flag the affected windows.

---

## 3. Narrative Detection & Clustering (Step 2)

1. **Text Normalization:**
   - Strip URLs, user handles, spam hashtags, and cashtags (`$XYZ`) to isolate semantic narrative content.
2. **Embedding Generation:**
   - Fixed model: `text-embedding-3-small` (1536 dimensions). Changing the model means a new embedding column or table, not an overwrite; raw payloads allow re-embedding.
3. **Clustering:**
   - HDBSCAN or Agglomerative Clustering over sliding time windows (1h, 6h, 24h).
4. **Velocity & Cross-Platform Metrics:**
   - Mention Velocity = ΔMentions / Δt
   - Source Diversity = count of unique platforms (Telegram, Reddit, on-chain social links)
   - **Anti-Manipulation Threshold:** A narrative must appear across at least **two independent sources** and pass an author-diversity threshold before advancing to token matching. `author_account_age_days` and per-author concentration are recorded from day one so their predictive value can be tested later.
5. **History:** each recompute of a narrative's metrics is appended to `narrative_snapshots`. `detected_narratives` holds only identity.

---

## 4. Token Matching & Disambiguation Cascade (Step 3)

The central failure mode of meme narrative trading is **copycat flooding**, and matching is adversarial: spoofed tickers, duplicated images, look-alike unicode. Step 3 resolves the "canonical" token deterministically, with hard filters before any similarity ranking.

```
Candidate Tokens from Ingest Layer
               │
               ▼
   [ Stage A: Semantic & Ticker Search ]
   - Normalize unicode (NFKC), strip zero-width characters
   - Exact ticker match, or
   - Fuzzy Levenshtein ratio > 0.85 on token name, or
   - Embedding cosine similarity > 0.80 on description / image hash
               │
               ▼
   [ Stage B: Gatekeeper Hard Safety Filter ]
   - Venue: migrated AMM pool only (Raydium / Meteora / PumpSwap).
     Tokens still on a Pump.fun bonding curve are excluded in v1:
     no LP tokens exist to verify.
   - Mint authority == REVOKED
   - Freeze authority == REVOKED
   - LP Tokens == 100% BURNED or locked >= 30 days
   - Top 10 non-DEX holders <= 30% of supply
   - Pool Age >= 15 minutes (avoids initial block sniper PVP)
   - Target regime (provisional): liquidity >= $100k, FDV $500k - $10M
               │ (Reject all failing tokens)
               ▼
   [ Stage C: Canonical Disambiguation Score (0-100 pts) ]
   Score = W_link + W_first + W_liquidity + W_holders
```

The target regime is the "second wave / cult formation" band. The engine does not try to snipe launches, because social signals lag them.

### Disambiguation Scoring Breakdown

1. **Social Link Verification (W_link, up to 35 pts):**
   - 35 pts only if verification is **bidirectional**: the token metadata links to the source (viral post, creator account or recognized community channel) **and** a recorded source post or channel references that mint or its creator.
   - 10 pts for a one-way metadata link, because any deployer can write any link.
   - 0 pts otherwise.
2. **First-Mover (W_first, up to 25 pts):**
   - 25 pts for the earliest on-chain mint creation time among tokens that survived Stage B.
   - Scaled down linearly to 0 over a 6-hour window after the earliest.
3. **Liquidity Depth & Organic Volume (W_liquidity, up to 20 pts):**
   - Based on non-removable liquidity depth and 1h swap volume.
4. **Holder Spread (W_holders, up to 20 pts):**
   - High ratio of unique buying wallets to total volume; low Gini coefficient among top 50 holders.

**Resolution Rule:** If the top candidate has Score ≥ **60 (provisional)** and leads the runner-up by ≥ 20 points, it is `is_canonical = TRUE`. Otherwise the match is ambiguous and suppressed. Without any verified link the maximum is 65, so a token with no link can still qualify but only with near-perfect first-mover, liquidity and holder scores; the link evidence is the main differentiator.

**Versioning:** only candidates that exist at `decided_at` are scored. If later copycats or new evidence change the result, write a new `narrative_token_links` row with a higher `version`; never edit the old one. The Gate in `RULES.md` uses the first accepted version.

---

## 5. Ranking & Strategy Watchlist Output (Steps 4 & 5)

Qualified matches are inserted into `narrative_token_links` and published to `narrative_watchlist`.

The payload emitted to `packages/strategies/`. It contains **no control-pair information**: controls are stored separately and are never visible to anything that can trade.
```json
{
  "event_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "timestamp": "2026-11-11T00:00:00Z",
  "narrative": {
    "name": "viral_meme_topic",
    "velocity_score": 8.42,
    "source_diversity": 3
  },
  "token": {
    "mint": "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU",
    "symbol": "MEME",
    "pool_address": "8sZT...34pQ",
    "liquidity_usd": 65420.00,
    "pool_age_hours": 3.5,
    "canonical_confidence": 0.88
  }
}
```
`canonical_confidence` = Score / 100.

---

## 6. Database Schema (PostgreSQL + pgvector; TimescaleDB for `token_snapshots`)

```sql
-- Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "vector";
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 1. Raw Ingested Social Events (append-only)
CREATE TABLE raw_social_events (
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

CREATE INDEX idx_raw_social_recorded ON raw_social_events (recorded_at DESC);
CREATE INDEX idx_raw_social_source ON raw_social_events (source, channel_or_sub);

-- 1b. Collector gaps (so research can exclude holes in the record)
CREATE TABLE collector_gaps (
    id BIGSERIAL PRIMARY KEY,
    source VARCHAR(32) NOT NULL,
    channel_or_sub VARCHAR(128),
    gap_start TIMESTAMPTZ NOT NULL,
    gap_end TIMESTAMPTZ,
    severity VARCHAR(16) NOT NULL             -- 'warning', 'critical'
);

-- 2. Narrative identity (immutable once created)
CREATE TABLE detected_narratives (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    first_detected_at TIMESTAMPTZ NOT NULL,
    canonical_name VARCHAR(128) NOT NULL,
    keywords TEXT[] NOT NULL
);

-- 2b. Narrative state over time (append-only; never UPDATE)
CREATE TABLE narrative_snapshots (
    narrative_id UUID NOT NULL REFERENCES detected_narratives(id),
    snapshot_at TIMESTAMPTZ NOT NULL,
    embedding VECTOR(1536),                   -- text-embedding-3-small
    source_diversity_count INT NOT NULL,
    velocity_score NUMERIC(10, 4) NOT NULL,
    status VARCHAR(32) NOT NULL,              -- 'emerging', 'active', 'decaying'
    PRIMARY KEY (narrative_id, snapshot_at)
);

-- 3. On-Chain Token Snapshots (point-in-time token state)
CREATE TABLE token_snapshots (
    mint_address VARCHAR(44) NOT NULL,
    snapshot_at TIMESTAMPTZ NOT NULL,
    pool_address VARCHAR(44) NOT NULL,
    venue VARCHAR(32) NOT NULL,               -- 'raydium', 'meteora', 'pumpswap', ...
    created_at TIMESTAMPTZ NOT NULL,
    liquidity_usd NUMERIC(16, 2) NOT NULL,
    fdv_usd NUMERIC(18, 2),
    volume_1h_usd NUMERIC(16, 2) NOT NULL,
    holder_count INT NOT NULL,
    top_10_holder_percent NUMERIC(5, 2) NOT NULL,
    mint_authority_revoked BOOLEAN NOT NULL,
    freeze_authority_revoked BOOLEAN NOT NULL,
    lp_burned_or_locked BOOLEAN NOT NULL,
    gatekeeper_passed BOOLEAN NOT NULL,
    PRIMARY KEY (mint_address, snapshot_at)
);
SELECT create_hypertable('token_snapshots', 'snapshot_at', if_not_exists => TRUE);

CREATE INDEX idx_token_snapshots_lookup ON token_snapshots (mint_address, snapshot_at DESC);

-- 4. Narrative-to-Token Link Decisions (append-only, versioned)
CREATE TABLE narrative_token_links (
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

CREATE INDEX idx_links_narrative ON narrative_token_links (narrative_id, decided_at DESC);
CREATE INDEX idx_links_mint ON narrative_token_links (mint_address);

-- 5. Gate N-1 control pairs (research only; never exposed to strategies)
CREATE TABLE gate_control_pairs (
    link_id BIGINT PRIMARY KEY REFERENCES narrative_token_links(id),
    control_mint VARCHAR(44) NOT NULL,
    selected_at TIMESTAMPTZ NOT NULL,
    match_quality JSONB NOT NULL              -- liquidity/age/volume deltas
);
```

---

## 7. Point-in-Time Counterfactual Pair Generator

To satisfy **Gate N-1** in [`RULES.md`](RULES.md), a control token is selected when a link is accepted, using only snapshots recorded at or before `decided_at`.

```python
def select_control_pair(candidate: TokenSnapshot, link_id: int, decided_at, db) -> str | None:
    """
    Pick a token with no narrative link whose state at decided_at matches the
    candidate on venue, liquidity, pool age and 1h volume. Returns None if no
    acceptable match exists; unmatched candidates are excluded from the gate.
    """
    query = """
        SELECT ts.mint_address
        FROM token_snapshots ts
        WHERE ts.snapshot_at <= :decided_at
          AND ts.snapshot_at >  :decided_at - INTERVAL '5 minutes'
          AND ts.mint_address <> :candidate_mint                 -- never the candidate
          AND ts.gatekeeper_passed = TRUE
          AND ts.venue = :venue                                  -- same venue
          AND ts.liquidity_usd BETWEEN :liq * 0.8 AND :liq * 1.2 -- +/- 20%
          AND ts.created_at BETWEEN :decided_at - :age * 1.25
                                AND :decided_at - :age * 0.75    -- +/- 25% age
          AND ts.volume_1h_usd BETWEEN :vol * 0.7 AND :vol * 1.3 -- volume bracket
          AND ts.mint_address NOT IN (
              SELECT mint_address FROM narrative_token_links
              WHERE decided_at <= :decided_at                    -- no look-ahead
                AND decided_at >= :decided_at - INTERVAL '7 days'
          )
          AND ts.mint_address NOT IN (
              SELECT control_mint FROM gate_control_pairs          -- no control reuse
          )
        ORDER BY ABS(ts.liquidity_usd - :liq) ASC,
                 ABS(ts.volume_1h_usd - :vol) ASC
        LIMIT 1;
    """
    # Parameters: candidate mint, venue, liquidity, 1h volume and pool age
    # (decided_at - created_at). On a hit, insert into gate_control_pairs
    # with match_quality deltas. On a miss, record the candidate as unmatched.
    ...
```

Contamination check: when a control is selected, also confirm there is no mention of its mint or ticker in `raw_social_events` in the prior 24h. Controls that later receive a narrative link inside the evaluation window are flagged and analysed as a sensitivity case.
