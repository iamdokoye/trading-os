"""Configuration for the Stage 1 Live Point-in-Time Recorder."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent.parent
load_dotenv(ROOT_DIR / ".env")


@dataclass(frozen=True)
class RecorderConfig:
    # Database & Redis
    database_url: str = os.getenv("DATABASE_URL", "postgresql:///trading_os")
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    # Solana RPC
    rpc_url: str = os.getenv("PUBLICNODE_RPC_URL", "https://solana-rpc.publicnode.com")
    rpc_api_key: str = os.getenv("PUBLICNODE_API_KEY", "")
    rpc_auth_header: str = os.getenv("PUBLICNODE_AUTH_HEADER", "")

    # Ingestion streams
    pumpportal_ws_url: str = os.getenv("PUMPPORTAL_WS_URL", "wss://pumpportal.fun/api/data")

    # Snapshot cadence & horizon (15s resolution captures intra-minute peaks & true 5m bars for EXP-002)
    snapshot_interval_seconds: int = int(os.getenv("SNAPSHOT_INTERVAL_SECONDS", "15"))
    tracking_duration_hours: int = int(os.getenv("TRACKING_DURATION_HOURS", "24"))

    # Gatekeeper calibrated threshold (calibrated from EXP-002 migration cohort: ~$12k–$15k graduation depth)
    min_liquidity_usd: float = float(os.getenv("MIN_LIQUIDITY_USD", "12000.0"))
    max_top10_concentration_pct: float = float(os.getenv("MAX_TOP10_CONCENTRATION_PCT", "30.0"))

    # GeckoTerminal OHLCV & Trades Collector (packages/recorder/gt_collector.py; cross-check role)
    gt_base_url: str = os.getenv("GT_BASE_URL", "https://api.geckoterminal.com/api/v2")
    gt_max_calls_per_min: int = int(os.getenv("GT_MAX_CALLS_PER_MIN", "10"))
    gt_429_min_cooldown_seconds: float = float(os.getenv("GT_429_MIN_COOLDOWN_SECONDS", "30.0"))
    gt_fast_interval_seconds: int = int(os.getenv("GT_FAST_INTERVAL_SECONDS", "90"))
    gt_slow_interval_seconds: int = int(os.getenv("GT_SLOW_INTERVAL_SECONDS", "1200"))
    gt_fast_candle_limit: int = int(os.getenv("GT_FAST_CANDLE_LIMIT", "5"))
    gt_slow_candle_limit: int = int(os.getenv("GT_SLOW_CANDLE_LIMIT", "45"))
    gt_trades_interval_seconds: int = int(os.getenv("GT_TRADES_INTERVAL_SECONDS", "120"))
    gt_recent_trigger_window_minutes: int = int(os.getenv("GT_RECENT_TRIGGER_WINDOW_MINUTES", "30"))
    gt_fast_dd_min: float = float(os.getenv("GT_FAST_DD_MIN", "0.30"))
    gt_fast_dd_max: float = float(os.getenv("GT_FAST_DD_MAX", "0.70"))

    # Phase 3: Yellowstone gRPC Live Swap Ingestion & On-Chain Candle Engine (default OFF)
    yellowstone_ingest_enabled: bool = (
        os.getenv("YELLOWSTONE_INGEST_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on")
    )
    grpc_host: str = os.getenv("GRPC_HOST", "solana-yellowstone-grpc.publicnode.com:443")
    grpc_api_key: str = os.getenv("YELLOWSTONE_API_KEY") or os.getenv("PUBLICNODE_API_KEY", "")
    yellowstone_commitment: str = os.getenv("YELLOWSTONE_COMMITMENT", "confirmed").strip().lower()
    yellowstone_filter_mode: str = os.getenv("YELLOWSTONE_FILTER_MODE", "pools").strip().lower()
    yellowstone_stream_name: str = os.getenv("YELLOWSTONE_STREAM_NAME", "yellowstone_swaps")
    yellowstone_pool_refresh_seconds: int = int(os.getenv("YELLOWSTONE_POOL_REFRESH_SECONDS", "5"))
    yellowstone_checkpoint_interval_seconds: int = int(os.getenv("YELLOWSTONE_CHECKPOINT_INTERVAL_SECONDS", "5"))
    candle_finalization_delay_seconds: int = int(os.getenv("CANDLE_FINALIZATION_DELAY_SECONDS", "15"))

    def get_full_rpc_url(self) -> str:
        url = self.rpc_url.rstrip("/")
        if self.rpc_api_key and not self.rpc_auth_header and self.rpc_api_key not in url:
            return f"{url}/{self.rpc_api_key}"
        return url


config = RecorderConfig()
