#!/usr/bin/env python3
"""
Frozen v1.0 Strategy Definitions, Exact Kalshi 2026-07-07 Fee Math,
and Regional Weather Cluster Mapping.

IMMUTABILITY GUARANTEE:
Each strategy has a canonical SHA-256 config_hash computed over its exact
parameter dictionary. Any future parameter change MUST bump the version
(e.g., v1.1) so forward paper-trading records are never contaminated.
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from typing import Dict, List, Optional, Tuple


# ==============================================================================
# EXACT KALSHI 2026-07-07 QUADRATIC FEE SCHEDULE (fee_multiplier = 1)
# ==============================================================================

def kalshi_maker_fee(qty: int, price: float) -> float:
    """All 687 Kalshi weather series have $0.00 maker fees."""
    return 0.0


def kalshi_taker_fee(qty: int, price: float) -> float:
    """Exact per-order Kalshi taker fee with cent ceiling:
    ceil(0.07 * qty * p * (1 - p) * 100) / 100.
    """
    if qty <= 0 or price <= 0.0 or price >= 1.0:
        return 0.0
    raw_cents = 0.07 * qty * price * (1.0 - price) * 100.0
    # Subtract tiny epsilon so exact integer cents don't round up on float noise
    return math.ceil(raw_cents - 1e-12) / 100.0


def effective_taker_fee_per_contract(qty: int, price: float) -> float:
    if qty <= 0:
        return 0.0
    return kalshi_taker_fee(qty, price) / qty


# ==============================================================================
# REGIONAL WEATHER CLUSTER MAP (for correlated weather-system risk caps)
# ==============================================================================

STATION_REGION: Dict[str, str] = {
    # Northeast
    "NYC": "Northeast",
    "PHL": "Northeast",
    "BOS": "Northeast",
    "DCA": "Northeast",
    # Midwest
    "MDW": "Midwest",
    "MSP": "Midwest",
    # South
    "MIA": "South",
    "AUS": "South",
    "ATL": "South",
    "DFW": "South",
    "HOU": "South",
    "OKC": "South",
    # West
    "LAX": "West",
    "SFO": "West",
    "DEN": "West",
    "PHX": "West",
    "SEA": "West",
    "LAS": "West",
}


def get_station_region(station_code: Optional[str]) -> str:
    if not station_code:
        return "Other"
    return STATION_REGION.get(station_code.upper(), "Other")


# High-persistence cities highlighted by historical research for KXHIGH NO
KXHIGH_PERSISTENCE_CITIES = {
    "NYC", "LAX", "MIA", "MDW", "SFO", "AUS", "DEN", "ATL", "PHL", "DFW",
    "PHX", "SEA", "MSP", "HOU", "BOS", "DCA", "OKC", "LAS",
}


# ==============================================================================
# FROZEN v1.0 STRATEGY CONFIGURATIONS
# ==============================================================================

@dataclass(frozen=True)
class StrategyConfig:
    strategy_id: str
    version: str
    name: str
    family: str                   # KXRAIN, KXHIGH, KXLOW, KXTEMP
    order_type: str               # "maker" or "taker"
    allowed_sides: Tuple[str, ...] # ("yes",), ("no",), or ("yes", "no")
    price_min: float              # Minimum contract price (in dollars, e.g., 0.70)
    price_max: float              # Maximum contract price (in dollars, e.g., 0.95)
    min_hrs_to_close: float       # Minimum hours to close
    max_hrs_to_close: float       # Maximum hours to close
    min_edge_cents: float         # Minimum net-of-fee expected edge in cents
    min_qty: int                  # Minimum contract quantity (e.g., 25 for takers)
    stale_jump_cancel_cents: float # Cancel/requote resting order if tape moves >= X cents
    weekday_only: bool            # True for S7_KXTEMP_NO_LATE_v1.0
    require_overround_min: Optional[float]  # e.g., 1.02 for KXHIGH sum(YES)
    min_weather_confirm_prob: Optional[float] # e.g., 0.95 for post-peak/post-low
    reject_below_confirm_prob: Optional[float] # e.g., 0.85 FLAGGED threshold
    require_asos_precip_lockin: bool # True for S8
    description: str

    @property
    def config_hash(self) -> str:
        payload = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def to_dict(self) -> dict:
        d = asdict(self)
        d["config_hash"] = self.config_hash
        return d


FROZEN_STRATEGIES: Dict[str, StrategyConfig] = {
    "S1_KXRAIN_MKR_70_95_v1.0": StrategyConfig(
        strategy_id="S1_KXRAIN_MKR_70_95_v1.0",
        version="v1.0",
        name="KXRAIN Maker 70-95c",
        family="KXRAIN",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.70,
        price_max=0.95,
        min_hrs_to_close=0.10,
        max_hrs_to_close=36.0,
        min_edge_cents=1.0,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        description="$0-fee maker quoting 70-95c YES/NO on active KXRAIN markets, gated by ASOS/NWS precip probability & >=3c stale-order cancel/requote.",
    ),
    "S2_KXRAIN_MKR_95_99_v1.0": StrategyConfig(
        strategy_id="S2_KXRAIN_MKR_95_99_v1.0",
        version="v1.0",
        name="KXRAIN Maker 95-99c (LockIn/Dry)",
        family="KXRAIN",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.99,
        min_hrs_to_close=0.05,
        max_hrs_to_close=24.0,
        min_edge_cents=0.3,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.90,
        require_asos_precip_lockin=False,
        description="$0-fee maker quoting 95-99c on KXRAIN with split tag: LOCKIN_YES when ASOS >=0.01 in vs DRY_NO when ASOS dry + low PoP.",
    ),
    "S3_KXRAIN_TKR_70_95_v1.0": StrategyConfig(
        strategy_id="S3_KXRAIN_TKR_70_95_v1.0",
        version="v1.0",
        name="KXRAIN Taker 70-95c (Qty>=25)",
        family="KXRAIN",
        order_type="taker",
        allowed_sides=("yes", "no"),
        price_min=0.70,
        price_max=0.95,
        min_hrs_to_close=0.10,
        max_hrs_to_close=36.0,
        min_edge_cents=1.5,
        min_qty=25,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        description="Taker sweep 70-95c on KXRAIN strictly enforcing qty >= 25 (avoiding Kalshi cent-ceiling fee drag) and positive net-of-fee EV.",
    ),
    "S4_KXHIGH_NO_MKR_85_95_v1.0": StrategyConfig(
        strategy_id="S4_KXHIGH_NO_MKR_85_95_v1.0",
        version="v1.0",
        name="KXHIGH NO Maker 85-95c",
        family="KXHIGH",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.85,
        price_max=0.95,
        min_hrs_to_close=0.25,
        max_hrs_to_close=36.0,
        min_edge_cents=1.0,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=1.02,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=0.85,
        require_asos_precip_lockin=False,
        description="$0-fee maker buying NO 85-95c on KXHIGH events with sum(YES) > $1.02 overround, guarded by weather_engine fair prob.",
    ),
    "S5_KXHIGH_POSTPEAK_95_99_v1.0": StrategyConfig(
        strategy_id="S5_KXHIGH_POSTPEAK_95_99_v1.0",
        version="v1.0",
        name="KXHIGH Post-Peak 95-99c",
        family="KXHIGH",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.99,
        min_hrs_to_close=0.05,
        max_hrs_to_close=6.0,
        min_edge_cents=0.2,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.85,
        require_asos_precip_lockin=False,
        description="$0-fee maker 95-99c on KXHIGH when hrs <= 6h AND weather_engine 1snTTT + diurnal confirmation >= 95% (rejects FLAGGED < 85%).",
    ),
    "S6_KXLOW_POSTLOW_95_99_v1.0": StrategyConfig(
        strategy_id="S6_KXLOW_POSTLOW_95_99_v1.0",
        version="v1.0",
        name="KXLOW Post-Low 95-99c",
        family="KXLOW",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.99,
        min_hrs_to_close=0.05,
        max_hrs_to_close=6.0,
        min_edge_cents=0.2,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.85,
        require_asos_precip_lockin=False,
        description="$0-fee maker 95-99c on KXLOW when hrs <= 6h AND 2snTTT/4snTTT + diurnal confirmation >= 95% (rejects FLAGGED < 85%).",
    ),
    "S7_KXTEMP_NO_LATE_v1.0": StrategyConfig(
        strategy_id="S7_KXTEMP_NO_LATE_v1.0",
        version="v1.0",
        name="KXTEMP NO Late <=30m (Wkday)",
        family="KXTEMP",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.85,
        price_max=0.99,
        min_hrs_to_close=0.02,
        max_hrs_to_close=0.50,
        min_edge_cents=0.5,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=True,
        require_overround_min=None,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        description="$0-fee maker buying NO 85-99c on KXTEMP when hrs <= 30m AND weekday only (Mon-Fri, skipping negative-EV weekends).",
    ),
    "S8_KXRAIN_ASOS_LOCKIN_v1.0": StrategyConfig(
        strategy_id="S8_KXRAIN_ASOS_LOCKIN_v1.0",
        version="v1.0",
        name="KXRAIN ASOS Precip Lock-In",
        family="KXRAIN",
        order_type="taker",
        allowed_sides=("yes",),
        price_min=0.05,
        price_max=0.94,
        min_hrs_to_close=0.02,
        max_hrs_to_close=24.0,
        min_edge_cents=2.0,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        require_overround_min=None,
        min_weather_confirm_prob=0.99,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=True,
        description="Intraday taker sweep buying YES < 95c on KXRAIN immediately after live ASOS prints measurable liquid precip (>= 0.01 in) inside LST day window.",
    ),
}


# ==============================================================================
# PARALLEL FROZEN PAPER ACCOUNT DEFINITIONS
# ==============================================================================

@dataclass(frozen=True)
class AccountConfig:
    account_id: str
    label: str
    starting_equity: float
    sizing_mode: str            # "fixed25" or "dynamic"
    fixed_notional_usd: float   # Target $20-$25 per trade for fixed25
    max_equity_pct_per_trade: float  # 0.03 (3%) for dynamic
    max_event_pct: float        # Max single-event exposure fraction
    max_region_pct: float       # Max regional weather-cluster exposure fraction (0.25)
    max_daily_drawdown_pct: float  # Circuit breaker (-0.05 -> 5% daily stop)


PAPER_ACCOUNTS: Dict[str, AccountConfig] = {
    "acct_1000_fixed25": AccountConfig(
        account_id="acct_1000_fixed25",
        label="$1,000 Fixed $25",
        starting_equity=1000.0,
        sizing_mode="fixed25",
        fixed_notional_usd=25.0,
        max_equity_pct_per_trade=0.025,
        max_event_pct=0.10,
        max_region_pct=0.25,
        max_daily_drawdown_pct=0.05,
    ),
    "acct_1000_dynamic": AccountConfig(
        account_id="acct_1000_dynamic",
        label="$1,000 Dynamic 3%",
        starting_equity=1000.0,
        sizing_mode="dynamic",
        fixed_notional_usd=25.0,
        max_equity_pct_per_trade=0.03,
        max_event_pct=0.10,
        max_region_pct=0.25,
        max_daily_drawdown_pct=0.05,
    ),
    "acct_2500_dynamic": AccountConfig(
        account_id="acct_2500_dynamic",
        label="$2,500 Dynamic 3% (Optimal)",
        starting_equity=2500.0,
        sizing_mode="dynamic",
        fixed_notional_usd=25.0,
        max_equity_pct_per_trade=0.03,
        max_event_pct=0.10,
        max_region_pct=0.25,
        max_daily_drawdown_pct=0.05,
    ),
}
