#!/usr/bin/env python3
"""
Frozen v2.1 Strategy Definitions, Exact Kalshi 2026-07-07 Fee Math,
and v2.1 Paper Account Configurations.

IMMUTABILITY GUARANTEE:
Each strategy has a canonical SHA-256 config_hash computed over its exact
parameter dictionary. Any future parameter change MUST bump the version
(e.g., v2.2) so forward paper-trading records are never contaminated.

KEY UPGRADES IN v2.1 (over v2.0, validated Dec 28, 2026):
1. S9_KXLOW_MID_NO_30_74 DISABLED completely (no new entries; existing open
   Dec 28 v2.0 positions settle normally).
2. Fixed critical ticker date regex bug (_DATE_RE) that shifted target_date +1 day
   and caused 100% no-obs/no-2snTTT on KXLOW/KXHIGH and wrong-day ASOS Dry on KXRAIN.
3. Hard live-obs guard (require_live_obs=True) blocking KXHIGH/KXLOW/KXTEMP/KXRAIN
   entries whenever target-day station METAR observations are missing.
4. S1_KXRAIN_MKR_NO_70_94_v2.1 overhaul (12-mo backtest +2.33% -> +6.43% ROI,
   worst day -$125.95 -> -$50.34):
   - Replaced 7.5%-floored binary vote with Open-Meteo precipitation_probability (PoP)
     + continuous precip depth across all 5 live models.
   - Same-day only (same_day_only=True, max_hrs_to_close=18.0h) with live ASOS obs.
   - Model-vs-market disagreement cap (max_edge_cents=15.0c).
   - Synoptic regional cluster cap: $25/city, $60/region, max 2 cities/region
     (with SDF & LEX grouped into Midwest/Ohio Valley).
   - Cancel-on-wetter-forecast & trace precip cancellation for resting NO orders.
5. Maker Fee Audit (Dec 28, 2026): Verified 44/44 unique Kalshi weather series on
   live Kalshi API -> 100% return fee_type="quadratic", fee_multiplier=1 ($0.00 maker fee).
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from typing import Dict, Optional, Tuple


ENGINE_VERSION_V2 = "v2.1"


# ==============================================================================
# EXACT KALSHI 2026-07-07 QUADRATIC FEE SCHEDULE (fee_multiplier = 1)
# ==============================================================================

def kalshi_maker_fee(qty: int, price: float) -> float:
    """All 44 Kalshi weather series return fee_type='quadratic', fee_multiplier=1 ($0.00 maker fee)."""
    return 0.0


def kalshi_taker_fee(qty: int, price: float) -> float:
    """Exact per-order Kalshi taker fee with cent ceiling:
    ceil(0.07 * qty * p * (1 - p) * 100) / 100.
    """
    if qty <= 0 or price <= 0.0 or price >= 1.0:
        return 0.0
    raw_cents = 0.07 * qty * price * (1.0 - price) * 100.0
    return math.ceil(raw_cents - 1e-12) / 100.0


# ==============================================================================
# FROZEN v2.1 STRATEGY CONFIGURATIONS
# ==============================================================================

@dataclass(frozen=True)
class StrategyConfigV2:
    strategy_id: str
    version: str
    name: str
    family: str                               # KXRAIN, KXHIGH, KXLOW, KXTEMP
    order_type: str                           # "maker" or "taker"
    allowed_sides: Tuple[str, ...]            # ("yes",), ("no",), or ("yes", "no")
    price_min: float
    price_max: float                          # <= 0.98 for all makers (99c hard-banned)
    min_hrs_to_close: float
    max_hrs_to_close: float
    min_edge_cents: float
    min_qty: int
    stale_jump_cancel_cents: float
    weekday_only: bool
    min_local_hour: Optional[int]             # e.g. 12 for S7 (hard-ban 00:00-11:59)
    max_local_hour: Optional[int]             # e.g. 23 for S7
    min_temp_margin_f: Optional[float]        # e.g. 2.0F for S7
    max_queue_ahead: Optional[int]            # e.g. 1500 for makers (no 30k graveyards)
    per_position_cap_usd: Optional[float]     # e.g. $25 for S1/S7
    per_event_cap_usd: Optional[float]
    per_region_cap_usd: Optional[float]       # e.g. $60 for S1_v2.1
    min_weather_confirm_prob: Optional[float]
    reject_below_confirm_prob: Optional[float]
    require_asos_precip_lockin: bool
    description: str
    # v2.1 risk & weather-gating additions
    max_edge_cents: Optional[float] = None            # e.g. 15.0c cap on model-vs-market disagreement
    max_positions_per_region: Optional[int] = None    # e.g. 2 concurrent cities/region for S1_v2.1
    require_live_obs: bool = False                    # hard-block entries when target-day ASOS obs missing
    same_day_only: bool = False                       # hard-block pre-day entries (lst_hour_now < 0)

    @property
    def config_hash(self) -> str:
        payload = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def to_dict(self) -> dict:
        d = asdict(self)
        d["config_hash"] = self.config_hash
        return d


FROZEN_STRATEGIES_V2: Dict[str, StrategyConfigV2] = {
    "S1_KXRAIN_MKR_NO_70_94_v2.1": StrategyConfigV2(
        strategy_id="S1_KXRAIN_MKR_NO_70_94_v2.1",
        version="v2.1",
        name="KXRAIN Maker NO 70-94c (v2.1)",
        family="KXRAIN",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.70,
        price_max=0.94,
        min_hrs_to_close=0.10,
        max_hrs_to_close=18.0,
        min_edge_cents=1.5,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=None,
        per_region_cap_usd=60.0,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        max_edge_cents=15.0,
        max_positions_per_region=2,
        require_live_obs=True,
        same_day_only=True,
        description="$0-fee same-day (<=18h) NO-first dry-bias maker on 42 KXRAIN cities (70-94c), Open-Meteo PoP+precip model, live ASOS required, <=15c max edge cap, $25/city & $60/region & max 2 cities/region cluster cap.",
    ),
    "S2_KXRAIN_MKR_95_98_v2.1": StrategyConfigV2(
        strategy_id="S2_KXRAIN_MKR_95_98_v2.1",
        version="v2.1",
        name="KXRAIN Maker 95-98c (No 99c)",
        family="KXRAIN",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.98,
        min_hrs_to_close=0.05,
        max_hrs_to_close=24.0,
        min_edge_cents=0.3,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=None,
        per_region_cap_usd=75.0,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.90,
        require_asos_precip_lockin=False,
        max_edge_cents=None,
        max_positions_per_region=3,
        require_live_obs=True,
        same_day_only=True,
        description="$0-fee same-day KXRAIN maker 95-98c (99c banned, queue<=1500, live ASOS required): LOCKIN_YES when ASOS>=0.01in vs DRY_NO when dry.",
    ),
    "S5_KXHIGH_POSTPEAK_95_98_v2.1": StrategyConfigV2(
        strategy_id="S5_KXHIGH_POSTPEAK_95_98_v2.1",
        version="v2.1",
        name="KXHIGH Post-Peak 95-98c (No 99c)",
        family="KXHIGH",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.98,
        min_hrs_to_close=0.05,
        max_hrs_to_close=6.0,
        min_edge_cents=0.2,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=None,
        per_region_cap_usd=None,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.85,
        require_asos_precip_lockin=False,
        max_edge_cents=None,
        max_positions_per_region=None,
        require_live_obs=True,
        same_day_only=True,
        description="$0-fee post-peak KXHIGH maker 95-98c (99c banned, queue<=1500, live ASOS required), hrs<=6h & 1snTTT/diurnal confirm>=95%.",
    ),
    "S6_KXLOW_POSTLOW_95_98_v2.1": StrategyConfigV2(
        strategy_id="S6_KXLOW_POSTLOW_95_98_v2.1",
        version="v2.1",
        name="KXLOW Post-Low 95-98c (No 99c)",
        family="KXLOW",
        order_type="maker",
        allowed_sides=("yes", "no"),
        price_min=0.95,
        price_max=0.98,
        min_hrs_to_close=0.05,
        max_hrs_to_close=6.0,
        min_edge_cents=0.2,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=None,
        per_region_cap_usd=None,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.85,
        require_asos_precip_lockin=False,
        max_edge_cents=None,
        max_positions_per_region=None,
        require_live_obs=True,
        same_day_only=True,
        description="$0-fee post-low KXLOW maker 95-98c (99c banned, queue<=1500, live ASOS required), hrs<=6h & 2snTTT/diurnal confirm>=95%.",
    ),
    "S7_KXTEMP_AFT_EVE_NO_85_98_v2.1": StrategyConfigV2(
        strategy_id="S7_KXTEMP_AFT_EVE_NO_85_98_v2.1",
        version="v2.1",
        name="KXTEMP Aft/Eve NO 85-98c (12-23h)",
        family="KXTEMP",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.85,
        price_max=0.98,
        min_hrs_to_close=0.02,
        max_hrs_to_close=0.50,
        min_edge_cents=0.5,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=True,
        min_local_hour=12,
        max_local_hour=23,
        min_temp_margin_f=2.0,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=None,
        per_region_cap_usd=None,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        max_edge_cents=None,
        max_positions_per_region=None,
        require_live_obs=True,
        same_day_only=False,
        description="$0-fee KXTEMP NO 85-98c strictly 12:00-23:00 local station time (morning warmups 00-11h hard-banned), live ASOS required, >=2.0F margin or falling 1h slope, $25 hard cap.",
    ),
    "S8_KXRAIN_ASOS_LOCKIN_v2.1": StrategyConfigV2(
        strategy_id="S8_KXRAIN_ASOS_LOCKIN_v2.1",
        version="v2.1",
        name="KXRAIN ASOS Lock-In (42 Cities)",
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
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=None,
        per_position_cap_usd=50.0,
        per_event_cap_usd=None,
        per_region_cap_usd=100.0,
        min_weather_confirm_prob=0.99,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=True,
        max_edge_cents=None,
        max_positions_per_region=None,
        require_live_obs=True,
        same_day_only=True,
        description="Intraday taker sweep buying YES <=94c on all 42 KXRAIN cities immediately after live ASOS prints measurable liquid precip (>=0.01in) in target LST day.",
    ),
    # S9_KXLOW_MID_NO_30_74 DISABLED in v2.1 (Dec 28, 2026):
    # Removed from active strategies; existing open Dec 28 v2.0 positions settle normally.
}


# ==============================================================================
# PARALLEL FROZEN v2.1 PAPER ACCOUNT DEFINITIONS
# ==============================================================================

@dataclass(frozen=True)
class AccountConfigV2:
    account_id: str
    label: str
    starting_equity: float
    sizing_mode: str                   # "v2_capped"
    max_equity_pct_per_trade: float    # 0.03 (3%) base
    high_price_threshold: float        # 0.85 (>=85c bets hard-capped!)
    high_price_cap_usd: float          # $25.00 hard cap
    high_price_cap_pct: float          # 0.01 (1% of equity)
    max_event_pct: float               # 0.10 (10% of equity)
    max_region_pct: float              # 0.15 (15% of equity per meteorological region)
    max_daily_drawdown_pct: float      # 0.05 (5% daily stop)


PAPER_ACCOUNTS_V2: Dict[str, AccountConfigV2] = {
    "acct_v2_1000": AccountConfigV2(
        account_id="acct_v2_1000",
        label="v2.1 $1,000",
        starting_equity=1000.0,
        sizing_mode="v2_capped",
        max_equity_pct_per_trade=0.03,
        high_price_threshold=0.85,
        high_price_cap_usd=25.0,
        high_price_cap_pct=0.01,
        max_event_pct=0.10,
        max_region_pct=0.15,
        max_daily_drawdown_pct=0.05,
    ),
    "acct_v2_2500": AccountConfigV2(
        account_id="acct_v2_2500",
        label="v2.1 $2,500",
        starting_equity=2500.0,
        sizing_mode="v2_capped",
        max_equity_pct_per_trade=0.03,
        high_price_threshold=0.85,
        high_price_cap_usd=25.0,
        high_price_cap_pct=0.01,
        max_event_pct=0.10,
        max_region_pct=0.15,
        max_daily_drawdown_pct=0.05,
    ),
    # KW-29: UNCAPPED $2,500 comparison account (paper only, forward fills only).
    # Same v2.1 signals/gates/cancels as the capped accounts, but sizing_mode="v2_uncapped"
    # makes PaperBrokerV2 bypass ALL portfolio/risk caps (3%/trade, liquidity cap, >=85c cap,
    # strategy per-position/region/event caps, max_positions_per_region) and the daily
    # drawdown halt. The numeric cap fields below are therefore NOT used for this account;
    # they are set to non-binding values for clarity only. See
    # PaperBrokerV2._compute_order_qty_uncapped for the exact sizing rule.
    # KW-31: sized as an EVEN SPLIT: each bet = current equity / UNCAPPED_EVEN_SPLIT_DIVISOR (limited
    # by available cash). Account id kept; only the display label changed.
    "acct_v2_2500_uncapped": AccountConfigV2(
        account_id="acct_v2_2500_uncapped",
        label="v2.1 $2,500 Even split (1/12)",
        starting_equity=2500.0,
        sizing_mode="v2_uncapped",
        max_equity_pct_per_trade=1.0,
        high_price_threshold=1.0,
        high_price_cap_usd=2500.0,
        high_price_cap_pct=1.0,
        max_event_pct=1.0,
        max_region_pct=1.0,
        max_daily_drawdown_pct=1.0,
    ),
}

UNCAPPED_SIZING_MODE = "v2_uncapped"

# KW-31 even-split sizing for the uncapped account: dollar size per bet = current equity / 12.
# 12 = peak number of simultaneously open FILLED positions measured on acct_v2_2500 since Dec 28.
UNCAPPED_EVEN_SPLIT_DIVISOR = 12
UNCAPPED_ACCOUNT_IDS = tuple(
    aid for aid, cfg in PAPER_ACCOUNTS_V2.items() if cfg.sizing_mode == UNCAPPED_SIZING_MODE
)


def is_uncapped_account(account_id: str) -> bool:
    cfg = PAPER_ACCOUNTS_V2.get(account_id)
    return cfg is not None and cfg.sizing_mode == UNCAPPED_SIZING_MODE
