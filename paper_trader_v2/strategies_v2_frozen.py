#!/usr/bin/env python3
"""
Frozen v2.0 Strategy Definitions, Exact Kalshi 2026-07-07 Fee Math,
and v2.0 Paper Account Configurations.

IMMUTABILITY GUARANTEE:
Each strategy has a canonical SHA-256 config_hash computed over its exact
parameter dictionary. Any future parameter change MUST bump the version
(e.g., v2.1) so forward paper-trading records are never contaminated.

KEY UPGRADES vs v1.0 (validated in research/v2_audit_and_ideas.md):
1. S4_KXHIGH_NO_MKR_85_95 DROPPED completely.
2. 99c quotes HARD-BANNED across all maker strategies (price_max <= 0.98) +
   queue_ahead_init <= 1,500 filter.
3. S1_v2: Daily KXRAIN Maker NO (70-94c), $35/city cap, $150/region cap,
   NO-first dry-bias (no blind YES rain bets; no S1+S3 double-dipping).
4. S7_v2: KXTEMP Afternoon/Evening Maker NO ONLY (12:00-23:00 local station time;
   hard-ban 00:00-11:59 morning warmups), 85-98c, >=2.0F live temp margin or falling
   1h slope, $25 hard cap.
5. S9_NEW: KXLOW Mid-Range Maker NO (30-74c), $25/bracket, $50/event cap, >=3c edge.
6. S8_v2: ASOS Rain Lock-In expanded to all 42 KXRAIN cities with 3-min METAR refresh.
7. Portfolio Risk: Strict 1 position per ticker across ALL strategies; hard $25 (or 1%
   equity) cap on any >=85c bet; 15% per-region cap.
"""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from typing import Dict, Optional, Tuple


# ==============================================================================
# EXACT KALSHI 2026-07-07 QUADRATIC FEE SCHEDULE (fee_multiplier = 1)
# ==============================================================================

def kalshi_maker_fee(qty: int, price: float) -> float:
    """All Kalshi weather series have $0.00 maker fees."""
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
# FROZEN v2.0 STRATEGY CONFIGURATIONS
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
    min_local_hour: Optional[int]             # e.g. 12 for S7_v2 (hard-ban 00:00-11:59)
    max_local_hour: Optional[int]             # e.g. 23 for S7_v2
    min_temp_margin_f: Optional[float]        # e.g. 2.0F for S7_v2
    max_queue_ahead: Optional[int]            # e.g. 1500 for makers (no 30k graveyards)
    per_position_cap_usd: Optional[float]     # e.g. $35 for S1_v2, $25 for S7_v2 & S9_NEW
    per_event_cap_usd: Optional[float]        # e.g. $50 for S9_NEW
    per_region_cap_usd: Optional[float]       # e.g. $150 for S1_v2
    min_weather_confirm_prob: Optional[float]
    reject_below_confirm_prob: Optional[float]
    require_asos_precip_lockin: bool
    description: str

    @property
    def config_hash(self) -> str:
        payload = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    def to_dict(self) -> dict:
        d = asdict(self)
        d["config_hash"] = self.config_hash
        return d


FROZEN_STRATEGIES_V2: Dict[str, StrategyConfigV2] = {
    "S1_KXRAIN_MKR_NO_70_94_v2.0": StrategyConfigV2(
        strategy_id="S1_KXRAIN_MKR_NO_70_94_v2.0",
        version="v2.0",
        name="KXRAIN Maker NO 70-94c (v2)",
        family="KXRAIN",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.70,
        price_max=0.94,
        min_hrs_to_close=0.10,
        max_hrs_to_close=36.0,
        min_edge_cents=1.0,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=35.0,
        per_event_cap_usd=None,
        per_region_cap_usd=150.0,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        description="$0-fee NO-first dry-bias maker on all 42 KXRAIN cities (70-94c), $35/city & $150/region caps, queue<=1500, strict 1-pos/ticker (no S1+S3 double-dip).",
    ),
    "S2_KXRAIN_MKR_95_98_v2.0": StrategyConfigV2(
        strategy_id="S2_KXRAIN_MKR_95_98_v2.0",
        version="v2.0",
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
        per_region_cap_usd=150.0,
        min_weather_confirm_prob=0.95,
        reject_below_confirm_prob=0.90,
        require_asos_precip_lockin=False,
        description="$0-fee KXRAIN maker 95-98c (99c hard-banned, queue<=1500): LOCKIN_YES when ASOS>=0.01in vs DRY_NO when dry.",
    ),
    "S5_KXHIGH_POSTPEAK_95_98_v2.0": StrategyConfigV2(
        strategy_id="S5_KXHIGH_POSTPEAK_95_98_v2.0",
        version="v2.0",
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
        description="$0-fee post-peak KXHIGH maker 95-98c (99c banned, queue<=1500), hrs<=6h & 1snTTT/diurnal confirm>=95%.",
    ),
    "S6_KXLOW_POSTLOW_95_98_v2.0": StrategyConfigV2(
        strategy_id="S6_KXLOW_POSTLOW_95_98_v2.0",
        version="v2.0",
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
        description="$0-fee post-low KXLOW maker 95-98c (99c banned, queue<=1500), hrs<=6h & 2snTTT/diurnal confirm>=95%.",
    ),
    "S7_KXTEMP_AFT_EVE_NO_85_98_v2.0": StrategyConfigV2(
        strategy_id="S7_KXTEMP_AFT_EVE_NO_85_98_v2.0",
        version="v2.0",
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
        description="$0-fee KXTEMP NO 85-98c strictly 12:00-23:00 local station time (morning warmups 00-11h hard-banned), >=2.0F margin or falling 1h slope, $25 hard cap.",
    ),
    "S8_KXRAIN_ASOS_LOCKIN_v2.0": StrategyConfigV2(
        strategy_id="S8_KXRAIN_ASOS_LOCKIN_v2.0",
        version="v2.0",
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
        per_region_cap_usd=150.0,
        min_weather_confirm_prob=0.99,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=True,
        description="Intraday taker sweep buying YES <=94c on all 42 KXRAIN cities immediately after live ASOS prints measurable liquid precip (>=0.01in) in LST day.",
    ),
    "S9_KXLOW_MID_NO_30_74_v2.0": StrategyConfigV2(
        strategy_id="S9_KXLOW_MID_NO_30_74_v2.0",
        version="v2.0",
        name="KXLOW Mid-Range NO 30-74c (NEW)",
        family="KXLOW",
        order_type="maker",
        allowed_sides=("no",),
        price_min=0.30,
        price_max=0.74,
        min_hrs_to_close=0.25,
        max_hrs_to_close=36.0,
        min_edge_cents=3.0,
        min_qty=5,
        stale_jump_cancel_cents=3.0,
        weekday_only=False,
        min_local_hour=None,
        max_local_hour=None,
        min_temp_margin_f=None,
        max_queue_ahead=1500,
        per_position_cap_usd=25.0,
        per_event_cap_usd=50.0,
        per_region_cap_usd=None,
        min_weather_confirm_prob=None,
        reject_below_confirm_prob=None,
        require_asos_precip_lockin=False,
        description="$0-fee KXLOW mid-range maker NO 30-74c harvesting wide spread & retail YES overpricing ($25/bracket, $50/event cap, >=3c edge, queue<=1500).",
    ),
}


# ==============================================================================
# PARALLEL FROZEN v2.0 PAPER ACCOUNT DEFINITIONS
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
        label="v2.0 $1,000",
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
        label="v2.0 $2,500",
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
}
