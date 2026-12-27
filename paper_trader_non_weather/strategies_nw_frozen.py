#!/usr/bin/env python3
"""
FROZEN non-weather paper-trading strategies (Rotten Tomatoes KXRT + YouTube views KXYTVIEWSW/KXYTVIEWSHIGH).

Source of truth: /workspace/kalshi-weather/research/non_weather/strategies_yt_rt_spec.json
(status FROZEN_FOR_PAPER_TRADING). Rules below are a literal transcription of that spec.
Each strategy carries a SHA256 of its canonical JSON; verify_frozen() re-checks at startup.

PAPER ONLY. This module never talks to any exchange write endpoint.
"""
from __future__ import annotations

import hashlib
import json
import math
from typing import Any, Dict, List, Optional

SPEC_PATH = "/workspace/kalshi-weather/research/non_weather/strategies_yt_rt_spec.json"
ACCOUNT_ID = "acct_nw_2500"
STARTING_EQUITY = 2500.0

# Portfolio-level guard across all strategies (sum of per-strategy concurrent caps = 1,550).
PORTFOLIO_MAX_CONCURRENT_RISK_USD = 1500.0


def kalshi_maker_fee(qty: float, price: float) -> float:
    """KXRT / KXYTVIEWSW / KXYTVIEWSHIGH are quadratic:1 -> maker fee $0.00."""
    return 0.0


def kalshi_taker_fee(qty: float, price: float) -> float:
    """ceil(0.07 * qty * p * (1-p) * 100) / 100, per order."""
    if qty <= 0 or price <= 0.0 or price >= 1.0:
        return 0.0
    raw_cents = 0.07 * qty * price * (1.0 - price) * 100.0
    return math.ceil(raw_cents - 1e-9) / 100.0


FROZEN: Dict[str, Dict[str, Any]] = {
    "RT_LOCK_90_98_v1": {
        "id": "RT_LOCK_90_98_v1",
        "series": ["KXRT"],
        "modes": ["maker", "taker"],
        "sides": ["yes", "no"],
        "hours_before_close_min": 2,
        "hours_before_close_max": 38,
        "price_min": 0.90,
        "price_max": 0.98,
        "max_spread": 0.06,
        "min_market_volume_contracts": 500,
        "allow_penny_improve_if_spread_ge_2c": True,
        "taker_max_hours_before_close": 12,
        "taker_min_net_ev": 0.025,
        "cancel_unfilled_before_close_minutes": 60,
        "min_critic_reviews": 60,
        "min_score_distance_from_strike_pp": 3,
        "min_fair_prob": 0.97,
        "min_conservative_fair_prob": 0.96,
        "conservative_drift_pp": -1.5,
        "max_risk_per_market_usd": 75,
        "max_risk_per_event_usd": 200,
        "max_concurrent_risk_usd": 600,
    },
    "RT_FAV_70_95_v1": {
        "id": "RT_FAV_70_95_v1",
        "series": ["KXRT"],
        "modes": ["maker"],
        "sides": ["yes", "no"],
        "hours_before_close_min": 18,
        "hours_before_close_max": 38,
        "price_min": 0.72,
        "price_max": 0.94,
        "max_spread": 0.08,
        "min_market_volume_contracts": 500,
        "allow_penny_improve_if_spread_ge_2c": True,
        "cancel_if_oracle_edge_drops_below": 0.02,
        "min_critic_reviews": 70,
        "min_score_distance_from_strike_pp": 3,
        "min_edge_over_bid": 0.04,
        "min_conservative_edge_over_bid": 0.025,
        "conservative_drift_pp": -1.5,
        "ban_yes_side_after_hours_before_close": 16,
        "max_risk_per_market_usd": 40,
        "max_risk_per_event_usd": 100,
        "max_concurrent_risk_usd": 300,
    },
    "YT_ENDWIN_NO_MKR_v1": {
        "id": "YT_ENDWIN_NO_MKR_v1",
        "series": ["KXYTVIEWSW", "KXYTVIEWSHIGH"],
        "modes": ["maker"],
        "sides": ["no"],
        "hours_relative_to_window_end_min": -24,
        "hours_relative_to_window_end_max": 12,
        # Spec execution band 70-96c (covers validated NO 85-97c and NO 50-95c legs,
        # trimmed to the frozen spec bounds).
        "price_min": 0.70,
        "price_max": 0.96,
        "max_spread": 0.15,
        "min_market_volume_contracts": 150,
        "ban_mid_window_yes_bids": True,
        "require_oracle_max_below_strike_by_pct": 5,
        "cancel_if_oracle_within_pct_of_strike": 3,
        "max_risk_per_market_usd": 25,
        "max_risk_per_event_usd": 75,
        "max_concurrent_risk_usd": 300,
    },
    "YT_POSTWIN_LOCK_v1": {
        "id": "YT_POSTWIN_LOCK_v1",
        "series": ["KXYTVIEWSW", "KXYTVIEWSHIGH"],
        "modes": ["maker", "taker"],
        "sides": ["yes", "no"],
        "hours_after_window_end_min": 10,
        "hours_before_close_min": 2,
        "hours_before_close_max": 26,
        "price_min": 0.85,
        "price_max": 0.97,
        "max_spread": 0.12,
        "min_market_volume_contracts": 150,
        "require_non_stub_two_sided_book": True,
        "yes_side_requires_oracle_max_gt_strike": True,
        "no_side_requires_window_ended_and_oracle_max_le_strike_minus_buffer_pct": 3,
        "min_in_window_days_published_for_no": 6,
        "max_risk_per_market_usd": 35,
        "max_risk_per_event_usd": 90,
        "max_concurrent_risk_usd": 350,
    },
}

REJECTED_LEGS = {
    "YT_MIDWIN_YES_MKR": "Adverse selection on mid-window passive YES bids (validation NO-GO).",
    "YT_WIDE_SPREAD_TAKER": "Stub asks on wide-spread dead books (validation NO-GO).",
    "RT_LOW_REVIEW_MOVIES": "Movies with <60 critic reviews (validation NO-GO).",
}


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def strategy_hash(sid: str) -> str:
    return hashlib.sha256(canonical(FROZEN[sid]).encode()).hexdigest()


FROZEN_HASHES = {sid: strategy_hash(sid) for sid in FROZEN}


def verify_frozen() -> Dict[str, str]:
    bad = [sid for sid in FROZEN if strategy_hash(sid) != FROZEN_HASHES[sid]]
    if bad:
        raise RuntimeError(f"Frozen strategy hash mismatch: {bad}")
    return dict(FROZEN_HASHES)


# --------------------------------------------------------------------------------------
# Decision helpers. Each returns (intent_or_None, reason).
# intent = {"strategy_id", "side", "mode", "price", "fair_prob", "note"}
# --------------------------------------------------------------------------------------

def _c(x: float) -> float:
    return round(x + 1e-9, 2)


def maker_quote(side: str, yes_bid: float, yes_ask: float, improve: bool) -> float:
    """Join the best bid on our side; optionally improve by 1c if spread >= 2c and still maker."""
    if side == "yes":
        bid, ask = yes_bid, yes_ask
    else:
        bid, ask = _c(1.0 - yes_ask), _c(1.0 - yes_bid)
    spread = _c(yes_ask - yes_bid)
    if improve and spread >= 0.02 - 1e-9 and _c(bid + 0.01) < ask - 1e-9:
        return _c(bid + 0.01)
    return _c(bid)


def side_ask(side: str, yes_bid: float, yes_ask: float) -> float:
    return _c(yes_ask) if side == "yes" else _c(1.0 - yes_bid)


def evaluate_rt(m: Dict[str, Any], oracle: Optional[Dict[str, Any]], fair_fn) -> List[Dict[str, Any]]:
    """Evaluate both RT strategies for one market.
    m: ticker, yes_bid, yes_ask, volume, hours_to_close, floor_strike
    oracle: score_pct, liked, review_count, url (or None)
    fair_fn(liked, total, strike, hours_left, drift_pp) -> prob YES
    Returns list of dicts: {strategy_id, decision: ENTER/REJECT, reason, ...intent}
    """
    out: List[Dict[str, Any]] = []
    yb, ya = float(m["yes_bid"]), float(m["yes_ask"])
    h = float(m["hours_to_close"])
    k = float(m["floor_strike"])
    vol = float(m.get("volume") or 0)
    spread = _c(ya - yb)
    two_sided = yb > 0.0 and ya < 1.0 and ya > yb

    for sid in ("RT_LOCK_90_98_v1", "RT_FAV_70_95_v1"):
        cfg = FROZEN[sid]

        def rej(reason: str):
            out.append({"strategy_id": sid, "decision": "REJECT", "reason": reason})

        if not (cfg["hours_before_close_min"] <= h <= cfg["hours_before_close_max"]):
            rej(f"OUTSIDE_ENTRY_WINDOW h={h:.1f}")
            continue
        if oracle is None or oracle.get("score_pct") is None or not oracle.get("review_count"):
            rej("ORACLE_UNAVAILABLE")
            continue
        rc = int(oracle["review_count"])
        if rc < cfg["min_critic_reviews"]:
            rej(f"LOW_REVIEWS {rc}<{cfg['min_critic_reviews']}")
            continue
        if oracle.get("year_mismatch"):
            rej("REMAKE_YEAR_MISMATCH")
            continue
        score = float(oracle["score_pct"])
        if abs(score - k) < cfg["min_score_distance_from_strike_pp"]:
            rej(f"TOO_CLOSE_TO_STRIKE |{score:.0f}-{k:.0f}|<3")
            continue
        if vol < cfg["min_market_volume_contracts"]:
            rej(f"LOW_VOLUME {vol:.0f}")
            continue
        if not two_sided:
            rej("NOT_TWO_SIDED")
            continue
        if spread > cfg["max_spread"] + 1e-9:
            rej(f"SPREAD_TOO_WIDE {spread:.2f}")
            continue

        liked = int(oracle["liked"])
        p_yes = fair_fn(liked, rc, k, h, 0.0)
        p_yes_dn = fair_fn(liked, rc, k, h, cfg["conservative_drift_pp"])   # adverse for YES
        p_yes_up = fair_fn(liked, rc, k, h, -cfg["conservative_drift_pp"])  # adverse for NO

        # Favorite side = side whose maker bid is in band. Check both sides, YES first.
        chosen = None
        reasons = []
        for side in ("yes", "no"):
            fair = p_yes if side == "yes" else 1.0 - p_yes
            cons = p_yes_dn if side == "yes" else 1.0 - p_yes_up
            q = maker_quote(side, yb, ya, cfg["allow_penny_improve_if_spread_ge_2c"])
            if not (cfg["price_min"] - 1e-9 <= q <= cfg["price_max"] + 1e-9):
                reasons.append(f"{side}:maker_px {q:.2f} out of band")
                continue
            if sid == "RT_LOCK_90_98_v1":
                if fair < cfg["min_fair_prob"] - 1e-9:
                    reasons.append(f"{side}:fair {fair:.3f}<0.97")
                    continue
                if cons < cfg["min_conservative_fair_prob"] - 1e-9:
                    reasons.append(f"{side}:cons {cons:.3f}<0.96")
                    continue
            else:
                if side == "yes" and h < cfg["ban_yes_side_after_hours_before_close"]:
                    reasons.append("yes:banned_after_t16h")
                    continue
                if fair - q < cfg["min_edge_over_bid"] - 1e-9:
                    reasons.append(f"{side}:edge {fair - q:.3f}<0.04")
                    continue
                if cons - q < cfg["min_conservative_edge_over_bid"] - 1e-9:
                    reasons.append(f"{side}:cons_edge {cons - q:.3f}<0.025")
                    continue
            chosen = {"strategy_id": sid, "decision": "ENTER", "side": side, "mode": "maker",
                      "price": q, "fair_prob": round(fair, 4), "cons_prob": round(cons, 4),
                      "reason": "OK_MAKER"}
            break

        # RT_LOCK selective taker: hours <= 12 and net EV after taker fee >= 2.5c
        if sid == "RT_LOCK_90_98_v1" and h <= cfg["taker_max_hours_before_close"]:
            for side in ("yes", "no"):
                fair = p_yes if side == "yes" else 1.0 - p_yes
                cons = p_yes_dn if side == "yes" else 1.0 - p_yes_up
                a = side_ask(side, yb, ya)
                if not (cfg["price_min"] - 1e-9 <= a <= cfg["price_max"] + 1e-9):
                    continue
                if fair < cfg["min_fair_prob"] - 1e-9 or cons < cfg["min_conservative_fair_prob"] - 1e-9:
                    continue
                fee_pc = 0.07 * a * (1.0 - a)
                net_ev = cons - a - fee_pc
                if net_ev >= cfg["taker_min_net_ev"] - 1e-9:
                    # Prefer taker only if it is allowed; maker stays as fallback if taker depth is thin.
                    tk = {"strategy_id": sid, "decision": "ENTER", "side": side, "mode": "taker",
                          "price": a, "fair_prob": round(fair, 4), "cons_prob": round(cons, 4),
                          "net_ev": round(net_ev, 4), "reason": "OK_TAKER"}
                    if chosen is None:
                        chosen = tk
                    else:
                        chosen["taker_alt"] = tk
                    break

        if chosen is None:
            rej("NO_SIDE_QUALIFIES " + "; ".join(reasons))
        else:
            out.append(chosen)
    return out


def evaluate_yt(m: Dict[str, Any], oracle: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Evaluate YT strategies for one market.
    m: yes_bid, yes_ask, volume, hours_to_close, hours_rel_window_end (now - window_end, hours), floor_strike
    oracle: max_so_far, in_window_days_published, window_ended (bool), ok (bool)
    """
    out: List[Dict[str, Any]] = []
    yb, ya = float(m["yes_bid"]), float(m["yes_ask"])
    h = float(m["hours_to_close"])
    rel = float(m["hours_rel_window_end"])
    k = float(m["floor_strike"])
    vol = float(m.get("volume") or 0)
    spread = _c(ya - yb)
    two_sided = yb > 0.0 and ya < 1.0 and ya > yb

    # ---- YT_ENDWIN_NO_MKR_v1 (NO maker only; YES bids banned) ----
    sid = "YT_ENDWIN_NO_MKR_v1"
    cfg = FROZEN[sid]

    def rej(s, reason):
        out.append({"strategy_id": s, "decision": "REJECT", "reason": reason})

    if not (cfg["hours_relative_to_window_end_min"] <= rel <= cfg["hours_relative_to_window_end_max"]):
        rej(sid, f"OUTSIDE_ENTRY_WINDOW rel={rel:.1f}h")
    elif h < 1.0:
        rej(sid, "TOO_CLOSE_TO_CLOSE")
    elif not oracle or not oracle.get("ok"):
        rej(sid, "ORACLE_UNAVAILABLE")
    elif vol < cfg["min_market_volume_contracts"]:
        rej(sid, f"LOW_VOLUME {vol:.0f}")
    elif not two_sided:
        rej(sid, "NOT_TWO_SIDED")
    elif spread > cfg["max_spread"] + 1e-9:
        rej(sid, f"SPREAD_TOO_WIDE {spread:.2f}")
    else:
        mx = float(oracle["max_so_far"])
        no_bid = maker_quote("no", yb, ya, False)
        if mx > k:
            rej(sid, "ALREADY_LOCKED_YES")
        elif mx > k * (1.0 - cfg["require_oracle_max_below_strike_by_pct"] / 100.0):
            rej(sid, f"MAX_WITHIN_5PCT_OF_STRIKE max={mx:.0f} k={k:.0f}")
        elif not (cfg["price_min"] - 1e-9 <= no_bid <= cfg["price_max"] + 1e-9):
            rej(sid, f"NO_BID_OUT_OF_BAND {no_bid:.2f}")
        else:
            out.append({"strategy_id": sid, "decision": "ENTER", "side": "no", "mode": "maker",
                        "price": no_bid, "fair_prob": None, "reason": "OK_MAKER"})

    # ---- YT_POSTWIN_LOCK_v1 ----
    sid = "YT_POSTWIN_LOCK_v1"
    cfg = FROZEN[sid]
    if rel < cfg["hours_after_window_end_min"]:
        rej(sid, f"WINDOW_NOT_ENDED_PLUS_10H rel={rel:.1f}h")
    elif not (cfg["hours_before_close_min"] <= h <= cfg["hours_before_close_max"]):
        rej(sid, f"OUTSIDE_ENTRY_WINDOW h={h:.1f}")
    elif not oracle or not oracle.get("ok"):
        rej(sid, "ORACLE_UNAVAILABLE")
    elif vol < cfg["min_market_volume_contracts"]:
        rej(sid, f"LOW_VOLUME {vol:.0f}")
    elif not two_sided:
        rej(sid, "STUB_OR_ONE_SIDED_BOOK")
    elif spread > cfg["max_spread"] + 1e-9:
        rej(sid, f"SPREAD_TOO_WIDE {spread:.2f}")
    else:
        mx = float(oracle["max_so_far"])
        locked_yes = mx > k
        locked_no = (rel >= 0 and mx <= k * (1.0 - cfg["no_side_requires_window_ended_and_oracle_max_le_strike_minus_buffer_pct"] / 100.0)
                     and int(oracle.get("in_window_days_published") or 0) >= cfg["min_in_window_days_published_for_no"])
        side = "yes" if locked_yes else ("no" if locked_no else None)
        if side is None:
            rej(sid, f"NOT_LOCKED_BY_ORACLE max={mx:.0f} k={k:.0f}")
        else:
            a = side_ask(side, yb, ya)
            q = maker_quote(side, yb, ya, False)
            if cfg["price_min"] - 1e-9 <= a <= cfg["price_max"] + 1e-9:
                out.append({"strategy_id": sid, "decision": "ENTER", "side": side, "mode": "taker",
                            "price": a, "fair_prob": None, "reason": "OK_TAKER_LOCKED"})
            elif cfg["price_min"] - 1e-9 <= q <= cfg["price_max"] + 1e-9:
                out.append({"strategy_id": sid, "decision": "ENTER", "side": side, "mode": "maker",
                            "price": q, "fair_prob": None, "reason": "OK_MAKER_LOCKED"})
            else:
                rej(sid, f"PRICE_OUT_OF_BAND ask={a:.2f} bid={q:.2f}")
    return out


def mid_window_yes_bid_allowed() -> bool:
    """Hard ban: mid-window passive YES bids on YouTube were rejected by validation."""
    return False
