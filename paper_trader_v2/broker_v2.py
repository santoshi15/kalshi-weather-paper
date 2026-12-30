#!/usr/bin/env python3
"""
v2.0 Paper Broker: Realistic FIFO Queue, Capital Accounting & Strict v2.0 Risk Controls.

STRICTLY READ-ONLY / LOCAL SIMULATION ONLY.
Subclasses PaperBroker (without modifying v1.0) to reuse battle-tested SQLite schema,
FIFO fill accounting, settlement reconciliation, and equity snapshotting, while
enforcing all validated v2.0 upgrades:
- Separate DB (paper_trading_v2.sqlite) and frozen v2.0 strategy hashes
- Two clean comparison accounts: acct_v2_2500 ($2,500) & acct_v2_1000 ($1,000)
- Strict 1-position-per-ticker across ALL strategies (zero S1+S2+S8 double-dipping)
- Hard 99c ban (price <= 0.98 for all makers) + queue_ahead_init <= 1,500 filter
- Hard high-price cap on >=85c bets: min($25, 1% of equity)
- Strategy-specific per-city ($35), per-bracket ($25), per-event ($50), per-region ($150) caps
- Global 15% per-region cap

KW-29 UNCAPPED account (acct_v2_2500_uncapped, sizing_mode="v2_uncapped"):
- Same signals, gates and cancels as the capped accounts; all portfolio caps and the daily
  drawdown halt are bypassed (see _compute_order_qty_uncapped for the exact sizing rule).
- KW-31: sized as an EVEN SPLIT: each bet = current equity / UNCAPPED_EVEN_SPLIT_DIVISOR (12), limited
  by available cash (label "v2.1 $2,500 Even split (1/12)"). Resting orders placed under the old
  all-available-cash rule are canceled once at startup (EVEN_SPLIT_RESIZE_CANCEL; see
  _migrate_even_split_resize).
- Fills use the identical base-class FIFO queue/trade-tape logic (process_fifo_trades).
- Per-SIGNAL "unlimited-cash liquidity capacity" is tracked in uncapped_trackers for every valid
  signal, funded (a real uncapped order was placed and linked) or unfunded (no cash, ticker already
  active, ...), and settled hypothetically (see the KW-29b section). The KW-29 table
  uncapped_liquidity is migrated into it once and no longer written. Capacity and hypothetical P&L
  IGNORE OUR OWN MARKET IMPACT and never touch account cash/orders/fills/positions/equity.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import math
import os
import sys
import uuid
from typing import Dict, Iterable, List, Optional, Tuple

sys.path.insert(0, "/workspace/kalshi-weather")
from paper_trader.paper_broker import (
    OrderBookSnapshot,
    PaperBroker,
    TradePrint,
    utc_now_iso,
    utc_today_str,
)
from paper_trader_v2.stations_v2 import get_station_region_v2
from paper_trader_v2.strategies_v2_frozen import (
    FROZEN_STRATEGIES_V2,
    PAPER_ACCOUNTS_V2,
    UNCAPPED_EVEN_SPLIT_DIVISOR,
    AccountConfigV2,
    StrategyConfigV2,
    is_uncapped_account,
    kalshi_maker_fee,
    kalshi_taker_fee,
)

log = logging.getLogger("paper_trader_v2")


UNCAPPED_LIQUIDITY_SCHEMA = """
CREATE TABLE IF NOT EXISTS uncapped_liquidity (
    order_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    ticker TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    limit_price REAL NOT NULL,
    qty_ordered INTEGER NOT NULL,
    queue_ahead_init REAL NOT NULL DEFAULT 0.0,
    displayed_depth_at_placement REAL NOT NULL DEFAULT 0.0,
    shadow_queue_ahead_rem REAL NOT NULL DEFAULT 0.0,
    shadow_last_trade_ts REAL NOT NULL DEFAULT 0.0,
    capacity_qty INTEGER NOT NULL DEFAULT 0,
    capacity_notional REAL NOT NULL DEFAULT 0.0,
    shadow_active INTEGER NOT NULL DEFAULT 1,
    shadow_end_reason TEXT,
    shadow_end_utc TEXT,
    created_utc TEXT NOT NULL,
    updated_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_uncapped_liq_ticker_active ON uncapped_liquidity(ticker, shadow_active);
"""

# KW-29b: one row per uncapped SIGNAL (funded or not). Supersedes uncapped_liquidity (legacy rows are
# copied in once by _migrate_legacy_uncapped_liquidity; the legacy table is kept read-only for rollback).
# HYPOTHETICAL ONLY: nothing in these tables ever writes accounts/orders/fills/positions/equity_curve.
UNCAPPED_TRACKER_COLUMNS: List[Tuple[str, str]] = [
    ("tracker_id", "TEXT PRIMARY KEY"),
    ("account_id", "TEXT NOT NULL"),
    ("strategy_id", "TEXT NOT NULL"),
    ("ticker", "TEXT NOT NULL"),
    ("event_ticker", "TEXT"),
    ("family", "TEXT"),
    ("station_code", "TEXT"),
    ("side", "TEXT NOT NULL"),
    ("order_type", "TEXT NOT NULL"),
    ("limit_price", "REAL NOT NULL"),            # maker limit / taker max price (dedup price)
    ("signal_price", "REAL"),                    # evaluated best bid (maker) / best ask (taker)
    ("dedup_key", "TEXT NOT NULL"),              # ticker|side|strategy|price
    ("fair_prob", "REAL"),
    ("close_time_utc", "TEXT"),
    ("funded", "INTEGER NOT NULL DEFAULT 0"),
    ("real_order_id", "TEXT"),
    ("real_qty_ordered", "INTEGER NOT NULL DEFAULT 0"),
    ("funded_utc", "TEXT"),
    ("unfunded_reason", "TEXT"),
    ("unfunded_reason_utc", "TEXT"),
    ("signal_count", "INTEGER NOT NULL DEFAULT 1"),
    ("last_signal_utc", "TEXT"),
    ("queue_ahead_init", "REAL NOT NULL DEFAULT 0.0"),
    ("displayed_depth_at_placement", "REAL NOT NULL DEFAULT 0.0"),
    ("shadow_queue_ahead_rem", "REAL NOT NULL DEFAULT 0.0"),
    ("shadow_last_trade_ts", "REAL NOT NULL DEFAULT 0.0"),
    ("capacity_qty", "INTEGER NOT NULL DEFAULT 0"),
    ("capacity_notional", "REAL NOT NULL DEFAULT 0.0"),
    ("capacity_fee", "REAL NOT NULL DEFAULT 0.0"),
    ("shadow_active", "INTEGER NOT NULL DEFAULT 1"),
    ("shadow_end_reason", "TEXT"),
    ("shadow_end_utc", "TEXT"),
    ("settlement_result", "TEXT"),
    ("settled_utc", "TEXT"),
    ("hypo_payout", "REAL"),
    ("hypo_fees", "REAL"),
    ("hypo_net_pnl", "REAL"),
    ("settle_checks", "INTEGER NOT NULL DEFAULT 0"),
    ("settle_last_checked_utc", "TEXT"),
    ("maint_skip_count", "INTEGER NOT NULL DEFAULT 0"),
    ("maint_fail_count", "INTEGER NOT NULL DEFAULT 0"),
    ("source", "TEXT NOT NULL DEFAULT 'signal'"),
    # KW-31: sizing rule of the linked REAL order (NULL = placed under the old all-cash rule or unfunded).
    ("real_sizing_divisor", "INTEGER"),
    ("real_sizing_slot_usd", "REAL"),
    ("created_utc", "TEXT NOT NULL"),
    ("updated_utc", "TEXT NOT NULL"),
]

UNCAPPED_TRACKER_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS uncapped_trackers (\n    "
    + ",\n    ".join(f"{c} {t}" for c, t in UNCAPPED_TRACKER_COLUMNS)
    + "\n);\n"
    + """
CREATE TABLE IF NOT EXISTS uncapped_maint_state (
    ticker TEXT PRIMARY KEY,
    last_polled_utc TEXT,
    last_ok_utc TEXT,
    polls INTEGER NOT NULL DEFAULT 0,
    fails INTEGER NOT NULL DEFAULT 0,
    skipped_cycles INTEGER NOT NULL DEFAULT 0,
    updated_utc TEXT
);
CREATE TABLE IF NOT EXISTS uncapped_tracker_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_utc TEXT NOT NULL
);
"""
)

UNCAPPED_TRACKER_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_unc_trk_ticker_active ON uncapped_trackers(ticker, shadow_active);
CREATE INDEX IF NOT EXISTS idx_unc_trk_dedup ON uncapped_trackers(dedup_key, settlement_result);
CREATE INDEX IF NOT EXISTS idx_unc_trk_real_order ON uncapped_trackers(real_order_id);
CREATE INDEX IF NOT EXISTS idx_unc_trk_unsettled ON uncapped_trackers(settlement_result, ticker);
"""

EVEN_SPLIT_MIGRATION_KEY = "even_split_resize_v1"
EVEN_SPLIT_RESIZE_CANCEL_REASON = "EVEN_SPLIT_RESIZE_CANCEL (order placed under previous all-cash rule)"
MAINT_META_KEY = "maint_latest"
MAINT_CUM_KEY = "maint_cumulative"
SETTLE_META_KEY = "settle_latest"


def tracker_dedup_key(ticker: str, side: str, strategy_id: str, price: float) -> str:
    return f"{ticker}|{side}|{strategy_id}|{round(float(price), 4):.4f}"


def norm_utc_iso(ts: Optional[str]) -> Optional[str]:
    """Normalize an ISO timestamp ('...Z' or offset) to utc_now_iso()'s format; None if unparseable."""
    if not ts:
        return None
    try:
        d = dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    except ValueError:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    return d.astimezone(dt.timezone.utc).isoformat()


def hypothetical_settlement(side: str, result: str, cap_qty: int, cap_notional: float, cap_fee: float
                            ) -> Tuple[float, float, float]:
    """(payout, fees, net) for an unlimited-cash tracker: winning side pays $1/contract, losing $0."""
    payout = float(cap_qty) if side == result else 0.0
    fees = round(float(cap_fee or 0.0), 6)
    return round(payout, 6), fees, round(payout - float(cap_notional or 0.0) - fees, 6)


def fifo_fill_for_print(
    side: str, limit_p: float, q_ahead: float, tr: TradePrint, qty_rem: float
) -> Tuple[int, float]:
    """Pure replica of the per-print FIFO rule in PaperBroker.process_fifo_trades.

    Returns (fill_now, new_q_ahead). Used ONLY for the uncapped shadow-liquidity tracker
    (qty_rem = inf); the real fills for every account still go through the untouched base
    implementation, so capped-account fill behaviour is unchanged.
    """
    side_price = tr.yes_price if side == "yes" else round(1.0 - tr.yes_price, 4)
    hits_our_bid = (tr.taker_side == "no") if side == "yes" else (tr.taker_side == "yes")
    if side_price < limit_p - 1e-4:
        return int(min(qty_rem, math.floor(tr.count))), 0.0
    if abs(side_price - limit_p) <= 1e-4 and hits_our_bid:
        if tr.count <= q_ahead:
            return 0, round(q_ahead - tr.count, 4)
        excess = tr.count - q_ahead
        return int(min(qty_rem, math.floor(excess))), 0.0
    return 0, q_ahead


def max_maker_qty(budget: float, price: float) -> int:
    """Largest q with round(q * price, 6) <= budget (notional as stored never exceeds the budget)."""
    if budget <= 0.0 or price <= 0.0:
        return 0
    q = int(math.floor(budget / price + 1e-9))
    while q > 0 and round(q * price, 6) > round(budget, 6):
        q -= 1
    return q


def max_taker_qty(budget: float, price: float) -> int:
    """Largest q with q * price + exact kalshi_taker_fee(q, price) <= budget (single-price estimate)."""
    if budget <= 0.0 or price <= 0.0:
        return 0
    per_c = price + 0.07 * price * (1.0 - price)
    q = int(math.floor(budget / per_c)) + 1
    while q > 0 and q * price + kalshi_taker_fee(q, price) > budget + 1e-9:
        q -= 1
    return q


def taker_sweep(levels: List[Tuple[float, float]], qty: int) -> List[Tuple[float, int]]:
    """Same level-walk as place_taker_order: [(ask_price, contracts)] for up to qty contracts."""
    out: List[Tuple[float, int]] = []
    rem = qty
    for ask_p, avail in levels:
        take = min(rem, int(math.floor(avail)))
        if take > 0:
            out.append((ask_p, take))
            rem -= take
        if rem <= 0:
            break
    return out


def taker_sweep_cost(levels: List[Tuple[float, float]], qty: int) -> Tuple[int, float, float]:
    """(filled_qty, notional, taker_fee) for sweeping up to qty contracts."""
    sl = taker_sweep(levels, qty)
    filled = sum(q for _, q in sl)
    if filled <= 0:
        return 0, 0.0, 0.0
    notional = sum(p * q for p, q in sl)
    return filled, notional, kalshi_taker_fee(filled, notional / filled)


class PaperBrokerV2(PaperBroker):
    """v2.1 Paper Broker with strict cross-strategy ticker uniqueness, region count caps & v2.1 risk caps."""

    def _init_schema(self) -> None:
        super()._init_schema()
        # KW-29: purely additive (CREATE ... IF NOT EXISTS); safe on the existing Neon-restored DB.
        self.conn.executescript(UNCAPPED_LIQUIDITY_SCHEMA)
        # KW-29b: per-signal trackers. Additive + idempotent: CREATE IF NOT EXISTS, then ADD any
        # column missing from an older copy of the table, then copy legacy rows once (INSERT OR IGNORE).
        self.conn.executescript(UNCAPPED_TRACKER_SCHEMA)
        have = {r[1] for r in self.conn.execute("PRAGMA table_info(uncapped_trackers)")}
        for col, decl in UNCAPPED_TRACKER_COLUMNS:
            if col not in have:
                d = decl.replace("PRIMARY KEY", "").replace("NOT NULL", "")
                if col in ("created_utc", "updated_utc", "dedup_key"):
                    d = "TEXT"  # cannot ADD a NOT NULL column without default
                self.conn.execute(f"ALTER TABLE uncapped_trackers ADD COLUMN {col} {d}")
        self.conn.executescript(UNCAPPED_TRACKER_INDEXES)
        self._migrate_legacy_uncapped_liquidity()
        self.conn.commit()

    def _migrate_legacy_uncapped_liquidity(self) -> int:
        """Copy KW-29 uncapped_liquidity rows (one per REAL uncapped order) into uncapped_trackers as
        funded trackers keyed tracker_id = 'TRK-L-<order_id>'. Idempotent (INSERT OR IGNORE). Live
        shadows keep their queue/tape cursor and continue. Rows whose shadow already ended with
        'MARKET_SETTLED (yes|no)' get the hypothetical settlement derived from that recorded result
        (no market data is backfilled). The legacy table is never written again."""
        rows = self.conn.execute(
            """
            SELECT ul.*, o.event_ticker AS o_event, o.family AS o_family, o.station_code AS o_station,
                   o.fair_prob AS o_fair
            FROM uncapped_liquidity ul LEFT JOIN orders o ON o.order_id = ul.order_id
            WHERE NOT EXISTS (SELECT 1 FROM uncapped_trackers t WHERE t.tracker_id = 'TRK-L-' || ul.order_id)
            """
        ).fetchall()
        n = 0
        for r in rows:
            cap_q = int(r["capacity_qty"] or 0)
            cap_n = float(r["capacity_notional"] or 0.0)
            fee = 0.0
            if r["order_type"] == "taker" and cap_q > 0:
                fee = kalshi_taker_fee(cap_q, cap_n / cap_q)
            result = None
            reason = r["shadow_end_reason"] or ""
            for res in ("yes", "no"):
                if reason == f"MARKET_SETTLED ({res})":
                    result = res
            payout = fees = net = None
            if result:
                payout, fees, net = hypothetical_settlement(r["side"], result, cap_q, cap_n, fee)
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO uncapped_trackers
                (tracker_id, account_id, strategy_id, ticker, event_ticker, family, station_code, side,
                 order_type, limit_price, signal_price, dedup_key, fair_prob, close_time_utc, funded,
                 real_order_id, real_qty_ordered, funded_utc, signal_count, last_signal_utc,
                 queue_ahead_init, displayed_depth_at_placement, shadow_queue_ahead_rem, shadow_last_trade_ts,
                 capacity_qty, capacity_notional, capacity_fee, shadow_active, shadow_end_reason, shadow_end_utc,
                 settlement_result, settled_utc, hypo_payout, hypo_fees, hypo_net_pnl, source,
                 created_utc, updated_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, 'legacy_uncapped_liquidity', ?, ?)
                """,
                (
                    "TRK-L-" + r["order_id"], r["account_id"], r["strategy_id"], r["ticker"], r["o_event"],
                    r["o_family"], r["o_station"], r["side"], r["order_type"], float(r["limit_price"]),
                    float(r["limit_price"]),
                    tracker_dedup_key(r["ticker"], r["side"], r["strategy_id"], r["limit_price"]),
                    r["o_fair"], r["order_id"], int(r["qty_ordered"] or 0), r["created_utc"], r["created_utc"],
                    float(r["queue_ahead_init"] or 0.0), float(r["displayed_depth_at_placement"] or 0.0),
                    float(r["shadow_queue_ahead_rem"] or 0.0), float(r["shadow_last_trade_ts"] or 0.0),
                    cap_q, round(cap_n, 6), fee, int(r["shadow_active"] or 0), r["shadow_end_reason"],
                    r["shadow_end_utc"], result, r["shadow_end_utc"] if result else None, payout, fees, net,
                    r["created_utc"], utc_now_iso(),
                ),
            )
            n += cur.rowcount or 0
        return n

    def _register_frozen_strategies(self) -> None:
        now = utc_now_iso()
        for sid, cfg in FROZEN_STRATEGIES_V2.items():
            row = self.conn.execute(
                "SELECT config_hash FROM strategy_versions WHERE strategy_id = ?", (sid,)
            ).fetchone()
            if row is None:
                self.conn.execute(
                    """
                    INSERT INTO strategy_versions
                    (strategy_id, version, name, family, order_type, config_hash, config_json, registered_utc, enabled)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
                    """,
                    (
                        cfg.strategy_id,
                        cfg.version,
                        cfg.name,
                        cfg.family,
                        cfg.order_type,
                        cfg.config_hash,
                        json.dumps(cfg.to_dict(), sort_keys=True),
                        now,
                    ),
                )
            elif row["config_hash"] != cfg.config_hash:
                raise RuntimeError(
                    f"FROZEN STRATEGY IMMUTABILITY VIOLATION for {sid}: "
                    f"DB hash={row['config_hash']} != code hash={cfg.config_hash}. "
                    f"Bump version (e.g. v2.2) instead of mutating a frozen strategy!"
                )
            else:
                self.conn.execute(
                    "UPDATE strategy_versions SET enabled = 1 WHERE strategy_id = ?", (sid,)
                )
        # Disable any legacy/retired strategies (e.g. v2.0 / S9) not in FROZEN_STRATEGIES_V2
        active_ids = tuple(FROZEN_STRATEGIES_V2.keys())
        if active_ids:
            placeholders = ",".join("?" for _ in active_ids)
            self.conn.execute(
                f"UPDATE strategy_versions SET enabled = 0 WHERE strategy_id NOT IN ({placeholders})",
                active_ids,
            )
        self.conn.commit()

    def _init_accounts(self) -> None:
        now = utc_now_iso()
        today = utc_today_str()
        for aid, cfg in PAPER_ACCOUNTS_V2.items():
            row = self.conn.execute(
                "SELECT account_id FROM accounts WHERE account_id = ?", (aid,)
            ).fetchone()
            if row is None:
                self.conn.execute(
                    """
                    INSERT INTO accounts
                    (account_id, label, sizing_mode, starting_equity, cash_available,
                     reserved_orders, locked_positions, realized_pnl, fees_paid,
                     peak_equity, max_drawdown_pct, daily_start_equity, daily_date_utc,
                     halted, halt_reason, updated_utc)
                    VALUES (?, ?, ?, ?, ?, 0.0, 0.0, 0.0, 0.0, ?, 0.0, ?, ?, 0, NULL, ?)
                    """,
                    (
                        cfg.account_id,
                        cfg.label,
                        cfg.sizing_mode,
                        cfg.starting_equity,
                        cfg.starting_equity,
                        cfg.starting_equity,
                        cfg.starting_equity,
                        today,
                        now,
                    ),
                )
        self.conn.commit()
        self._sync_uncapped_labels()
        self._migrate_even_split_resize()

    def _sync_uncapped_labels(self) -> int:
        """KW-31: idempotently set the display label of EXISTING uncapped accounts (e.g. the Neon-restored
        "v2.1 $2,500 Uncapped" row) to the config label. Touches ONLY accounts.label: no balances, no
        updated_utc, no history."""
        n = 0
        for aid, cfg in PAPER_ACCOUNTS_V2.items():
            if cfg.sizing_mode != "v2_uncapped":
                continue
            cur = self.conn.execute(
                "UPDATE accounts SET label = ? WHERE account_id = ? AND label IS NOT ?",
                (cfg.label, aid, cfg.label),
            )
            n += cur.rowcount or 0
        if n:
            self.conn.commit()
            log.info("KW-31: updated label of %d uncapped account(s)", n)
        return n

    def _migrate_even_split_resize(self) -> dict:
        """KW-31 one-time startup migration (idempotent).

        Resting uncapped maker orders placed under the previous all-available-cash rule are canceled through
        the NORMAL cancel path (cancel_order: releases the reserved cash, ends the linked shadow) with reason
        EVEN_SPLIT_RESIZE_CANCEL. A partially filled order loses only its unfilled remainder (base
        cancel_order -> 'canceled_partial'); its fills and open position are never touched.

        Old vs new orders are distinguished durably two ways: (1) a migration flag stored in
        uncapped_tracker_meta (part of the SQLite DB that is backed up/restored), written once the migration
        has run, after which this never cancels anything again; (2) even-split orders link to a tracker with
        real_sizing_divisor set, and such orders are never selected even if the flag were missing.
        """
        if self.conn.execute(
            "SELECT 1 FROM uncapped_tracker_meta WHERE key = ?", (EVEN_SPLIT_MIGRATION_KEY,)
        ).fetchone():
            return {"already_done": True, **(self.get_tracker_meta(EVEN_SPLIT_MIGRATION_KEY) or {})}
        unc = tuple(a for a in PAPER_ACCOUNTS_V2 if is_uncapped_account(a))
        rows = []
        if unc:
            ph = ",".join("?" for _ in unc)
            rows = self.conn.execute(
                f"""
                SELECT o.order_id, o.account_id, o.ticker, o.qty_filled, o.qty_remaining, o.capital_reserved,
                       o.status
                FROM orders o
                WHERE o.account_id IN ({ph}) AND o.order_type = 'maker' AND o.status IN ('open', 'partial')
                  AND NOT EXISTS (SELECT 1 FROM uncapped_trackers t
                                  WHERE t.real_order_id = o.order_id AND t.real_sizing_divisor IS NOT NULL)
                ORDER BY o.created_utc ASC
                """,
                unc,
            ).fetchall()
        canceled, partial, released = [], [], 0.0
        for r in rows:
            reserved = float(r["capital_reserved"] or 0.0)
            if self.cancel_order(r["order_id"], EVEN_SPLIT_RESIZE_CANCEL_REASON):
                released += reserved
                (partial if int(r["qty_filled"] or 0) > 0 else canceled).append(r["order_id"])
                log.warning(
                    "KW-31: %s %s on %s (filled=%s, released $%.2f)", EVEN_SPLIT_RESIZE_CANCEL_REASON,
                    r["order_id"], r["ticker"], r["qty_filled"], reserved,
                )
        info = {
            "divisor": UNCAPPED_EVEN_SPLIT_DIVISOR,
            "done_utc": utc_now_iso(),
            "canceled_unfilled": canceled,
            "canceled_partial_remainder": partial,
            "released_usd": round(released, 6),
        }
        self.set_tracker_meta(EVEN_SPLIT_MIGRATION_KEY, info)
        return {"already_done": False, **info}

    def _update_equity_metrics(self, account_id: str) -> None:
        acct = self.get_account(account_id)
        cfg = PAPER_ACCOUNTS_V2[account_id]
        eq = self.account_equity(acct)
        peak = max(float(acct["peak_equity"]), eq)
        dd_pct = max(0.0, (peak - eq) / peak) if peak > 0 else 0.0
        max_dd = max(float(acct["max_drawdown_pct"]), dd_pct)

        daily_start = float(acct["daily_start_equity"])
        daily_dd = (daily_start - eq) / daily_start if daily_start > 0 else 0.0
        halted = int(acct["halted"])
        halt_reason = acct["halt_reason"]
        # KW-29: the uncapped account is NEVER halted by the daily drawdown stop.
        if cfg.sizing_mode != "v2_uncapped" and daily_dd >= cfg.max_daily_drawdown_pct and not halted:
            halted = 1
            halt_reason = f"DAILY_DRAWDOWN_LIMIT ({daily_dd*100:.2f}% >= {cfg.max_daily_drawdown_pct*100:.1f}%)"

        self.conn.execute(
            """
            UPDATE accounts
            SET peak_equity = ?, max_drawdown_pct = ?, halted = ?, halt_reason = ?, updated_utc = ?
            WHERE account_id = ?
            """,
            (peak, max_dd, halted, halt_reason, utc_now_iso(), account_id),
        )

    def has_active_order_or_position_any_strategy(self, account_id: str, ticker: str) -> bool:
        """STRICT v2.0 RULE: At most 1 active order or open position per ticker across ALL strategies."""
        o = self.conn.execute(
            "SELECT 1 FROM orders WHERE account_id = ? AND ticker = ? AND status IN ('open', 'partial') LIMIT 1",
            (account_id, ticker),
        ).fetchone()
        if o:
            return True
        p = self.conn.execute(
            "SELECT 1 FROM positions WHERE account_id = ? AND ticker = ? AND status = 'open' LIMIT 1",
            (account_id, ticker),
        ).fetchone()
        return p is not None

    def get_strategy_exposure(
        self, account_id: str, strategy_id: str
    ) -> Tuple[Dict[str, float], Dict[str, float]]:
        """Return (region_exposure_usd, event_exposure_usd) for a specific strategy."""
        reg_exp: Dict[str, float] = {}
        ev_exp: Dict[str, float] = {}
        for row in self.conn.execute(
            """
            SELECT region, event_ticker, SUM(capital_reserved) AS amt
            FROM orders
            WHERE account_id = ? AND strategy_id = ? AND status IN ('open', 'partial')
            GROUP BY region, event_ticker
            """,
            (account_id, strategy_id),
        ):
            r, e, amt = row["region"], row["event_ticker"], float(row["amt"] or 0.0)
            reg_exp[r] = reg_exp.get(r, 0.0) + amt
            ev_exp[e] = ev_exp.get(e, 0.0) + amt
        for row in self.conn.execute(
            """
            SELECT region, event_ticker, SUM(cost_basis) AS amt
            FROM positions
            WHERE account_id = ? AND strategy_id = ? AND status = 'open'
            GROUP BY region, event_ticker
            """,
            (account_id, strategy_id),
        ):
            r, e, amt = row["region"], row["event_ticker"], float(row["amt"] or 0.0)
            reg_exp[r] = reg_exp.get(r, 0.0) + amt
            ev_exp[e] = ev_exp.get(e, 0.0) + amt
        return reg_exp, ev_exp

    def get_strategy_region_position_counts(
        self, account_id: str, strategy_id: str
    ) -> Dict[str, int]:
        """Return count of distinct active tickers (open/partial orders + open positions) per region."""
        reg_tickers: Dict[str, set] = {}
        for row in self.conn.execute(
            """
            SELECT region, ticker FROM orders
            WHERE account_id = ? AND strategy_id = ? AND status IN ('open', 'partial')
            """,
            (account_id, strategy_id),
        ):
            reg_tickers.setdefault(row["region"], set()).add(row["ticker"])
        for row in self.conn.execute(
            """
            SELECT region, ticker FROM positions
            WHERE account_id = ? AND strategy_id = ? AND status = 'open'
            """,
            (account_id, strategy_id),
        ):
            reg_tickers.setdefault(row["region"], set()).add(row["ticker"])
        return {r: len(ts) for r, ts in reg_tickers.items()}

    def compute_order_qty_v2(
        self,
        account_id: str,
        strategy: StrategyConfigV2,
        ticker: str,
        price: float,
        region: str,
        event_ticker: str,
        visible_liquidity_qty: float,
        queue_ahead: float = 0.0,
    ) -> Tuple[int, Optional[str]]:
        """Compute risk-capped contract quantity under strict v2.0 portfolio rules."""
        self.roll_daily_drawdown_if_needed(account_id)
        acct = self.get_account(account_id)
        cfg = PAPER_ACCOUNTS_V2[account_id]

        if cfg.sizing_mode == "v2_uncapped":
            return self._compute_order_qty_uncapped(
                acct, strategy, ticker, price, visible_liquidity_qty, queue_ahead
            )

        if int(acct["halted"]):
            return 0, f"ACCOUNT_HALTED:{acct['halt_reason']}"

        # 1. Strict 1-position-per-ticker across ALL strategies
        if self.has_active_order_or_position_any_strategy(account_id, ticker):
            return 0, "TICKER_ALREADY_ACTIVE"

        # 2. Hard 99c ban & queue-ahead filter for makers
        if strategy.order_type == "maker":
            if price > 0.98 + 1e-6:
                return 0, "PRICE_99C_BANNED"
            if strategy.max_queue_ahead is not None and queue_ahead > strategy.max_queue_ahead:
                return 0, "QUEUE_AHEAD_GT_1500"

        eq = self.account_equity(acct)
        cash = float(acct["cash_available"])
        reg_exp, ev_exp = self.get_exposure(account_id)
        s_reg_exp, s_ev_exp = self.get_strategy_exposure(account_id, strategy.strategy_id)

        # Base target notional: 3% of equity, bounded by liquidity
        target_usd = eq * cfg.max_equity_pct_per_trade
        if visible_liquidity_qty > 0:
            liq_cap_usd = max(25.0, 0.25 * visible_liquidity_qty * price)
            target_usd = min(target_usd, liq_cap_usd)

        # 3. Hard high-price cap on any >=85c bet: min($25, 1% of equity)
        if price >= cfg.high_price_threshold - 1e-6:
            hi_cap = min(cfg.high_price_cap_usd, eq * cfg.high_price_cap_pct)
            target_usd = min(target_usd, hi_cap)

        # 4. Strategy per-position cap (e.g. $35 for S1_v2, $25 for S7_v2 & S9_NEW)
        if strategy.per_position_cap_usd is not None:
            target_usd = min(target_usd, strategy.per_position_cap_usd)

        # 5. Global & strategy per-region cap + synoptic cluster max cities/region
        if strategy.max_positions_per_region is not None:
            s_reg_counts = self.get_strategy_region_position_counts(account_id, strategy.strategy_id)
            if s_reg_counts.get(region, 0) >= strategy.max_positions_per_region:
                return 0, "REGION_MAX_POSITIONS_EXCEEDED"
        reg_cap_rem = max(0.0, eq * cfg.max_region_pct - reg_exp.get(region, 0.0))
        if strategy.per_region_cap_usd is not None:
            s_reg_rem = max(0.0, strategy.per_region_cap_usd - s_reg_exp.get(region, 0.0))
            reg_cap_rem = min(reg_cap_rem, s_reg_rem)
        if reg_cap_rem < price * strategy.min_qty:
            return 0, "REGION_CAP_EXCEEDED"

        # 6. Per-event cap:
        # For KXRAIN, all 42 cities share one daily event_ticker (e.g. KXRAIN-26DEC27),
        # so per-city ($35) + per-region ($150 / 15%) govern instead of a single nationwide cap.
        # For KXHIGH / KXLOW / KXTEMP, event_ticker is one city+day, so apply event caps!
        ev_cap_rem = float("inf")
        if strategy.family != "KXRAIN":
            ev_cap_rem = max(0.0, eq * cfg.max_event_pct - ev_exp.get(event_ticker, 0.0))
        if strategy.per_event_cap_usd is not None:
            s_ev_rem = max(0.0, strategy.per_event_cap_usd - s_ev_exp.get(event_ticker, 0.0))
            ev_cap_rem = min(ev_cap_rem, s_ev_rem)
        if ev_cap_rem < price * strategy.min_qty:
            return 0, "EVENT_CAP_EXCEEDED"

        # 7. Cash available check
        fee_mult = 1.02 if strategy.order_type == "taker" else 1.0
        allowed_usd = min(target_usd, reg_cap_rem, ev_cap_rem, cash / fee_mult)
        qty = int(math.floor(allowed_usd / price))

        if strategy.order_type == "taker" and visible_liquidity_qty > 0:
            qty = min(qty, int(math.floor(visible_liquidity_qty)))

        if qty < strategy.min_qty:
            if cash / fee_mult < price * strategy.min_qty:
                return 0, "INSUFFICIENT_CASH"
            return 0, "INSUFFICIENT_LIQUIDITY_OR_MIN_QTY"

        fee = kalshi_taker_fee(qty, price) if strategy.order_type == "taker" else 0.0
        if qty * price + fee > cash + 1e-6:
            qty = max(0, qty - 1)
            if qty < strategy.min_qty:
                return 0, "INSUFFICIENT_CASH"

        return qty, None

    def _compute_order_qty_uncapped(
        self,
        acct,
        strategy: StrategyConfigV2,
        ticker: str,
        price: float,
        visible_liquidity_qty: float,
        queue_ahead: float,
    ) -> Tuple[int, Optional[str]]:
        """KW-29 UNCAPPED sizing (acct_v2_2500_uncapped only).

        KEPT (same as capped): 1 active order/position per ticker across strategies, 99c ban and
        queue_ahead <= max_queue_ahead for makers, strategy min_qty, cash/no leverage. Signal gates,
        price bands and cancels are applied upstream/downstream exactly as for capped accounts.

        REMOVED: halted flag (never blocks), 3%-of-equity target, liquidity cap max($25, 25% depth),
        >=85c high-price cap, strategy per_position_cap_usd, global/strategy region caps,
        max_positions_per_region, global/strategy event caps.

        SIZING RULE (KW-31 even split; supersedes the KW-29 all-available-cash rule):
          slot   = current account equity / UNCAPPED_EVEN_SPLIT_DIVISOR (12), recomputed from
                   self.account_equity (cash + reserved + locked, at cost) at every placement.
          budget = min(slot, cash_available)  (a partial slot uses whatever cash is left).
          Maker: qty = floor(budget / limit_price). No depth-based cap at placement: displayed bid depth
                 at/above our price is the queue AHEAD of us, not fillable volume. Actual fills are
                 bounded later by the real trade tape through the FIFO queue (process_fifo_trades).
          Taker: qty = min(max q with q*price + kalshi_taker_fee(q, price) <= budget,
                           floor(displayed ask depth at or below max_price)).
                 place_taker_order trims further so the real multi-level sweep notional + exact fee
                 never exceeds the slot or cash_available (no negative cash).
          Both:  qty < strategy.min_qty -> rejected. Cash for resting makers is reserved exactly as for
                 capped accounts.
        """
        account_id = acct["account_id"]
        if self.has_active_order_or_position_any_strategy(account_id, ticker):
            return 0, "TICKER_ALREADY_ACTIVE"
        if strategy.order_type == "maker":
            if price > 0.98 + 1e-6:
                return 0, "PRICE_99C_BANNED"
            if strategy.max_queue_ahead is not None and queue_ahead > strategy.max_queue_ahead:
                return 0, "QUEUE_AHEAD_GT_1500"

        slot, cash = self.uncapped_slot_usd(acct)
        budget = min(slot, cash)
        p = round(float(price), 4)
        if p <= 0.0 or budget <= 0.0:
            return 0, "INSUFFICIENT_CASH"

        if strategy.order_type == "maker":
            qty = max_maker_qty(budget, p)
        else:
            qty = max_taker_qty(budget, p)
            qty = min(qty, int(math.floor(max(0.0, visible_liquidity_qty))))
        budget_qty = qty if strategy.order_type == "maker" else max_taker_qty(budget, p)

        if qty < strategy.min_qty:
            if budget_qty < strategy.min_qty:
                return 0, ("INSUFFICIENT_CASH" if cash < slot else "EVEN_SPLIT_SLOT_BELOW_MIN_QTY")
            return 0, "INSUFFICIENT_LIQUIDITY_OR_MIN_QTY"
        return qty, None

    def uncapped_slot_usd(self, acct) -> Tuple[float, float]:
        """(even-split slot USD = equity / UNCAPPED_EVEN_SPLIT_DIVISOR, cash_available), both rounded to 1e-6."""
        eq = self.account_equity(acct)
        slot = round(max(0.0, eq) / UNCAPPED_EVEN_SPLIT_DIVISOR, 6)
        return slot, round(float(acct["cash_available"]), 6)

    # --------------------------------------------------------------------------
    # KW-29b UNCAPPED SIGNAL TRACKERS (unlimited-cash liquidity capacity; HYPOTHETICAL ONLY)
    # --------------------------------------------------------------------------
    # One tracker per valid signal (ticker/side/strategy/price) for each uncapped account, created by
    # the engine BEFORE the per-account loop so it exists whether or not the account can fund it.
    #   maker: dedup while live (shadow_active=1). Same initial queue (book.bid_depth_at_or_above),
    #          same tape cursor as a real order (latest_tr_ts), same FIFO/trade-through rule
    #          (fifo_fill_for_print), same cancel predicate (_stale_cancel_reason), disabled strategies.
    #   taker: dedup until settlement. capacity = displayed ask depth at/below max price, exact taker fee
    #          (kalshi_taker_fee on the sweep, like place_taker_order). Overlap rule: ask levels at or
    #          below the highest max price of any UNSETTLED taker tracker on the same ticker/side were
    #          already counted, so a new taker tracker only counts levels priced above that ceiling.
    # A real uncapped order LINKS to the matching live tracker (funded=1) instead of adding a row.
    # Nothing here writes accounts/orders/fills/positions/equity_curve or emits events. Capacity ignores
    # our own market impact, and independent trackers on one ticker can count the same prints.

    def _end_shadow(self, where_sql: str, params: tuple, reason: str) -> int:
        now = utc_now_iso()
        cur = self.conn.execute(
            f"""
            UPDATE uncapped_trackers
            SET shadow_active = 0, shadow_end_reason = ?, shadow_end_utc = ?, updated_utc = ?
            WHERE shadow_active = 1 AND {where_sql}
            """,
            (reason, now, now) + params,
        )
        return cur.rowcount or 0

    def _insert_tracker(self, **f) -> str:
        now = f.pop("now", None) or utc_now_iso()
        f.setdefault("tracker_id", f"TRK-{uuid.uuid4().hex[:12]}")
        f.setdefault("created_utc", now)
        f.setdefault("updated_utc", now)
        f.setdefault("last_signal_utc", now)
        cols = list(f.keys())
        self.conn.execute(
            f"INSERT INTO uncapped_trackers ({','.join(cols)}) VALUES ({','.join('?' for _ in cols)})",
            tuple(f[c] for c in cols),
        )
        return f["tracker_id"]

    def _find_live_tracker(self, account_id: str, key: str, order_type: str, unlinked_only: bool = False):
        cond = "shadow_active = 1 AND settlement_result IS NULL" if order_type == "maker" else "settlement_result IS NULL"
        if unlinked_only:
            cond += " AND real_order_id IS NULL"
        return self.conn.execute(
            f"""
            SELECT * FROM uncapped_trackers
            WHERE account_id = ? AND dedup_key = ? AND order_type = ? AND {cond}
            ORDER BY created_utc ASC LIMIT 1
            """,
            (account_id, key, order_type),
        ).fetchone()

    def _taker_uncounted_levels(
        self, account_id: str, ticker: str, side: str, levels: List[Tuple[float, float]]
    ) -> List[Tuple[float, float]]:
        row = self.conn.execute(
            """
            SELECT MAX(limit_price) FROM uncapped_trackers
            WHERE account_id = ? AND ticker = ? AND side = ? AND order_type = 'taker' AND settlement_result IS NULL
            """,
            (account_id, ticker, side),
        ).fetchone()
        ceiling = row[0] if row else None
        if ceiling is None:
            return list(levels)
        return [(p, q) for p, q in levels if p > float(ceiling) + 1e-6]

    @staticmethod
    def _taker_capacity(levels: Iterable[Tuple[float, float]]) -> Tuple[int, float, float]:
        q = 0
        notional = 0.0
        for p, a in levels:
            take = int(math.floor(a))
            if take > 0:
                q += take
                notional += p * take
        fee = kalshi_taker_fee(q, notional / q) if q > 0 else 0.0
        return q, round(notional, 6), fee

    def track_uncapped_signal(
        self,
        account_id: str,
        strategy: StrategyConfigV2,
        ticker: str,
        event_ticker: str,
        station_code: str,
        side: str,
        price: float,
        book: OrderBookSnapshot,
        last_trade_ts_seen: float,
        fair_prob: float,
        close_time: Optional[str] = None,
        max_price: Optional[float] = None,
    ) -> Tuple[str, bool]:
        """Create (or re-use) the unlimited-cash tracker for one valid signal. Returns (tracker_id, created).

        Never touches cash/reservations/orders. Maker price = signal limit price; taker price = max price.
        """
        now = utc_now_iso()
        close = norm_utc_iso(close_time)
        is_maker = strategy.order_type == "maker"
        limit = round(float(price if is_maker or max_price is None else max_price), 4)
        key = tracker_dedup_key(ticker, side, strategy.strategy_id, limit)
        existing = self._find_live_tracker(account_id, key, strategy.order_type)
        if existing is not None:
            self.conn.execute(
                """
                UPDATE uncapped_trackers
                SET signal_count = signal_count + 1, last_signal_utc = ?,
                    close_time_utc = COALESCE(close_time_utc, ?), updated_utc = ?
                WHERE tracker_id = ?
                """,
                (now, close, now, existing["tracker_id"]),
            )
            self.conn.commit()
            return existing["tracker_id"], False

        common = dict(
            account_id=account_id, strategy_id=strategy.strategy_id, ticker=ticker, event_ticker=event_ticker,
            family=strategy.family, station_code=station_code, side=side, order_type=strategy.order_type,
            limit_price=limit, signal_price=round(float(price), 4), dedup_key=key, fair_prob=fair_prob,
            close_time_utc=close, now=now,
        )
        if is_maker:
            q_ahead = float(book.bid_depth_at_or_above(side, limit))
            tid = self._insert_tracker(
                **common, queue_ahead_init=q_ahead, displayed_depth_at_placement=q_ahead,
                shadow_queue_ahead_rem=q_ahead, shadow_last_trade_ts=float(last_trade_ts_seen), shadow_active=1,
            )
        else:
            all_lv = book.ask_depth_at_or_below(side, limit)
            cq, cn, fee = self._taker_capacity(self._taker_uncounted_levels(account_id, ticker, side, all_lv))
            tid = self._insert_tracker(
                **common, displayed_depth_at_placement=float(sum(a for _, a in all_lv)), capacity_qty=cq,
                capacity_notional=cn, capacity_fee=fee, shadow_active=0, shadow_end_reason="TAKER_IMMEDIATE",
                shadow_end_utc=now,
            )
        self.conn.commit()
        return tid, True

    def mark_tracker_unfunded(self, tracker_id: str, reason: str) -> bool:
        """Record why the uncapped account did NOT place a real order for this signal (latest reason)."""
        now = utc_now_iso()
        cur = self.conn.execute(
            """
            UPDATE uncapped_trackers SET unfunded_reason = ?, unfunded_reason_utc = ?, updated_utc = ?
            WHERE tracker_id = ? AND real_order_id IS NULL
            """,
            (reason, now, now, tracker_id),
        )
        self.conn.commit()
        return bool(cur.rowcount)

    def _link_maker_order_tracker(
        self, account_id, strategy, ticker, event_ticker, station_code, side, limit_price, qty, order_id,
        queue_ahead, last_trade_ts_seen, fair_prob, now, slot=None,
    ) -> str:
        key = tracker_dedup_key(ticker, side, strategy.strategy_id, limit_price)
        live = self._find_live_tracker(account_id, key, "maker", unlinked_only=True)
        if live is not None:
            # Keep the tracker's own (earliest-signal) queue position / tape cursor; never double count.
            self.conn.execute(
                """
                UPDATE uncapped_trackers
                SET funded = 1, real_order_id = ?, real_qty_ordered = ?, funded_utc = ?, updated_utc = ?,
                    real_sizing_divisor = ?, real_sizing_slot_usd = ?
                WHERE tracker_id = ?
                """,
                (order_id, qty, now, now, UNCAPPED_EVEN_SPLIT_DIVISOR, slot, live["tracker_id"]),
            )
            return live["tracker_id"]
        # Shadow starts from the SAME queue position / tape cursor as the real order.
        return self._insert_tracker(
            account_id=account_id, strategy_id=strategy.strategy_id, ticker=ticker, event_ticker=event_ticker,
            family=strategy.family, station_code=station_code, side=side, order_type="maker",
            limit_price=limit_price, signal_price=limit_price, dedup_key=key, fair_prob=fair_prob, funded=1,
            real_order_id=order_id, real_qty_ordered=qty, funded_utc=now, queue_ahead_init=queue_ahead,
            displayed_depth_at_placement=queue_ahead, shadow_queue_ahead_rem=queue_ahead,
            shadow_last_trade_ts=float(last_trade_ts_seen), shadow_active=1, source="order",
            real_sizing_divisor=UNCAPPED_EVEN_SPLIT_DIVISOR, real_sizing_slot_usd=slot, now=now,
        )

    def _link_taker_order_tracker(
        self, account_id, strategy, ticker, event_ticker, station_code, side, max_price, levels, order_id,
        total_filled, total_notional, avg_price, fair_prob, now, slot=None,
    ) -> str:
        limit = round(float(max_price), 4)
        key = tracker_dedup_key(ticker, side, strategy.strategy_id, limit)
        live = self._find_live_tracker(account_id, key, "taker", unlinked_only=True)
        if live is not None:
            cq, cn, fee = int(live["capacity_qty"]), float(live["capacity_notional"]), float(live["capacity_fee"])
            if total_filled > cq:  # capacity is never below what was actually bought
                cq, cn = total_filled, round(total_notional, 6)
                fee = kalshi_taker_fee(cq, cn / cq)
            self.conn.execute(
                """
                UPDATE uncapped_trackers
                SET funded = 1, real_order_id = ?, real_qty_ordered = ?, funded_utc = ?, capacity_qty = ?,
                    capacity_notional = ?, capacity_fee = ?, updated_utc = ?,
                    real_sizing_divisor = ?, real_sizing_slot_usd = ?
                WHERE tracker_id = ?
                """,
                (order_id, total_filled, now, cq, cn, fee, now, UNCAPPED_EVEN_SPLIT_DIVISOR, slot,
                 live["tracker_id"]),
            )
            return live["tracker_id"]
        cq, cn, fee = self._taker_capacity(self._taker_uncounted_levels(account_id, ticker, side, levels))
        if total_filled > cq:
            cq, cn = total_filled, round(total_notional, 6)
            fee = kalshi_taker_fee(cq, cn / cq)
        return self._insert_tracker(
            account_id=account_id, strategy_id=strategy.strategy_id, ticker=ticker, event_ticker=event_ticker,
            family=strategy.family, station_code=station_code, side=side, order_type="taker",
            limit_price=limit, signal_price=round(avg_price, 4), dedup_key=key, fair_prob=fair_prob, funded=1,
            real_order_id=order_id, real_qty_ordered=total_filled, funded_utc=now,
            displayed_depth_at_placement=float(sum(a for _, a in levels)), capacity_qty=cq, capacity_notional=cn,
            capacity_fee=fee, shadow_active=0, shadow_end_reason="TAKER_IMMEDIATE", shadow_end_utc=now,
            source="order", real_sizing_divisor=UNCAPPED_EVEN_SPLIT_DIVISOR, real_sizing_slot_usd=slot, now=now,
        )

    @staticmethod
    def _dedup_prints(trades: Optional[List[TradePrint]]) -> List[TradePrint]:
        """Sorted by time, duplicate prints removed (same trade_id, or identical print if id missing)."""
        seen = set()
        out: List[TradePrint] = []
        for tr in sorted(trades or [], key=lambda t: t.ts_epoch):
            k = tr.trade_id or (tr.ts_epoch, tr.yes_price, tr.count, tr.taker_side)
            if k in seen:
                continue
            seen.add(k)
            out.append(tr)
        return out

    def _process_shadow_liquidity(self, ticker: str, trades: List[TradePrint]) -> int:
        """Advance the UNLIMITED-CASH shadow of every live maker tracker on ticker (funded or not).

        capacity_qty = contracts that traded through the tracker's queue position while the strategy's
        order would still be live (same FIFO / trade-through rules as process_fifo_trades, qty = inf).
        Each tracker keeps its OWN queue_ahead and tape cursor (prints at or before the cursor are
        skipped exactly like a real order; duplicate prints in a batch are ignored), so no print is
        counted twice per tracker. Funded trackers keep running after the cash-limited real order is
        fully filled; capacity is forced >= the real qty_filled. Ignores our own market impact.
        """
        rows = self.conn.execute(
            """
            SELECT t.*, o.qty_filled AS real_qty_filled
            FROM uncapped_trackers t LEFT JOIN orders o ON o.order_id = t.real_order_id
            WHERE t.ticker = ? AND t.shadow_active = 1 AND t.order_type = 'maker'
            """,
            (ticker,),
        ).fetchall()
        if not rows:
            return 0
        prints = self._dedup_prints(trades)
        updated = 0
        for r in rows:
            last_seen = float(r["shadow_last_trade_ts"])
            q_ahead = float(r["shadow_queue_ahead_rem"])
            limit_p = float(r["limit_price"])
            cap = int(r["capacity_qty"])
            new_last = last_seen
            for tr in prints:
                if tr.ts_epoch <= last_seen:
                    continue
                new_last = max(new_last, tr.ts_epoch)
                fill_now, q_ahead = fifo_fill_for_print(r["side"], limit_p, q_ahead, tr, float("inf"))
                cap += fill_now
            cap = max(cap, int(r["real_qty_filled"] or 0))
            if (
                new_last != last_seen
                or cap != int(r["capacity_qty"])
                or q_ahead != float(r["shadow_queue_ahead_rem"])
            ):
                self.conn.execute(
                    """
                    UPDATE uncapped_trackers
                    SET shadow_queue_ahead_rem = ?, shadow_last_trade_ts = ?, capacity_qty = ?,
                        capacity_notional = ?, updated_utc = ?
                    WHERE tracker_id = ?
                    """,
                    (q_ahead, new_last, cap, round(cap * limit_p, 6), utc_now_iso(), r["tracker_id"]),
                )
                updated += 1
        self.conn.commit()
        return updated

    def _run_hypothetical(self, label: str, fn, *args) -> Optional[int]:
        """Run HYPOTHETICAL tracker bookkeeping isolated from the real path: any exception is logged and
        its uncommitted tracker writes rolled back (real writes are always committed before this runs),
        so it can never abort a cycle, real fills or real settlement."""
        try:
            return fn(*args)
        except Exception as e:
            log.warning("uncapped tracker %s failed (%s): %s", label, args[0] if args else "", e)
            try:
                self.conn.rollback()
            except Exception:
                pass
            return None

    def process_fifo_trades(self, ticker: str, trades: List[TradePrint]) -> int:
        """Base FIFO fills for ALL accounts (unchanged), then the uncapped shadow-capacity trackers."""
        n = super().process_fifo_trades(ticker, trades)
        if trades:
            self._run_hypothetical("shadow liquidity", self._process_shadow_liquidity, ticker, trades)
        return n

    def cancel_order(self, order_id: str, reason: str) -> bool:
        ok = super().cancel_order(order_id, reason)
        if ok:
            if self._end_shadow("real_order_id = ?", (order_id,), reason):
                self.conn.commit()
        return ok

    def settle_market(self, ticker: str, result: str) -> int:
        n = super().settle_market(ticker, result)
        self._run_hypothetical("settlement", self.settle_trackers, ticker, result)
        return n

    def settle_trackers(self, ticker: str, result: str) -> int:
        """Record the HYPOTHETICAL settlement of every unsettled tracker on ticker (live, canceled, funded
        or not). payout = capacity_qty if side == result else 0; fees = capacity_fee (maker $0, taker exact
        fee); net = payout - capacity_notional - fees. Writes uncapped_trackers ONLY."""
        result = (result or "").lower().strip()
        if result not in ("yes", "no"):
            return 0
        self._end_shadow("ticker = ? AND settlement_result IS NULL", (ticker,), f"MARKET_SETTLED ({result})")
        rows = self.conn.execute(
            "SELECT * FROM uncapped_trackers WHERE ticker = ? AND settlement_result IS NULL", (ticker,)
        ).fetchall()
        now = utc_now_iso()
        for r in rows:
            payout, fees, net = hypothetical_settlement(
                r["side"], result, int(r["capacity_qty"]), float(r["capacity_notional"]), float(r["capacity_fee"])
            )
            self.conn.execute(
                """
                UPDATE uncapped_trackers
                SET settlement_result = ?, settled_utc = ?, hypo_payout = ?, hypo_fees = ?, hypo_net_pnl = ?,
                    updated_utc = ?
                WHERE tracker_id = ?
                """,
                (result, now, payout, fees, net, now, r["tracker_id"]),
            )
        self.conn.commit()
        return len(rows)

    def _shadow_only_rows(self, ticker: Optional[str] = None):
        """Live maker trackers NOT backed by a resting real order (unfunded, or the real order is already
        fully filled). Trackers backed by a resting order end when that order is canceled."""
        sql = """
            SELECT t.* FROM uncapped_trackers t LEFT JOIN orders o ON o.order_id = t.real_order_id
            WHERE t.shadow_active = 1 AND t.order_type = 'maker'
              AND (o.order_id IS NULL OR o.status NOT IN ('open', 'partial'))
        """
        if ticker is None:
            return self.conn.execute(sql).fetchall()
        return self.conn.execute(sql + " AND t.ticker = ?", (ticker,)).fetchall()

    def end_closed_trackers(self, now: Optional[str] = None) -> int:
        """Stop accumulating on trackers whose market close time has passed (they still settle later)."""
        now = now or utc_now_iso()
        n = self._end_shadow(
            "close_time_utc IS NOT NULL AND close_time_utc <= ? AND settlement_result IS NULL", (now,), "MARKET_CLOSED"
        )
        if n:
            self.conn.commit()
        return n

    def update_tracker_close_times(self, close_by_ticker: Dict[str, Optional[str]]) -> int:
        """Fill close_time_utc on unsettled trackers that lack it (e.g. migrated legacy rows)."""
        n = 0
        for t, c in close_by_ticker.items():
            c = norm_utc_iso(c)
            if c:
                n += self.conn.execute(
                    """
                    UPDATE uncapped_trackers SET close_time_utc = ?
                    WHERE ticker = ? AND close_time_utc IS NULL AND settlement_result IS NULL
                    """,
                    (c, t),
                ).rowcount or 0
        if n:
            self.conn.commit()
        return n

    # ---- tracker-only settlement polling support -----------------------------

    def tracker_settlement_candidates(self, now: str, exclude: Iterable[str] = ()) -> List[dict]:
        """Unsettled tracker tickers whose close time has passed (or is unknown), oldest-checked first."""
        ex = set(exclude)
        out = []
        for r in self.conn.execute(
            """
            SELECT ticker, MAX(close_time_utc) AS close_t, MAX(settle_last_checked_utc) AS last_chk
            FROM uncapped_trackers WHERE settlement_result IS NULL GROUP BY ticker
            """
        ):
            if r["ticker"] in ex:
                continue
            if r["close_t"] is not None and r["close_t"] > now:
                continue
            out.append({"ticker": r["ticker"], "close_time_utc": r["close_t"], "last_checked_utc": r["last_chk"]})
        out.sort(key=lambda d: (d["last_checked_utc"] is not None, d["last_checked_utc"] or "",
                                d["close_time_utc"] or "", d["ticker"]))
        return out

    def db_settlement_result(self, ticker: str) -> Optional[str]:
        """A yes/no result already recorded in this DB for ticker (settled positions or trackers)."""
        r = self.conn.execute(
            """
            SELECT settlement_result FROM positions
            WHERE ticker = ? AND status = 'settled' AND settlement_result IN ('yes', 'no')
            UNION ALL
            SELECT settlement_result FROM uncapped_trackers WHERE ticker = ? AND settlement_result IN ('yes', 'no')
            LIMIT 1
            """,
            (ticker, ticker),
        ).fetchone()
        return r[0] if r else None

    def note_tracker_settle_check(self, tickers, now: Optional[str] = None) -> None:
        """Mark tracker ticker(s) as settlement-checked now (one ticker or an iterable; one commit)."""
        now = now or utc_now_iso()
        for t in ([tickers] if isinstance(tickers, str) else list(tickers)):
            self.conn.execute(
                """
                UPDATE uncapped_trackers SET settle_checks = settle_checks + 1, settle_last_checked_utc = ?
                WHERE ticker = ? AND settlement_result IS NULL
                """,
                (now, t),
            )
        self.conn.commit()

    # ---- maintenance polling state (persisted so the snapshot process can read it) ----

    def get_tracker_meta(self, key: str) -> Optional[dict]:
        r = self.conn.execute("SELECT value FROM uncapped_tracker_meta WHERE key = ?", (key,)).fetchone()
        if not r:
            return None
        try:
            return json.loads(r[0])
        except ValueError:
            return None

    def set_tracker_meta(self, key: str, value: dict) -> None:
        self.conn.execute(
            """
            INSERT INTO uncapped_tracker_meta (key, value, updated_utc) VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_utc = excluded.updated_utc
            """,
            (key, json.dumps(value, sort_keys=True), utc_now_iso()),
        )
        self.conn.commit()

    def uncapped_maint_candidates(self) -> Dict[str, dict]:
        """{ticker: {"resting": bool, "trackers": n}} for tickers needing uncapped tape maintenance:
        a resting real uncapped order and/or live maker trackers."""
        unc = tuple(a for a in PAPER_ACCOUNTS_V2 if is_uncapped_account(a)) or ("__none__",)
        ph = ",".join("?" for _ in unc)
        out: Dict[str, dict] = {}
        for r in self.conn.execute(
            f"SELECT DISTINCT ticker FROM orders WHERE status IN ('open', 'partial') AND account_id IN ({ph})", unc
        ):
            out.setdefault(r[0], {"resting": False, "trackers": 0})["resting"] = True
        for r in self.conn.execute(
            """
            SELECT ticker, COUNT(*) FROM uncapped_trackers
            WHERE shadow_active = 1 AND order_type = 'maker' GROUP BY ticker
            """
        ):
            out.setdefault(r[0], {"resting": False, "trackers": 0})["trackers"] = int(r[1])
        return out

    def maint_last_polled(self) -> Dict[str, Optional[str]]:
        return {r[0]: r[1] for r in self.conn.execute("SELECT ticker, last_polled_utc FROM uncapped_maint_state")}

    def record_maint_cycle(self, cycle_num: int, plan: dict, poll_ok: Dict[str, bool]) -> dict:
        """Persist one cycle's maintenance outcome: per-ticker LRU poll state (failed polls rotate too),
        per-tracker skip/fail counters, latest-cycle summary and cumulative totals (uncapped tables only)."""
        now = utc_now_iso()
        trk = plan.get("trackers_by_ticker", {})

        def _upsert(t: str, polled: bool, ok: bool, skipped: bool) -> None:
            self.conn.execute(
                """
                INSERT INTO uncapped_maint_state (ticker, last_polled_utc, last_ok_utc, polls, fails, skipped_cycles, updated_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    last_polled_utc = COALESCE(excluded.last_polled_utc, last_polled_utc),
                    last_ok_utc = COALESCE(excluded.last_ok_utc, last_ok_utc),
                    polls = polls + excluded.polls, fails = fails + excluded.fails,
                    skipped_cycles = skipped_cycles + excluded.skipped_cycles, updated_utc = excluded.updated_utc
                """,
                (t, now if polled else None, now if ok else None, int(polled), int(polled and not ok),
                 int(skipped), now),
            )

        polled = list(plan.get("polled", []))
        failed = [t for t in polled if not poll_ok.get(t, False)]
        for t in polled:
            _upsert(t, True, poll_ok.get(t, False), False)
        excluded = [t for t in plan.get("excluded_capped", []) if t not in polled]
        skipped = list(plan.get("skipped_limit", [])) + list(plan.get("skipped_backoff", [])) + excluded
        for t in skipped:
            _upsert(t, False, False, True)
        for t in skipped:
            self.conn.execute(
                """
                UPDATE uncapped_trackers SET maint_skip_count = maint_skip_count + 1
                WHERE ticker = ? AND shadow_active = 1 AND order_type = 'maker'
                """,
                (t,),
            )
        for t in failed:
            self.conn.execute(
                """
                UPDATE uncapped_trackers SET maint_fail_count = maint_fail_count + 1
                WHERE ticker = ? AND shadow_active = 1 AND order_type = 'maker'
                """,
                (t,),
            )

        def _n(ts: Iterable[str]) -> int:
            return sum(int(trk.get(t, 0)) for t in ts)

        latest = {
            "cycle_num": cycle_num,
            "ts_utc": now,
            "maint_limit": plan.get("maint_limit"),
            "base_limit": plan.get("base_limit"),
            "backoff_level": plan.get("backoff_level"),
            "recent_429": plan.get("recent_429"),
            "candidate_markets": len(plan.get("candidates", [])),
            "candidate_trackers": _n(plan.get("candidates", [])),
            "covered_by_scan_markets": len(plan.get("in_scan", [])),
            "polled_markets": len(polled),
            "polled_ok_markets": len(polled) - len(failed),
            "failed_markets": len(failed),
            "failed_trackers": _n(failed),
            "skipped_limit_markets": len(plan.get("skipped_limit", [])),
            "skipped_limit_trackers": _n(plan.get("skipped_limit", [])),
            "skipped_backoff_markets": len(plan.get("skipped_backoff", [])),
            "skipped_backoff_trackers": _n(plan.get("skipped_backoff", [])),
            "not_discovered_markets": len(plan.get("not_discovered", [])),
            "not_discovered_trackers": _n(plan.get("not_discovered", [])),
            "excluded_capped_markets": len(excluded),
            "excluded_capped_trackers": _n(excluded),
            "reserved_tracker_slots": plan.get("reserved_tracker_slots"),
        }
        # Every candidate outside the scan that was not (successfully) polled this cycle: limit, backoff,
        # failed polls, and excluded_capped (a capped account rests there, so the uncapped-only
        # maintenance path must not poll it).
        latest["skipped_markets"] = (latest["skipped_limit_markets"] + latest["skipped_backoff_markets"]
                                     + latest["failed_markets"] + latest["excluded_capped_markets"])
        latest["skipped_trackers"] = (latest["skipped_limit_trackers"] + latest["skipped_backoff_trackers"]
                                      + latest["failed_trackers"] + latest["excluded_capped_trackers"])
        cum = self.get_tracker_meta(MAINT_CUM_KEY) or {}
        for k in ("polled_markets", "failed_markets", "failed_trackers", "skipped_limit_markets",
                  "skipped_limit_trackers", "skipped_backoff_markets", "skipped_backoff_trackers",
                  "not_discovered_trackers", "excluded_capped_markets", "excluded_capped_trackers",
                  "skipped_markets", "skipped_trackers"):
            cum[k] = int(cum.get(k, 0)) + int(latest[k])
        cum["cycles"] = int(cum.get("cycles", 0)) + 1
        cum["backoff_cycles"] = int(cum.get("backoff_cycles", 0)) + (1 if plan.get("backoff_level") not in (None, "normal") else 0)
        cum.setdefault("since_utc", now)
        self.conn.commit()
        self.set_tracker_meta(MAINT_META_KEY, latest)
        self.set_tracker_meta(MAINT_CUM_KEY, cum)
        return latest

    def place_maker_order(
        self,
        account_id: str,
        strategy: StrategyConfigV2,
        ticker: str,
        event_ticker: str,
        station_code: str,
        side: str,
        limit_price: float,
        qty: int,
        book: OrderBookSnapshot,
        last_trade_ts_seen: float,
        fair_prob: float,
        weather_note: str = "",
        subtag: Optional[str] = None,
    ) -> str:
        """Place a v2.0 resting maker order with defense-in-depth 99c & queue guards."""
        limit_price = round(limit_price, 4)
        if limit_price > 0.98 + 1e-6:
            raise ValueError(f"v2.0 99c ban violated: limit_price={limit_price}")
        queue_ahead = book.bid_depth_at_or_above(side, limit_price)
        if strategy.max_queue_ahead is not None and queue_ahead > strategy.max_queue_ahead:
            raise ValueError(f"v2.0 queue cap violated: queue_ahead={queue_ahead} > {strategy.max_queue_ahead}")

        region = get_station_region_v2(station_code)
        notional = round(qty * limit_price, 6)
        order_id = f"ORD2-{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()
        uncapped = is_uncapped_account(account_id)
        if uncapped:
            slot, cash = self.uncapped_slot_usd(self.get_account(account_id))
            if qty <= 0 or notional > cash:
                raise ValueError(f"uncapped no-leverage guard: notional={notional} > cash={cash}")
            if notional > slot + 1e-6:
                raise ValueError(f"even-split guard: notional={notional} > slot={slot}")

        self.conn.execute(
            """
            UPDATE accounts
            SET cash_available = ROUND(cash_available - ?, 6),
                reserved_orders = ROUND(reserved_orders + ?, 6),
                updated_utc = ?
            WHERE account_id = ?
            """,
            (notional, notional, now, account_id),
        )
        self.conn.execute(
            """
            INSERT INTO orders
            (order_id, account_id, strategy_id, strategy_hash, subtag, ticker, event_ticker,
             family, station_code, region, side, order_type, limit_price, qty_ordered,
             qty_filled, qty_remaining, queue_ahead_init, queue_ahead_rem, capital_reserved,
             fair_prob, market_bid, market_ask, weather_note, status, cancel_reason,
             created_utc, updated_utc, last_trade_ts_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'maker', ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, 'open', NULL, ?, ?, ?)
            """,
            (
                order_id,
                account_id,
                strategy.strategy_id,
                strategy.config_hash,
                subtag,
                ticker,
                event_ticker,
                strategy.family,
                station_code,
                region,
                side,
                limit_price,
                qty,
                qty,
                queue_ahead,
                queue_ahead,
                notional,
                fair_prob,
                book.best_yes_bid if side == "yes" else book.best_no_bid,
                book.best_yes_ask if side == "yes" else book.best_no_ask,
                weather_note,
                now,
                now,
                last_trade_ts_seen,
            ),
        )
        if uncapped:
            # Link to the live tracker for this signal (created by the engine) or start a new funded one.
            self._link_maker_order_tracker(
                account_id, strategy, ticker, event_ticker, station_code, side, limit_price, qty, order_id,
                queue_ahead, last_trade_ts_seen, fair_prob, now, slot=slot,
            )
        self.conn.commit()
        return order_id

    def place_taker_order(
        self,
        account_id: str,
        strategy: StrategyConfigV2,
        ticker: str,
        event_ticker: str,
        station_code: str,
        side: str,
        max_price: float,
        qty: int,
        book: OrderBookSnapshot,
        fair_prob: float,
        weather_note: str = "",
        subtag: Optional[str] = None,
    ) -> Tuple[Optional[str], int, float]:
        """Execute an immediate v2.0 taker sweep using exact Kalshi taker fees & v2 regions."""
        levels = book.ask_depth_at_or_below(side, max_price)
        if not levels:
            return None, 0, 0.0

        uncapped = is_uncapped_account(account_id)
        if uncapped:
            # Trim to the largest sweep whose notional + exact taker fee fits in BOTH the even-split slot
            # and cash (no leverage). budget = min(equity / UNCAPPED_EVEN_SPLIT_DIVISOR, cash_available).
            slot, cash = self.uncapped_slot_usd(self.get_account(account_id))
            budget = min(slot, cash)
            if qty > 0 and sum(taker_sweep_cost(levels, qty)[1:]) > budget:
                lo, hi = 0, qty
                while lo < hi:
                    mid = (lo + hi + 1) // 2
                    if sum(taker_sweep_cost(levels, mid)[1:]) <= budget:
                        lo = mid
                    else:
                        hi = mid - 1
                qty = lo
                while qty > 0 and sum(taker_sweep_cost(levels, qty)[1:]) > budget:
                    qty -= 1
            if qty < strategy.min_qty:
                return None, 0, 0.0

        fill_slices: List[Tuple[float, int]] = []
        rem = qty
        for ask_p, avail in levels:
            take = min(rem, int(math.floor(avail)))
            if take > 0:
                fill_slices.append((ask_p, take))
                rem -= take
            if rem <= 0:
                break

        total_filled = sum(q for _, q in fill_slices)
        if total_filled < strategy.min_qty:
            return None, 0, 0.0

        total_notional = sum(p * q for p, q in fill_slices)
        avg_price = total_notional / total_filled
        fee = kalshi_taker_fee(total_filled, avg_price)

        acct = self.get_account(account_id)
        if total_notional + fee > float(acct["cash_available"]) + 1e-6:
            return None, 0, 0.0

        region = get_station_region_v2(station_code)
        order_id = f"ORD2-{uuid.uuid4().hex[:12]}"
        fill_id = f"FIL2-{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()

        self.conn.execute(
            """
            UPDATE accounts
            SET cash_available = ROUND(cash_available - ?, 6),
                locked_positions = ROUND(locked_positions + ?, 6),
                fees_paid = ROUND(fees_paid + ?, 6),
                updated_utc = ?
            WHERE account_id = ?
            """,
            (total_notional + fee, total_notional, fee, now, account_id),
        )
        self.conn.execute(
            """
            INSERT INTO orders
            (order_id, account_id, strategy_id, strategy_hash, subtag, ticker, event_ticker,
             family, station_code, region, side, order_type, limit_price, qty_ordered,
             qty_filled, qty_remaining, queue_ahead_init, queue_ahead_rem, capital_reserved,
             fair_prob, market_bid, market_ask, weather_note, status, cancel_reason,
             created_utc, updated_utc, last_trade_ts_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'taker', ?, ?, ?, 0, 0, 0, 0.0, ?, ?, ?, ?, 'filled', NULL, ?, ?, 0.0)
            """,
            (
                order_id,
                account_id,
                strategy.strategy_id,
                strategy.config_hash,
                subtag,
                ticker,
                event_ticker,
                strategy.family,
                station_code,
                region,
                side,
                round(avg_price, 4),
                total_filled,
                total_filled,
                fair_prob,
                book.best_yes_bid if side == "yes" else book.best_no_bid,
                book.best_yes_ask if side == "yes" else book.best_no_ask,
                weather_note,
                now,
                now,
            ),
        )
        self.conn.execute(
            """
            INSERT INTO fills
            (fill_id, order_id, account_id, strategy_id, strategy_hash, subtag, ticker,
             event_ticker, family, station_code, region, side, order_type, fill_price,
             qty, notional, fee_usd, fair_prob, filled_utc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'taker', ?, ?, ?, ?, ?, ?)
            """,
            (
                fill_id,
                order_id,
                account_id,
                strategy.strategy_id,
                strategy.config_hash,
                subtag,
                ticker,
                event_ticker,
                strategy.family,
                station_code,
                region,
                side,
                round(avg_price, 4),
                total_filled,
                round(total_notional, 6),
                fee,
                fair_prob,
                now,
            ),
        )
        # KW-29 BUGFIX: previously called a non-existent self._upsert_open_position(...) which raised
        # AttributeError AFTER debiting cash and inserting the order/fill rows (left uncommitted, then
        # committed by the next commit -> orphaned taker fill with no position). Use the base-class
        # _upsert_position (positions table only; accounts already debited above).
        # cost_basis = total_filled * avg_price == total_notional (unrounded avg).
        self._upsert_position(
            account_id=account_id,
            strategy_id=strategy.strategy_id,
            strategy_hash=strategy.config_hash,
            subtag=subtag,
            ticker=ticker,
            event_ticker=event_ticker,
            family=strategy.family,
            station_code=station_code,
            region=region,
            side=side,
            fill_qty=total_filled,
            fill_price=avg_price,
            fee_usd=fee,
            fair_prob=fair_prob,
            weather_note=weather_note,
        )
        if uncapped:
            # Taker unlimited-cash capacity = displayed ask depth at or below max_price at placement
            # (ignores our own market impact). Links to the live taker tracker for this signal if any.
            self._link_taker_order_tracker(
                account_id, strategy, ticker, event_ticker, station_code, side, max_price, levels, order_id,
                total_filled, total_notional, avg_price, fair_prob, now, slot=slot,
            )
        self._update_equity_metrics(account_id)
        self.conn.commit()
        return order_id, total_filled, avg_price

    def cancel_disabled_strategy_orders(self) -> int:
        """Cancel any open/partial resting orders belonging to disabled/retired strategies."""
        active_ids = set(FROZEN_STRATEGIES_V2.keys())
        rows = self.conn.execute(
            "SELECT order_id, strategy_id FROM orders WHERE status IN ('open', 'partial')"
        ).fetchall()
        canceled = 0
        for r in rows:
            if r["strategy_id"] not in active_ids:
                self.cancel_order(r["order_id"], "STRATEGY_DISABLED_V2_1")
                canceled += 1
        # KW-29 shadow-cancel: same predicate for live trackers not backed by a resting real order
        # (unfunded signals, or the real order is fully filled).
        ended = 0
        for r in self._shadow_only_rows():
            if r["strategy_id"] not in active_ids:
                ended += self._end_shadow("tracker_id = ?", (r["tracker_id"],), "STRATEGY_DISABLED_V2_1")
        if ended:
            self.conn.commit()
        return canceled

    def cancel_stale_or_invalid_orders(
        self,
        ticker: str,
        book: OrderBookSnapshot,
        current_fair_yes: Optional[float],
        station_stale: bool,
        asos_has_precip: bool,
        asos_has_trace: bool = False,
    ) -> int:
        """Cancel resting v2.1 maker orders when strategy disabled, tape jumps >=3c, station goes stale, trace/precip hits, or forecast turns wetter."""
        orders = self.conn.execute(
            """
            SELECT * FROM orders
            WHERE ticker = ? AND order_type = 'maker' AND status IN ('open', 'partial')
            """,
            (ticker,),
        ).fetchall()

        canceled = 0
        for o in orders:
            reason = self._stale_cancel_reason(
                o, book, current_fair_yes, station_stale, asos_has_precip, asos_has_trace
            )
            if reason:
                self.cancel_order(o["order_id"], reason)
                canceled += 1

        # KW-29 shadow-cancel: apply the IDENTICAL predicate to every live maker tracker on this ticker
        # that is not backed by a resting real order (unfunded signal, or real order fully filled); the
        # strategy's order would have been canceled here, so capacity tracking stops (not a real cancel).
        # Trackers backed by a resting real order end via cancel_order above.
        ended = 0
        for o in self._shadow_only_rows(ticker):
            reason = self._stale_cancel_reason(
                o, book, current_fair_yes, station_stale, asos_has_precip, asos_has_trace
            )
            if reason:
                ended += self._end_shadow("tracker_id = ?", (o["tracker_id"],), reason)
        if ended:
            self.conn.commit()

        return canceled

    @staticmethod
    def _stale_cancel_reason(
        o,
        book: OrderBookSnapshot,
        current_fair_yes: Optional[float],
        station_stale: bool,
        asos_has_precip: bool,
        asos_has_trace: bool,
    ) -> Optional[str]:
        """Cancel predicate shared by real resting orders and uncapped shadow orders (logic unchanged)."""
        strat = FROZEN_STRATEGIES_V2.get(o["strategy_id"])
        jump_thresh = (strat.stale_jump_cancel_cents / 100.0) if strat else 0.03
        side = o["side"]
        lim = float(o["limit_price"])
        cur_bid = book.best_yes_bid if side == "yes" else book.best_no_bid

        reason = None
        if strat is None:
            reason = "STRATEGY_DISABLED_V2_1"
        elif station_stale:
            reason = "STATION_STALE_CANCEL"
        elif o["family"] == "KXRAIN" and side == "no" and asos_has_precip:
            reason = "ASOS_PRECIP_LOCKIN_CANCEL_NO"
        elif o["family"] == "KXRAIN" and side == "no" and asos_has_trace:
            reason = "ASOS_TRACE_PRECIP_CANCEL_NO"
        elif cur_bid is not None and abs(cur_bid - lim) >= jump_thresh - 1e-6:
            reason = f"STALE_JUMP_CANCEL (bid={cur_bid:.2f} vs lim={lim:.2f})"
        elif current_fair_yes is not None:
            cur_fair_side = current_fair_yes if side == "yes" else (1.0 - current_fair_yes)
            if o["family"] == "KXRAIN" and side == "no" and current_fair_yes >= 0.30:
                reason = f"WETTER_FORECAST_CANCEL_NO (rain_p={current_fair_yes:.3f})"
            elif cur_fair_side < lim:
                reason = f"FAIR_PROB_DROP_CANCEL (fair={cur_fair_side:.3f} < lim={lim:.2f})"
            elif strat.reject_below_confirm_prob and cur_fair_side < strat.reject_below_confirm_prob:
                reason = f"WEATHER_INVALIDATION_CANCEL (fair={cur_fair_side:.3f})"
        return reason

    def record_equity_snapshots(self) -> None:
        now = utc_now_iso()
        for aid in PAPER_ACCOUNTS_V2:
            acct = self.get_account(aid)
            eq = self.account_equity(acct)
            peak = max(float(acct["peak_equity"]), eq)
            dd = ((peak - eq) / peak) if peak > 0 else 0.0
            self.conn.execute(
                """
                INSERT INTO equity_curve
                (ts_utc, account_id, equity, cash_available, reserved_orders,
                 locked_positions, realized_pnl, drawdown_pct)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now,
                    aid,
                    round(eq, 4),
                    round(float(acct["cash_available"]), 4),
                    round(float(acct["reserved_orders"]), 4),
                    round(float(acct["locked_positions"]), 4),
                    round(float(acct["realized_pnl"]), 4),
                    round(dd, 6),
                ),
            )
        self.conn.commit()
