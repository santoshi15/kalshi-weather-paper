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
- Fills use the identical base-class FIFO queue/trade-tape logic (process_fifo_trades).
- Per-order "unlimited-cash liquidity capacity" is shadow-tracked in the additive table
  uncapped_liquidity (see _process_shadow_liquidity). Capacity IGNORES OUR OWN MARKET IMPACT:
  a much larger real order would itself change the book/queue and other traders' behaviour.
"""
from __future__ import annotations

import json
import math
import os
import sys
import uuid
from typing import Dict, List, Optional, Tuple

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
    AccountConfigV2,
    StrategyConfigV2,
    is_uncapped_account,
    kalshi_maker_fee,
    kalshi_taker_fee,
)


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
        self.conn.commit()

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

        SIZING RULE:
          Maker: qty = floor(cash_available / limit_price). No depth-based cap at placement: displayed
                 bid depth at/above our price is the queue AHEAD of us, not fillable volume. Actual fills
                 are bounded later by the real trade tape through the FIFO queue (process_fifo_trades).
          Taker: qty = min(max q with q*price + kalshi_taker_fee(q, price) <= cash_available,
                           floor(displayed ask depth at or below max_price)).
                 place_taker_order then trims further if the real multi-level sweep (+fee) would
                 exceed cash, so cash_available can never go negative.
          Both:  qty < strategy.min_qty -> rejected. Cash for resting makers is reserved exactly as for
                 capped accounts; a single order consuming all cash is legitimate.
        """
        account_id = acct["account_id"]
        if self.has_active_order_or_position_any_strategy(account_id, ticker):
            return 0, "TICKER_ALREADY_ACTIVE"
        if strategy.order_type == "maker":
            if price > 0.98 + 1e-6:
                return 0, "PRICE_99C_BANNED"
            if strategy.max_queue_ahead is not None and queue_ahead > strategy.max_queue_ahead:
                return 0, "QUEUE_AHEAD_GT_1500"

        cash = round(float(acct["cash_available"]), 6)
        p = round(float(price), 4)
        if p <= 0.0 or cash <= 0.0:
            return 0, "INSUFFICIENT_CASH"

        if strategy.order_type == "maker":
            qty = int(math.floor(cash / p))
            # guard float edge cases: notional (rounded as stored) must never exceed cash
            while qty > 0 and round(qty * p, 6) > cash:
                qty -= 1
            cash_qty = qty
        else:
            per_c = p + 0.07 * p * (1.0 - p)
            qty = int(math.floor(cash / per_c)) if per_c > 0 else 0
            while qty > 0 and qty * p + kalshi_taker_fee(qty, p) > cash:
                qty -= 1
            cash_qty = qty
            qty = min(qty, int(math.floor(max(0.0, visible_liquidity_qty))))

        if qty < strategy.min_qty:
            if cash_qty < strategy.min_qty:
                return 0, "INSUFFICIENT_CASH"
            return 0, "INSUFFICIENT_LIQUIDITY_OR_MIN_QTY"
        return qty, None

    # --------------------------------------------------------------------------
    # KW-29 UNCAPPED SHADOW LIQUIDITY TRACKING
    # --------------------------------------------------------------------------

    def _end_shadow(self, where_sql: str, params: tuple, reason: str) -> int:
        now = utc_now_iso()
        cur = self.conn.execute(
            f"""
            UPDATE uncapped_liquidity
            SET shadow_active = 0, shadow_end_reason = ?, shadow_end_utc = ?, updated_utc = ?
            WHERE shadow_active = 1 AND {where_sql}
            """,
            (reason, now, now) + params,
        )
        return cur.rowcount or 0

    def _process_shadow_liquidity(self, ticker: str, trades: List[TradePrint]) -> int:
        """Advance the UNLIMITED-CASH shadow of every active uncapped maker order on ticker.

        capacity_qty = contracts that traded through our queue position while the strategy's order
        would still be live (same FIFO / trade-through rules as process_fifo_trades, qty_remaining = inf).
        The shadow keeps its OWN queue_ahead and last_trade_ts (shadow_queue_ahead_rem /
        shadow_last_trade_ts), so no print is counted twice, and it keeps running after the
        cash-limited real order is fully filled, until the order is canceled (real cancel, or the same
        cancel predicate applied to the filled order) or the market settles.
        capacity_qty is forced >= the real qty_filled. Ignores our own market impact.
        """
        rows = self.conn.execute(
            """
            SELECT ul.*, o.qty_filled AS real_qty_filled
            FROM uncapped_liquidity ul JOIN orders o ON o.order_id = ul.order_id
            WHERE ul.ticker = ? AND ul.shadow_active = 1 AND ul.order_type = 'maker'
            """,
            (ticker,),
        ).fetchall()
        if not rows:
            return 0
        sorted_trades = sorted(trades or [], key=lambda t: t.ts_epoch)
        updated = 0
        for r in rows:
            last_seen = float(r["shadow_last_trade_ts"])
            q_ahead = float(r["shadow_queue_ahead_rem"])
            limit_p = float(r["limit_price"])
            cap = int(r["capacity_qty"])
            new_last = last_seen
            for tr in sorted_trades:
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
                    UPDATE uncapped_liquidity
                    SET shadow_queue_ahead_rem = ?, shadow_last_trade_ts = ?, capacity_qty = ?,
                        capacity_notional = ?, updated_utc = ?
                    WHERE order_id = ?
                    """,
                    (q_ahead, new_last, cap, round(cap * limit_p, 6), utc_now_iso(), r["order_id"]),
                )
                updated += 1
        self.conn.commit()
        return updated

    def process_fifo_trades(self, ticker: str, trades: List[TradePrint]) -> int:
        """Base FIFO fills for ALL accounts (unchanged), then the uncapped shadow-capacity tracker."""
        n = super().process_fifo_trades(ticker, trades)
        if trades:
            self._process_shadow_liquidity(ticker, trades)
        return n

    def cancel_order(self, order_id: str, reason: str) -> bool:
        ok = super().cancel_order(order_id, reason)
        if ok:
            if self._end_shadow("order_id = ?", (order_id,), reason):
                self.conn.commit()
        return ok

    def settle_market(self, ticker: str, result: str) -> int:
        n = super().settle_market(ticker, result)
        if result.lower().strip() in ("yes", "no"):
            if self._end_shadow("ticker = ?", (ticker,), f"MARKET_SETTLED ({result.lower().strip()})"):
                self.conn.commit()
        return n

    def _shadow_only_rows(self, ticker: Optional[str] = None):
        """Active shadows whose real order is no longer resting (i.e. fully 'filled')."""
        sql = """
            SELECT o.*, ul.order_id AS ul_order_id
            FROM uncapped_liquidity ul JOIN orders o ON o.order_id = ul.order_id
            WHERE ul.shadow_active = 1 AND ul.order_type = 'maker'
              AND o.status NOT IN ('open', 'partial')
        """
        if ticker is None:
            return self.conn.execute(sql).fetchall()
        return self.conn.execute(sql + " AND o.ticker = ?", (ticker,)).fetchall()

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
            cash = round(float(self.get_account(account_id)["cash_available"]), 6)
            if qty <= 0 or notional > cash:
                raise ValueError(f"uncapped no-leverage guard: notional={notional} > cash={cash}")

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
            # Shadow starts from the SAME queue position / tape cursor as the real order.
            self.conn.execute(
                """
                INSERT OR IGNORE INTO uncapped_liquidity
                (order_id, account_id, strategy_id, ticker, side, order_type, limit_price, qty_ordered,
                 queue_ahead_init, displayed_depth_at_placement, shadow_queue_ahead_rem,
                 shadow_last_trade_ts, capacity_qty, capacity_notional, shadow_active,
                 created_utc, updated_utc)
                VALUES (?, ?, ?, ?, ?, 'maker', ?, ?, ?, ?, ?, ?, 0, 0.0, 1, ?, ?)
                """,
                (
                    order_id, account_id, strategy.strategy_id, ticker, side, limit_price, qty,
                    queue_ahead, queue_ahead, queue_ahead, float(last_trade_ts_seen), now, now,
                ),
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
            # Trim to the largest sweep whose notional + exact taker fee fits in cash (no leverage).
            cash = round(float(self.get_account(account_id)["cash_available"]), 6)
            if qty > 0 and sum(taker_sweep_cost(levels, qty)[1:]) > cash:
                lo, hi = 0, qty
                while lo < hi:
                    mid = (lo + hi + 1) // 2
                    if sum(taker_sweep_cost(levels, mid)[1:]) <= cash:
                        lo = mid
                    else:
                        hi = mid - 1
                qty = lo
                while qty > 0 and sum(taker_sweep_cost(levels, qty)[1:]) > cash:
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
            # (ignores our own market impact). No shadow tape tracking for immediate takers.
            cap_qty = sum(int(math.floor(a)) for _, a in levels)
            cap_notional = sum(p * int(math.floor(a)) for p, a in levels)
            self.conn.execute(
                """
                INSERT OR IGNORE INTO uncapped_liquidity
                (order_id, account_id, strategy_id, ticker, side, order_type, limit_price, qty_ordered,
                 queue_ahead_init, displayed_depth_at_placement, shadow_queue_ahead_rem,
                 shadow_last_trade_ts, capacity_qty, capacity_notional, shadow_active,
                 shadow_end_reason, shadow_end_utc, created_utc, updated_utc)
                VALUES (?, ?, ?, ?, ?, 'taker', ?, ?, 0.0, ?, 0.0, 0.0, ?, ?, 0, 'TAKER_IMMEDIATE', ?, ?, ?)
                """,
                (
                    order_id, account_id, strategy.strategy_id, ticker, side, round(avg_price, 4),
                    total_filled, float(sum(a for _, a in levels)), max(cap_qty, total_filled),
                    round(max(cap_notional, total_notional), 6), now, now, now,
                ),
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
        # KW-29 shadow-cancel: same predicate for fully-filled uncapped orders still shadow-tracked.
        ended = 0
        for r in self._shadow_only_rows():
            if r["strategy_id"] not in active_ids:
                ended += self._end_shadow("order_id = ?", (r["order_id"],), "STRATEGY_DISABLED_V2_1")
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

        # KW-29 shadow-cancel: apply the IDENTICAL predicate to fully-filled uncapped maker orders whose
        # unlimited-cash shadow is still live on this ticker; the strategy's order would have been
        # canceled here, so shadow capacity tracking stops (not counted as a real cancel).
        ended = 0
        for o in self._shadow_only_rows(ticker):
            reason = self._stale_cancel_reason(
                o, book, current_fair_yes, station_stale, asos_has_precip, asos_has_trace
            )
            if reason:
                ended += self._end_shadow("order_id = ?", (o["order_id"],), reason)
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
