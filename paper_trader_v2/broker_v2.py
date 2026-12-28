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
    kalshi_maker_fee,
    kalshi_taker_fee,
)


class PaperBrokerV2(PaperBroker):
    """v2.1 Paper Broker with strict cross-strategy ticker uniqueness, region count caps & v2.1 risk caps."""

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
        if daily_dd >= cfg.max_daily_drawdown_pct and not halted:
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
        self._upsert_open_position(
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
            qty_add=total_filled,
            notional_add=total_notional,
            fee_add=fee,
            fair_prob=fair_prob,
            weather_note=weather_note,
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

            if reason:
                self.cancel_order(o["order_id"], reason)
                canceled += 1

        return canceled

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
