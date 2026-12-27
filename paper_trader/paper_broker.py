#!/usr/bin/env python3
"""
Realistic FIFO Queue, Capital Accounting & Risk-Controlled Paper Broker.

STRICTLY READ-ONLY / LOCAL SIMULATION ONLY.
Simulates 3 parallel frozen paper accounts simultaneously against live Kalshi
L2 order books and live trade prints, stored in WAL-mode SQLite.
"""
from __future__ import annotations

import datetime as dt
import json
import math
import sqlite3
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from .strategies_frozen import (
    FROZEN_STRATEGIES,
    PAPER_ACCOUNTS,
    AccountConfig,
    StrategyConfig,
    get_station_region,
    kalshi_maker_fee,
    kalshi_taker_fee,
)


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def utc_today_str() -> str:
    return dt.datetime.now(dt.timezone.utc).date().isoformat()


@dataclass
class TradePrint:
    trade_id: str
    ts_epoch: float
    yes_price: float
    count: float
    taker_side: str  # "yes" or "no"


@dataclass
class OrderBookSnapshot:
    ticker: str
    yes_bids: List[Tuple[float, float]]  # sorted desc by price [(p, qty), ...]
    no_bids: List[Tuple[float, float]]   # sorted desc by price [(p, qty), ...]

    @property
    def best_yes_bid(self) -> Optional[float]:
        return self.yes_bids[0][0] if self.yes_bids else None

    @property
    def best_no_bid(self) -> Optional[float]:
        return self.no_bids[0][0] if self.no_bids else None

    @property
    def best_yes_ask(self) -> Optional[float]:
        return round(1.0 - self.no_bids[0][0], 4) if self.no_bids else None

    @property
    def best_no_ask(self) -> Optional[float]:
        return round(1.0 - self.yes_bids[0][0], 4) if self.yes_bids else None

    def bid_depth_at_or_above(self, side: str, price: float) -> float:
        """Visible resting depth ahead of a new maker bid placed at price."""
        levels = self.yes_bids if side == "yes" else self.no_bids
        return sum(q for p, q in levels if p >= price - 1e-6)

    def ask_depth_at_or_below(self, side: str, max_price: float) -> List[Tuple[float, float]]:
        """Available liquidity for a taker buying side up to max_price.
        Buying YES crosses NO bids (yes_ask = 1 - no_bid).
        Buying NO crosses YES bids (no_ask = 1 - yes_bid).
        Returns list of (ask_price, qty) sorted ascending by ask_price.
        """
        opp_bids = self.no_bids if side == "yes" else self.yes_bids
        out = []
        for p_opp, qty in opp_bids:
            ask_p = round(1.0 - p_opp, 4)
            if ask_p <= max_price + 1e-6 and qty > 0:
                out.append((ask_p, qty))
        out.sort(key=lambda x: x[0])
        return out


class PaperBroker:
    """Manages SQLite persistence, 3 parallel accounts, FIFO fills, risk caps, and settlements."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, timeout=30.0)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA busy_timeout=15000;")
        self._init_schema()
        self._register_frozen_strategies()
        self._init_accounts()

    def close(self) -> None:
        self.conn.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS strategy_versions (
                strategy_id TEXT PRIMARY KEY,
                version TEXT NOT NULL,
                name TEXT NOT NULL,
                family TEXT NOT NULL,
                order_type TEXT NOT NULL,
                config_hash TEXT NOT NULL,
                config_json TEXT NOT NULL,
                registered_utc TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS accounts (
                account_id TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                sizing_mode TEXT NOT NULL,
                starting_equity REAL NOT NULL,
                cash_available REAL NOT NULL,
                reserved_orders REAL NOT NULL DEFAULT 0.0,
                locked_positions REAL NOT NULL DEFAULT 0.0,
                realized_pnl REAL NOT NULL DEFAULT 0.0,
                fees_paid REAL NOT NULL DEFAULT 0.0,
                peak_equity REAL NOT NULL,
                max_drawdown_pct REAL NOT NULL DEFAULT 0.0,
                daily_start_equity REAL NOT NULL,
                daily_date_utc TEXT NOT NULL,
                halted INTEGER NOT NULL DEFAULT 0,
                halt_reason TEXT,
                updated_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                strategy_hash TEXT NOT NULL,
                subtag TEXT,
                ticker TEXT NOT NULL,
                event_ticker TEXT NOT NULL,
                family TEXT NOT NULL,
                station_code TEXT NOT NULL,
                region TEXT NOT NULL,
                side TEXT NOT NULL,
                order_type TEXT NOT NULL,
                limit_price REAL NOT NULL,
                qty_ordered INTEGER NOT NULL,
                qty_filled INTEGER NOT NULL DEFAULT 0,
                qty_remaining INTEGER NOT NULL,
                queue_ahead_init REAL NOT NULL DEFAULT 0.0,
                queue_ahead_rem REAL NOT NULL DEFAULT 0.0,
                capital_reserved REAL NOT NULL DEFAULT 0.0,
                fair_prob REAL,
                market_bid REAL,
                market_ask REAL,
                weather_note TEXT,
                status TEXT NOT NULL,
                cancel_reason TEXT,
                created_utc TEXT NOT NULL,
                updated_utc TEXT NOT NULL,
                last_trade_ts_seen REAL NOT NULL DEFAULT 0.0
            );
            CREATE INDEX IF NOT EXISTS idx_orders_acct_status ON orders(account_id, status);
            CREATE INDEX IF NOT EXISTS idx_orders_ticker_status ON orders(ticker, status);

            CREATE TABLE IF NOT EXISTS fills (
                fill_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                strategy_hash TEXT NOT NULL,
                subtag TEXT,
                ticker TEXT NOT NULL,
                event_ticker TEXT NOT NULL,
                family TEXT NOT NULL,
                station_code TEXT NOT NULL,
                region TEXT NOT NULL,
                side TEXT NOT NULL,
                order_type TEXT NOT NULL,
                fill_price REAL NOT NULL,
                qty INTEGER NOT NULL,
                notional REAL NOT NULL,
                fee_usd REAL NOT NULL,
                fair_prob REAL,
                filled_utc TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_fills_acct_strat ON fills(account_id, strategy_id);

            CREATE TABLE IF NOT EXISTS positions (
                position_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                strategy_hash TEXT NOT NULL,
                subtag TEXT,
                ticker TEXT NOT NULL,
                event_ticker TEXT NOT NULL,
                family TEXT NOT NULL,
                station_code TEXT NOT NULL,
                region TEXT NOT NULL,
                side TEXT NOT NULL,
                qty INTEGER NOT NULL,
                avg_entry_price REAL NOT NULL,
                cost_basis REAL NOT NULL,
                fees_paid REAL NOT NULL DEFAULT 0.0,
                fair_prob_entry REAL,
                weather_note TEXT,
                status TEXT NOT NULL,
                settlement_result TEXT,
                payout REAL,
                realized_pnl REAL,
                opened_utc TEXT NOT NULL,
                settled_utc TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_positions_acct_status ON positions(account_id, status);
            CREATE INDEX IF NOT EXISTS idx_positions_ticker_status ON positions(ticker, status);

            CREATE TABLE IF NOT EXISTS decisions (
                decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                cycle_num INTEGER NOT NULL,
                account_id TEXT NOT NULL,
                strategy_id TEXT NOT NULL,
                subtag TEXT,
                ticker TEXT NOT NULL,
                station_code TEXT,
                family TEXT,
                side TEXT,
                price REAL,
                fair_prob REAL,
                edge_c REAL,
                outcome TEXT NOT NULL,
                reason TEXT NOT NULL,
                details_json TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_decisions_ts ON decisions(ts_utc DESC);
            CREATE INDEX IF NOT EXISTS idx_decisions_acct_strat ON decisions(account_id, strategy_id, outcome);

            CREATE TABLE IF NOT EXISTS weather_cache (
                station_code TEXT NOT NULL,
                target_date TEXT NOT NULL,
                updated_utc TEXT NOT NULL,
                latest_obs_utc TEXT,
                obs_age_min REAL,
                stale INTEGER NOT NULL DEFAULT 0,
                n_obs INTEGER NOT NULL DEFAULT 0,
                latest_temp_f REAL,
                tgroup_max_f REAL,
                tgroup_min_f REAL,
                best_max_f REAL,
                best_min_f REAL,
                has_measurable_precip INTEGER NOT NULL DEFAULT 0,
                has_trace_precip INTEGER NOT NULL DEFAULT 0,
                precip_1h_sum_in REAL NOT NULL DEFAULT 0.0,
                fcst_high_f REAL,
                fcst_low_f REAL,
                fcst_rain_prob REAL,
                summary_json TEXT,
                PRIMARY KEY (station_code, target_date)
            );

            CREATE TABLE IF NOT EXISTS equity_curve (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                account_id TEXT NOT NULL,
                equity REAL NOT NULL,
                cash_available REAL NOT NULL,
                reserved_orders REAL NOT NULL,
                locked_positions REAL NOT NULL,
                realized_pnl REAL NOT NULL,
                drawdown_pct REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_eq_acct_ts ON equity_curve(account_id, ts_utc);

            CREATE TABLE IF NOT EXISTS engine_health (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_utc TEXT NOT NULL,
                cycle_num INTEGER NOT NULL,
                pid INTEGER NOT NULL,
                cycle_sec REAL NOT NULL,
                markets_scanned INTEGER NOT NULL,
                opportunities_found INTEGER NOT NULL,
                orders_placed INTEGER NOT NULL,
                fills_count INTEGER NOT NULL,
                cancels_count INTEGER NOT NULL,
                settlements_count INTEGER NOT NULL,
                api_errors INTEGER NOT NULL,
                hits_429 INTEGER NOT NULL,
                stale_stations INTEGER NOT NULL,
                status TEXT NOT NULL,
                details_json TEXT
            );
            """
        )
        self.conn.commit()

    def _register_frozen_strategies(self) -> None:
        now = utc_now_iso()
        for sid, cfg in FROZEN_STRATEGIES.items():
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
                    f"IMMUTABILITY VIOLATION: Strategy {sid} config_hash changed "
                    f"({row['config_hash']} != {cfg.config_hash}). Bump version instead!"
                )
        self.conn.commit()

    def _init_accounts(self) -> None:
        now = utc_now_iso()
        today = utc_today_str()
        for aid, cfg in PAPER_ACCOUNTS.items():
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

    # --------------------------------------------------------------------------
    # ACCOUNT STATE & RISK CHECKS
    # --------------------------------------------------------------------------

    def get_account(self, account_id: str) -> sqlite3.Row:
        row = self.conn.execute(
            "SELECT * FROM accounts WHERE account_id = ?", (account_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"Unknown account_id: {account_id}")
        return row

    def account_equity(self, acct: sqlite3.Row) -> float:
        return round(
            float(acct["cash_available"])
            + float(acct["reserved_orders"])
            + float(acct["locked_positions"]),
            6,
        )

    def roll_daily_drawdown_if_needed(self, account_id: str) -> None:
        today = utc_today_str()
        acct = self.get_account(account_id)
        if acct["daily_date_utc"] != today:
            eq = self.account_equity(acct)
            self.conn.execute(
                """
                UPDATE accounts
                SET daily_date_utc = ?, daily_start_equity = ?, halted = 0, halt_reason = NULL, updated_utc = ?
                WHERE account_id = ?
                """,
                (today, eq, utc_now_iso(), account_id),
            )
            self.conn.commit()

    def _update_equity_metrics(self, account_id: str) -> None:
        acct = self.get_account(account_id)
        cfg = PAPER_ACCOUNTS[account_id]
        eq = self.account_equity(acct)
        peak = max(float(acct["peak_equity"]), eq)
        dd_pct = ((peak - eq) / peak) if peak > 0 else 0.0
        max_dd = max(float(acct["max_drawdown_pct"]), dd_pct)

        daily_start = float(acct["daily_start_equity"])
        daily_dd = ((daily_start - eq) / daily_start) if daily_start > 0 else 0.0
        halted = int(acct["halted"])
        halt_reason = acct["halt_reason"]
        if daily_dd >= cfg.max_daily_drawdown_pct and not halted:
            halted = 1
            halt_reason = f"DAILY_DRAWDOWN_STOP ({daily_dd*100:.2f}% >= {cfg.max_daily_drawdown_pct*100:.1f}%)"

        self.conn.execute(
            """
            UPDATE accounts
            SET peak_equity = ?, max_drawdown_pct = ?, halted = ?, halt_reason = ?, updated_utc = ?
            WHERE account_id = ?
            """,
            (peak, max_dd, halted, halt_reason, utc_now_iso(), account_id),
        )

    def get_exposure(self, account_id: str) -> Tuple[Dict[str, float], Dict[str, float]]:
        """Returns (region_exposure_usd, event_exposure_usd) across resting orders + open positions."""
        reg: Dict[str, float] = {}
        ev: Dict[str, float] = {}
        for r in self.conn.execute(
            "SELECT region, event_ticker, capital_reserved FROM orders WHERE account_id = ? AND status IN ('open', 'partial')",
            (account_id,),
        ).fetchall():
            reg[r["region"]] = reg.get(r["region"], 0.0) + float(r["capital_reserved"])
            ev[r["event_ticker"]] = ev.get(r["event_ticker"], 0.0) + float(r["capital_reserved"])
        for r in self.conn.execute(
            "SELECT region, event_ticker, cost_basis FROM positions WHERE account_id = ? AND status = 'open'",
            (account_id,),
        ).fetchall():
            reg[r["region"]] = reg.get(r["region"], 0.0) + float(r["cost_basis"])
            ev[r["event_ticker"]] = ev.get(r["event_ticker"], 0.0) + float(r["cost_basis"])
        return reg, ev

    def has_active_order_or_position(self, account_id: str, strategy_id: str, ticker: str) -> bool:
        o = self.conn.execute(
            "SELECT 1 FROM orders WHERE account_id = ? AND strategy_id = ? AND ticker = ? AND status IN ('open', 'partial') LIMIT 1",
            (account_id, strategy_id, ticker),
        ).fetchone()
        if o:
            return True
        p = self.conn.execute(
            "SELECT 1 FROM positions WHERE account_id = ? AND strategy_id = ? AND ticker = ? AND status = 'open' LIMIT 1",
            (account_id, strategy_id, ticker),
        ).fetchone()
        return p is not None

    def compute_order_qty(
        self,
        account_id: str,
        strategy: StrategyConfig,
        price: float,
        region: str,
        event_ticker: str,
        visible_liquidity_qty: float,
    ) -> Tuple[int, Optional[str]]:
        """Compute risk-capped contract quantity for a given account & strategy.
        Returns (qty, rejection_reason_or_None).
        """
        self.roll_daily_drawdown_if_needed(account_id)
        acct = self.get_account(account_id)
        cfg = PAPER_ACCOUNTS[account_id]

        if int(acct["halted"]):
            return 0, f"ACCOUNT_HALTED:{acct['halt_reason']}"

        eq = self.account_equity(acct)
        cash = float(acct["cash_available"])
        reg_exp, ev_exp = self.get_exposure(account_id)

        # Target notional based on account sizing mode
        if cfg.sizing_mode == "fixed25":
            target_usd = cfg.fixed_notional_usd
        else:
            target_usd = eq * cfg.max_equity_pct_per_trade
            # Liquidity cap for dynamic sizing: cap at 25% of visible book depth (min $25 floor)
            if visible_liquidity_qty > 0:
                liq_cap_usd = max(25.0, 0.25 * visible_liquidity_qty * price)
                target_usd = min(target_usd, liq_cap_usd)

        # Regional cluster cap (<= 25% of equity)
        reg_cap_rem = max(0.0, eq * cfg.max_region_pct - reg_exp.get(region, 0.0))
        if reg_cap_rem < price * strategy.min_qty:
            return 0, "CLUSTER_CAP"

        # Single-event cap (<= 10% of equity)
        ev_cap_rem = max(0.0, eq * cfg.max_event_pct - ev_exp.get(event_ticker, 0.0))
        if ev_cap_rem < price * strategy.min_qty:
            return 0, "EVENT_CAP"

        # Cash available check (leave small buffer for taker fee)
        fee_mult = 1.02 if strategy.order_type == "taker" else 1.0
        allowed_usd = min(target_usd, reg_cap_rem, ev_cap_rem, cash / fee_mult)
        qty = int(math.floor(allowed_usd / price))

        if strategy.order_type == "taker" and visible_liquidity_qty > 0:
            qty = min(qty, int(math.floor(visible_liquidity_qty)))

        if qty < strategy.min_qty:
            if strategy.min_qty >= 25 and qty > 0:
                return 0, "QTY_LT_25_FEE_DRAG"
            if cash / fee_mult < price * strategy.min_qty:
                return 0, "INSUFFICIENT_CASH"
            return 0, "INSUFFICIENT_LIQUIDITY_OR_MIN_QTY"

        # Final exact cash check with exact fee
        fee = kalshi_taker_fee(qty, price) if strategy.order_type == "taker" else 0.0
        if qty * price + fee > cash + 1e-6:
            qty = max(0, qty - 1)
            if qty < strategy.min_qty:
                return 0, "INSUFFICIENT_CASH"

        return qty, None

    # --------------------------------------------------------------------------
    # DECISION LOGGING
    # --------------------------------------------------------------------------

    def log_decision(
        self,
        cycle_num: int,
        account_id: str,
        strategy_id: str,
        ticker: str,
        outcome: str,
        reason: str,
        subtag: Optional[str] = None,
        station_code: Optional[str] = None,
        family: Optional[str] = None,
        side: Optional[str] = None,
        price: Optional[float] = None,
        fair_prob: Optional[float] = None,
        edge_c: Optional[float] = None,
        details: Optional[dict] = None,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO decisions
            (ts_utc, cycle_num, account_id, strategy_id, subtag, ticker, station_code,
             family, side, price, fair_prob, edge_c, outcome, reason, details_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                utc_now_iso(),
                cycle_num,
                account_id,
                strategy_id,
                subtag,
                ticker,
                station_code,
                family,
                side,
                price,
                fair_prob,
                edge_c,
                outcome,
                reason,
                json.dumps(details or {}),
            ),
        )

    # --------------------------------------------------------------------------
    # ORDER PLACEMENT (MAKER & TAKER)
    # --------------------------------------------------------------------------

    def place_maker_order(
        self,
        account_id: str,
        strategy: StrategyConfig,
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
        """Place a resting maker limit order with realistic FIFO queue_ahead."""
        region = get_station_region(station_code)
        limit_price = round(limit_price, 4)
        notional = round(qty * limit_price, 6)
        queue_ahead = book.bid_depth_at_or_above(side, limit_price)
        order_id = f"ORD-{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()

        # Reserve capital from cash_available -> reserved_orders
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

    def execute_taker_order(
        self,
        account_id: str,
        strategy: StrategyConfig,
        ticker: str,
        event_ticker: str,
        station_code: str,
        side: str,
        max_price: float,
        target_qty: int,
        book: OrderBookSnapshot,
        fair_prob: float,
        weather_note: str = "",
        subtag: Optional[str] = None,
    ) -> Optional[Tuple[str, int, float, float]]:
        """Immediately sweep available ask depth up to max_price with exact Kalshi taker fee."""
        levels = book.ask_depth_at_or_below(side, max_price)
        if not levels:
            return None

        rem = target_qty
        fills_breakdown: List[Tuple[float, int]] = []
        for ask_p, avail_q in levels:
            take = min(rem, int(math.floor(avail_q)))
            if take > 0:
                fills_breakdown.append((ask_p, take))
                rem -= take
            if rem <= 0:
                break

        total_qty = sum(q for _, q in fills_breakdown)
        if total_qty < strategy.min_qty:
            return None

        notional = round(sum(p * q for p, q in fills_breakdown), 6)
        avg_price = round(notional / total_qty, 6)
        # Exact Kalshi per-order cent-ceiling fee
        fee = kalshi_taker_fee(total_qty, avg_price)

        acct = self.get_account(account_id)
        if notional + fee > float(acct["cash_available"]) + 1e-6:
            return None

        region = get_station_region(station_code)
        order_id = f"ORD-{uuid.uuid4().hex[:12]}"
        fill_id = f"FIL-{uuid.uuid4().hex[:12]}"
        now = utc_now_iso()

        self.conn.execute(
            """
            UPDATE accounts
            SET cash_available = ROUND(cash_available - ? - ?, 6),
                locked_positions = ROUND(locked_positions + ?, 6),
                fees_paid = ROUND(fees_paid + ?, 6),
                updated_utc = ?
            WHERE account_id = ?
            """,
            (notional, fee, notional, fee, now, account_id),
        )
        self.conn.execute(
            """
            INSERT INTO orders
            (order_id, account_id, strategy_id, strategy_hash, subtag, ticker, event_ticker,
             family, station_code, region, side, order_type, limit_price, qty_ordered,
             qty_filled, qty_remaining, queue_ahead_init, queue_ahead_rem, capital_reserved,
             fair_prob, market_bid, market_ask, weather_note, status, cancel_reason,
             created_utc, updated_utc, last_trade_ts_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'taker', ?, ?, ?, 0, 0.0, 0.0, 0.0, ?, ?, ?, ?, 'filled', NULL, ?, ?, 0.0)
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
                max_price,
                total_qty,
                total_qty,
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
                avg_price,
                total_qty,
                notional,
                fee,
                fair_prob,
                now,
            ),
        )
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
            fill_qty=total_qty,
            fill_price=avg_price,
            fee_usd=fee,
            fair_prob=fair_prob,
            weather_note=weather_note,
        )
        self._update_equity_metrics(account_id)
        self.conn.commit()
        return (order_id, total_qty, avg_price, fee)

    def _upsert_position(
        self,
        account_id: str,
        strategy_id: str,
        strategy_hash: str,
        subtag: Optional[str],
        ticker: str,
        event_ticker: str,
        family: str,
        station_code: str,
        region: str,
        side: str,
        fill_qty: int,
        fill_price: float,
        fee_usd: float,
        fair_prob: Optional[float],
        weather_note: str,
    ) -> None:
        now = utc_now_iso()
        existing = self.conn.execute(
            """
            SELECT * FROM positions
            WHERE account_id = ? AND strategy_id = ? AND ticker = ? AND side = ? AND status = 'open'
            LIMIT 1
            """,
            (account_id, strategy_id, ticker, side),
        ).fetchone()
        if existing is None:
            pos_id = f"POS-{uuid.uuid4().hex[:12]}"
            cost = round(fill_qty * fill_price, 6)
            self.conn.execute(
                """
                INSERT INTO positions
                (position_id, account_id, strategy_id, strategy_hash, subtag, ticker,
                 event_ticker, family, station_code, region, side, qty, avg_entry_price,
                 cost_basis, fees_paid, fair_prob_entry, weather_note, status,
                 settlement_result, payout, realized_pnl, opened_utc, settled_utc)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', NULL, NULL, NULL, ?, NULL)
                """,
                (
                    pos_id,
                    account_id,
                    strategy_id,
                    strategy_hash,
                    subtag,
                    ticker,
                    event_ticker,
                    family,
                    station_code,
                    region,
                    side,
                    fill_qty,
                    fill_price,
                    cost,
                    fee_usd,
                    fair_prob,
                    weather_note,
                    now,
                ),
            )
        else:
            new_qty = int(existing["qty"]) + fill_qty
            new_cost = round(float(existing["cost_basis"]) + fill_qty * fill_price, 6)
            new_avg = round(new_cost / new_qty, 6)
            new_fees = round(float(existing["fees_paid"]) + fee_usd, 6)
            self.conn.execute(
                """
                UPDATE positions
                SET qty = ?, avg_entry_price = ?, cost_basis = ?, fees_paid = ?
                WHERE position_id = ?
                """,
                (new_qty, new_avg, new_cost, new_fees, existing["position_id"]),
            )

    # --------------------------------------------------------------------------
    # FIFO QUEUE PROCESSING & STALE-ORDER CANCELLATION
    # --------------------------------------------------------------------------

    def process_fifo_trades(self, ticker: str, trades: List[TradePrint]) -> int:
        """Advance FIFO queue for all open/partial maker orders on ticker using new real trades.
        Returns number of fills generated.
        """
        if not trades:
            return 0
        orders = self.conn.execute(
            "SELECT * FROM orders WHERE ticker = ? AND order_type = 'maker' AND status IN ('open', 'partial')",
            (ticker,),
        ).fetchall()
        if not orders:
            return 0

        sorted_trades = sorted(trades, key=lambda t: t.ts_epoch)
        fills_created = 0

        for o in orders:
            last_seen = float(o["last_trade_ts_seen"])
            qty_rem = int(o["qty_remaining"])
            qty_filled = int(o["qty_filled"])
            q_ahead = float(o["queue_ahead_rem"])
            cap_res = float(o["capital_reserved"])
            limit_p = float(o["limit_price"])
            side = o["side"]

            new_last_seen = last_seen
            total_newly_filled = 0

            for tr in sorted_trades:
                if tr.ts_epoch <= last_seen:
                    continue
                new_last_seen = max(new_last_seen, tr.ts_epoch)
                if qty_rem <= 0:
                    continue

                # Determine effective trade price in our side's coordinates
                # Buying YES at limit_p: fills when yes_price < limit_p (trade-through)
                # or yes_price == limit_p and taker sold YES (taker_side == 'no').
                # Buying NO at limit_p: no_price = 1 - yes_price. Fills when no_price < limit_p
                # (i.e. yes_price > 1 - limit_p) or no_price == limit_p and taker sold NO (taker_side == 'yes').
                side_price = tr.yes_price if side == "yes" else round(1.0 - tr.yes_price, 4)
                hits_our_bid = (tr.taker_side == "no") if side == "yes" else (tr.taker_side == "yes")

                if side_price < limit_p - 1e-4:
                    # Traded strictly through our bid price -> queue ahead cleared, immediate fill up to trade count
                    q_ahead = 0.0
                    fill_now = min(qty_rem, int(math.floor(tr.count)))
                elif abs(side_price - limit_p) <= 1e-4 and hits_our_bid:
                    # Taker hit our price level -> drain FIFO queue_ahead first
                    if tr.count <= q_ahead:
                        q_ahead = round(q_ahead - tr.count, 4)
                        fill_now = 0
                    else:
                        excess = tr.count - q_ahead
                        q_ahead = 0.0
                        fill_now = min(qty_rem, int(math.floor(excess)))
                else:
                    fill_now = 0

                if fill_now > 0:
                    qty_rem -= fill_now
                    qty_filled += fill_now
                    total_newly_filled += fill_now

            if total_newly_filled > 0:
                fill_notional = round(total_newly_filled * limit_p, 6)
                cap_res = max(0.0, round(cap_res - fill_notional, 6))
                fee = kalshi_maker_fee(total_newly_filled, limit_p)  # $0.00
                new_status = "filled" if qty_rem == 0 else "partial"
                now = utc_now_iso()

                self.conn.execute(
                    """
                    UPDATE orders
                    SET qty_filled = ?, qty_remaining = ?, queue_ahead_rem = ?,
                        capital_reserved = ?, status = ?, updated_utc = ?, last_trade_ts_seen = ?
                    WHERE order_id = ?
                    """,
                    (qty_filled, qty_rem, q_ahead, cap_res, new_status, now, new_last_seen, o["order_id"]),
                )
                self.conn.execute(
                    """
                    UPDATE accounts
                    SET reserved_orders = ROUND(MAX(0.0, reserved_orders - ?), 6),
                        locked_positions = ROUND(locked_positions + ?, 6),
                        updated_utc = ?
                    WHERE account_id = ?
                    """,
                    (fill_notional, fill_notional, now, o["account_id"]),
                )
                self.conn.execute(
                    """
                    INSERT INTO fills
                    (fill_id, order_id, account_id, strategy_id, strategy_hash, subtag, ticker,
                     event_ticker, family, station_code, region, side, order_type, fill_price,
                     qty, notional, fee_usd, fair_prob, filled_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'maker', ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"FIL-{uuid.uuid4().hex[:12]}",
                        o["order_id"],
                        o["account_id"],
                        o["strategy_id"],
                        o["strategy_hash"],
                        o["subtag"],
                        o["ticker"],
                        o["event_ticker"],
                        o["family"],
                        o["station_code"],
                        o["region"],
                        o["side"],
                        limit_p,
                        total_newly_filled,
                        fill_notional,
                        fee,
                        o["fair_prob"],
                        now,
                    ),
                )
                self._upsert_position(
                    account_id=o["account_id"],
                    strategy_id=o["strategy_id"],
                    strategy_hash=o["strategy_hash"],
                    subtag=o["subtag"],
                    ticker=o["ticker"],
                    event_ticker=o["event_ticker"],
                    family=o["family"],
                    station_code=o["station_code"],
                    region=o["region"],
                    side=o["side"],
                    fill_qty=total_newly_filled,
                    fill_price=limit_p,
                    fee_usd=fee,
                    fair_prob=o["fair_prob"],
                    weather_note=o["weather_note"] or "",
                )
                fills_created += 1
            elif new_last_seen > last_seen or q_ahead != float(o["queue_ahead_rem"]):
                self.conn.execute(
                    """
                    UPDATE orders
                    SET queue_ahead_rem = ?, last_trade_ts_seen = ?, updated_utc = ?
                    WHERE order_id = ?
                    """,
                    (q_ahead, new_last_seen, utc_now_iso(), o["order_id"]),
                )

        self.conn.commit()
        return fills_created

    def cancel_order(self, order_id: str, reason: str) -> bool:
        o = self.conn.execute(
            "SELECT * FROM orders WHERE order_id = ? AND status IN ('open', 'partial')",
            (order_id,),
        ).fetchone()
        if o is None:
            return False
        release = float(o["capital_reserved"])
        now = utc_now_iso()
        new_status = "canceled_partial" if int(o["qty_filled"]) > 0 else "canceled"
        self.conn.execute(
            """
            UPDATE orders
            SET qty_remaining = 0, capital_reserved = 0.0, status = ?, cancel_reason = ?, updated_utc = ?
            WHERE order_id = ?
            """,
            (new_status, reason, now, order_id),
        )
        if release > 0:
            self.conn.execute(
                """
                UPDATE accounts
                SET reserved_orders = ROUND(MAX(0.0, reserved_orders - ?), 6),
                    cash_available = ROUND(cash_available + ?, 6),
                    updated_utc = ?
                WHERE account_id = ?
                """,
                (release, release, now, o["account_id"]),
            )
        self.conn.commit()
        return True

    def check_stale_and_invalidate_orders(
        self,
        ticker: str,
        book: OrderBookSnapshot,
        current_fair_yes: Optional[float],
        station_stale: bool,
        cycle_num: int,
    ) -> int:
        """Cancel resting orders if tape jumped >= 3c against us, station went stale, or fair prob invalidated."""
        orders = self.conn.execute(
            "SELECT * FROM orders WHERE ticker = ? AND order_type = 'maker' AND status IN ('open', 'partial')",
            (ticker,),
        ).fetchall()
        canceled = 0
        for o in orders:
            strat = FROZEN_STRATEGIES.get(o["strategy_id"])
            jump_thresh = (strat.stale_jump_cancel_cents / 100.0) if strat else 0.03
            side = o["side"]
            limit_p = float(o["limit_price"])
            reason = None

            if station_stale:
                reason = "STATION_STALE_CANCEL"
            else:
                # Check tape jump against our resting bid:
                # If the current best ask on our side dropped below limit_p - jump_thresh,
                # or best bid moved >= jump_thresh away from our limit_p
                cur_bid = book.best_yes_bid if side == "yes" else book.best_no_bid
                cur_ask = book.best_yes_ask if side == "yes" else book.best_no_ask
                if cur_bid is not None and abs(cur_bid - limit_p) >= jump_thresh - 1e-6:
                    reason = "STALE_JUMP_CANCEL"
                elif cur_ask is not None and cur_ask <= limit_p - jump_thresh + 1e-6:
                    reason = "STALE_JUMP_CANCEL"

                # Weather fair-prob invalidation check
                if reason is None and current_fair_yes is not None:
                    fair_side = current_fair_yes if side == "yes" else (1.0 - current_fair_yes)
                    if strat and strat.reject_below_confirm_prob is not None and fair_side < strat.reject_below_confirm_prob:
                        reason = "WEATHER_INVALIDATION_CANCEL"
                    elif fair_side < limit_p - 0.01:
                        reason = "FAIR_PROB_DROP_CANCEL"

            if reason:
                if self.cancel_order(o["order_id"], reason):
                    canceled += 1
                    self.log_decision(
                        cycle_num=cycle_num,
                        account_id=o["account_id"],
                        strategy_id=o["strategy_id"],
                        ticker=ticker,
                        outcome="canceled",
                        reason=reason,
                        subtag=o["subtag"],
                        station_code=o["station_code"],
                        family=o["family"],
                        side=side,
                        price=limit_p,
                        fair_prob=(
                            current_fair_yes if (current_fair_yes is not None and side == "yes")
                            else ((1.0 - current_fair_yes) if current_fair_yes is not None else None)
                        ),
                    )
        self.conn.commit()
        return canceled

    # --------------------------------------------------------------------------
    # SETTLEMENT RECONCILIATION
    # --------------------------------------------------------------------------

    def settle_market(self, ticker: str, result: str) -> int:
        """Reconcile all open orders & positions on a settled Kalshi market ('yes' or 'no')."""
        result = result.lower().strip()
        if result not in ("yes", "no"):
            return 0

        # Cancel any leftover resting orders on this ticker
        open_ords = self.conn.execute(
            "SELECT order_id FROM orders WHERE ticker = ? AND status IN ('open', 'partial')",
            (ticker,),
        ).fetchall()
        for r in open_ords:
            self.cancel_order(r["order_id"], "EXPIRED_UNFILLED")

        # Settle all open positions
        positions = self.conn.execute(
            "SELECT * FROM positions WHERE ticker = ? AND status = 'open'",
            (ticker,),
        ).fetchall()
        if not positions:
            return 0

        now = utc_now_iso()
        touched_accounts = set()
        for p in positions:
            qty = int(p["qty"])
            cost = float(p["cost_basis"])
            fees = float(p["fees_paid"])
            won = (p["side"] == result)
            payout = float(qty) if won else 0.0
            pnl = round(payout - cost - fees, 6)

            self.conn.execute(
                """
                UPDATE positions
                SET status = 'settled', settlement_result = ?, payout = ?, realized_pnl = ?, settled_utc = ?
                WHERE position_id = ?
                """,
                (result, payout, pnl, now, p["position_id"]),
            )
            self.conn.execute(
                """
                UPDATE accounts
                SET cash_available = ROUND(cash_available + ?, 6),
                    locked_positions = ROUND(MAX(0.0, locked_positions - ?), 6),
                    realized_pnl = ROUND(realized_pnl + ?, 6),
                    updated_utc = ?
                WHERE account_id = ?
                """,
                (payout, cost, pnl, now, p["account_id"]),
            )
            touched_accounts.add(p["account_id"])

        for aid in touched_accounts:
            self._update_equity_metrics(aid)
        self.conn.commit()
        return len(positions)

    def record_equity_snapshots(self) -> None:
        now = utc_now_iso()
        for aid in PAPER_ACCOUNTS:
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
                    eq,
                    float(acct["cash_available"]),
                    float(acct["reserved_orders"]),
                    float(acct["locked_positions"]),
                    float(acct["realized_pnl"]),
                    dd,
                ),
            )
        self.conn.commit()

    def get_active_tickers(self) -> List[str]:
        rows = self.conn.execute(
            """
            SELECT DISTINCT ticker FROM orders WHERE status IN ('open', 'partial')
            UNION
            SELECT DISTINCT ticker FROM positions WHERE status = 'open'
            """
        ).fetchall()
        return [r[0] for r in rows]
