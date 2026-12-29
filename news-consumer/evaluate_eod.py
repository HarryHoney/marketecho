#!/usr/bin/env python3
"""
Phase 5 (v2): Post-Signal Intraday & EOD Stock Performance Evaluator.

Evaluates analyzed news signals stored in `market_signals.db` STRICTLY from the
first 5-minute price bar AT OR AFTER `processed_at_unix` (when the signal was
produced — eliminating lookahead bias and weekend-vs-Friday scoring bugs).

Stores results in the dedicated `signal_evaluations` table (one row per signal,
symbol, and window: `60m` and `eod`), and compares directional accuracy against:
  1. A naive `always_up` baseline.
  2. Benchmark `SPY` return over the exact same time window (`excess_return_pct`).

Usage:
  python3 news-consumer/evaluate_eod.py                # Evaluate & send Discord scorecard
  python3 news-consumer/evaluate_eod.py -n 20          # Evaluate latest 20 signals
  python3 news-consumer/evaluate_eod.py --only-new     # Only evaluate signals without rows
"""
from __future__ import annotations

import argparse
import datetime
import json
import logging
import sqlite3
import sys
import threading
import time
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

from consumer.adapters.discord_adapter import create_notifier_from_env
from consumer.adapters.market_data_adapter import (
    YahooFinanceMarketDataAdapter,
    classify_direction,
    resolve_market_symbol,
)
from consumer.adapters.sink_adapter import SQLiteSinkAdapter
from consumer.ports.market_data import MarketDataPort, PriceBar, WindowMove
from consumer.ports.notifier import NotificationPort
from query_signals import resolve_db_path

logger = logging.getLogger("eod-evaluator")
US_EASTERN_TZ = ZoneInfo("America/New_York")
EVALUATION_WINDOWS: tuple[tuple[str, int | None], ...] = (
    ("60m", 3600),
    ("eod", None),
)


def ensure_eod_columns(db_path: Path) -> None:
    """Ensures both legacy market_signals columns and the signal_evaluations table exist."""
    SQLiteSinkAdapter(db_path=db_path)


def compute_post_signal_move(
    symbol: str,
    bars: list[PriceBar],
    after_unix: int,
    window_label: str,
    window_seconds: int | None = None,
) -> WindowMove | None:
    """
    Computes the price move strictly AFTER `after_unix`:
    - Entry: first bar whose timestamp_unix >= after_unix (open price).
    - Exit:
      * For `60m`: first bar >= entry_time + 3600s (or last bar of that same session).
      * For `eod`: last bar of the entry bar's US/Eastern trading date.
    Returns None if no post-signal bar exists yet (e.g., weekend or pre-open news).
    """
    if not bars:
        return None

    post_bars = [b for b in bars if b.timestamp_unix >= after_unix]
    if not post_bars:
        return None

    entry_bar = post_bars[0]
    if entry_bar.open_price <= 0:
        return None

    entry_date_et = datetime.datetime.fromtimestamp(
        entry_bar.timestamp_unix, tz=datetime.timezone.utc
    ).astimezone(US_EASTERN_TZ).date()

    same_session_bars = [
        b
        for b in post_bars
        if datetime.datetime.fromtimestamp(
            b.timestamp_unix, tz=datetime.timezone.utc
        ).astimezone(US_EASTERN_TZ).date()
        == entry_date_et
    ]
    if not same_session_bars:
        return None

    if window_seconds is None:
        exit_bar = same_session_bars[-1]
    else:
        target_exit = entry_bar.timestamp_unix + window_seconds
        candidates = [b for b in same_session_bars if b.timestamp_unix >= target_exit]
        if not candidates:
            # Window has not elapsed yet in this trading session
            return None
        exit_bar = candidates[0]

    ret_pct = ((exit_bar.close_price - entry_bar.open_price) / entry_bar.open_price) * 100.0
    return WindowMove(
        symbol=symbol,
        window_label=window_label,
        entry_time_unix=entry_bar.timestamp_unix,
        entry_price=round(entry_bar.open_price, 2),
        exit_time_unix=exit_bar.timestamp_unix,
        exit_price=round(exit_bar.close_price, 2),
        return_pct=round(ret_pct, 2),
        direction=classify_direction(ret_pct),
    )


def score_direction(sentiment: str, direction: str) -> str:
    """Scores a predicted sentiment against an actual price direction."""
    sent = (sentiment or "NEUTRAL").strip().upper()
    if sent == "BULLISH":
        if direction == "UP":
            return "ACCURATE"
        if direction == "DOWN":
            return "DIVERGENT"
        return "FLAT_MARKET"
    if sent == "BEARISH":
        if direction == "DOWN":
            return "ACCURATE"
        if direction == "UP":
            return "DIVERGENT"
        return "FLAT_MARKET"
    return "ACCURATE" if direction == "FLAT" else "NEUTRAL_BASELINE"


def run_eod_evaluation(
    db_path: Path,
    market_data: MarketDataPort | None = None,
    notifier: NotificationPort | None = None,
    limit: int = 100,
    force_all: bool = True,
) -> list[dict]:
    """
    Evaluates analyzed signals in `market_signals` strictly on post-signal 5m bars
    for both `60m` and `eod` windows, computes SPY excess return and `always_up`
    baseline outcomes, and upserts rows into `signal_evaluations`.
    """
    ensure_eod_columns(db_path)

    adapter = market_data or YahooFinanceMarketDataAdapter()
    now_unix = int(time.time())

    # Pre-fetch SPY bars once for benchmark excess-return comparison
    spy_bars = adapter.get_intraday_bars("SPY", interval="5m", range_str="5d")

    with sqlite3.connect(db_path, timeout=10.0) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        if force_all:
            rows = conn.execute(
                "SELECT * FROM market_signals ORDER BY id DESC LIMIT ?",
                (max(1, limit),),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT * FROM market_signals
                WHERE evaluated_at_unix IS NULL OR evaluated_at_unix = 0
                ORDER BY id DESC LIMIT ?
                """,
                (max(1, limit),),
            ).fetchall()

        updated_records: list[dict] = []
        for r in rows:
            row_dict = dict(r)
            row_id = row_dict["id"]
            processed_at = int(row_dict.get("processed_at_unix") or 0)
            if processed_at <= 0:
                continue

            tickers = json.loads(row_dict.get("tickers_json") or "[]")
            indices = json.loads(row_dict.get("index_identifiers_json") or "[]")
            if not indices and row_dict.get("index_identifier"):
                indices = [
                    s.strip()
                    for s in str(row_dict["index_identifier"]).split(",")
                    if s.strip()
                ]

            yf_symbol, display_symbol = resolve_market_symbol(tickers, indices)
            bars = adapter.get_intraday_bars(yf_symbol, interval="5m", range_str="5d")
            if not bars and yf_symbol != "SPY":
                bars = spy_bars
                if bars:
                    display_symbol = f"SPY (fallback for {yf_symbol})"

            sentiment = (row_dict.get("sentiment") or "NEUTRAL").strip().upper()
            sentiment_score = float(row_dict.get("sentiment_score") or 0.0)

            eod_move: WindowMove | None = None
            eod_outcome = ""
            eod_summary = ""
            eod_spy_ret: float | None = None
            eod_excess_ret: float | None = None

            for window_label, window_secs in EVALUATION_WINDOWS:
                move = compute_post_signal_move(
                    symbol=display_symbol,
                    bars=bars,
                    after_unix=processed_at,
                    window_label=window_label,
                    window_seconds=window_secs,
                )
                if move is None:
                    continue

                spy_move = compute_post_signal_move(
                    symbol="SPY",
                    bars=spy_bars,
                    after_unix=processed_at,
                    window_label=window_label,
                    window_seconds=window_secs,
                )
                spy_ret = spy_move.return_pct if spy_move is not None else None
                excess_ret = round(move.return_pct - spy_ret, 2) if spy_ret is not None else None

                outcome = score_direction(sentiment, move.direction)
                baseline_up = score_direction("BULLISH", move.direction)

                conn.execute(
                    """
                    INSERT INTO signal_evaluations (
                        signal_id, symbol, window_label,
                        entry_time_unix, entry_price, exit_time_unix, exit_price,
                        return_pct, spy_return_pct, excess_return_pct,
                        actual_direction, sentiment, outcome, baseline_up_outcome,
                        evaluated_at_unix
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(signal_id, symbol, window_label) DO UPDATE SET
                        entry_time_unix = excluded.entry_time_unix,
                        entry_price = excluded.entry_price,
                        exit_time_unix = excluded.exit_time_unix,
                        exit_price = excluded.exit_price,
                        return_pct = excluded.return_pct,
                        spy_return_pct = excluded.spy_return_pct,
                        excess_return_pct = excluded.excess_return_pct,
                        actual_direction = excluded.actual_direction,
                        sentiment = excluded.sentiment,
                        outcome = excluded.outcome,
                        baseline_up_outcome = excluded.baseline_up_outcome,
                        evaluated_at_unix = excluded.evaluated_at_unix
                    """,
                    (
                        row_id,
                        display_symbol,
                        window_label,
                        move.entry_time_unix,
                        move.entry_price,
                        move.exit_time_unix,
                        move.exit_price,
                        move.return_pct,
                        spy_ret,
                        excess_ret,
                        move.direction,
                        sentiment,
                        outcome,
                        baseline_up,
                        now_unix,
                    ),
                )

                if window_label == "eod":
                    eod_move = move
                    eod_outcome = outcome
                    eod_spy_ret = spy_ret
                    eod_excess_ret = excess_ret
                    entry_dt = datetime.datetime.fromtimestamp(
                        move.entry_time_unix, tz=datetime.timezone.utc
                    ).astimezone(US_EASTERN_TZ).strftime("%Y-%m-%d %H:%M ET")
                    spy_text = (
                        f" | SPY: {spy_ret:+.2f}% (excess {excess_ret:+.2f}%)"
                        if spy_ret is not None and excess_ret is not None
                        else ""
                    )
                    eod_summary = (
                        f"{display_symbol} {move.entry_price:.2f} -> {move.exit_price:.2f} "
                        f"({move.return_pct:+.2f}% from {entry_dt}){spy_text} — [{outcome}]"
                    )

            if eod_move is not None:
                conn.execute(
                    """
                    UPDATE market_signals
                    SET evaluated_symbol = ?,
                        price_open = ?,
                        eod_close_price = ?,
                        actual_change_pct = ?,
                        actual_direction = ?,
                        prediction_outcome = ?,
                        performance_summary = ?,
                        evaluated_at_unix = ?
                    WHERE id = ?
                    """,
                    (
                        display_symbol,
                        eod_move.entry_price,
                        eod_move.exit_price,
                        eod_move.return_pct,
                        eod_move.direction,
                        eod_outcome,
                        eod_summary,
                        now_unix,
                        row_id,
                    ),
                )
                updated_records.append(
                    {
                        "id": row_id,
                        "title": row_dict.get("title"),
                        "sentiment": sentiment,
                        "sentiment_score": round(sentiment_score, 2),
                        "evaluated_symbol": display_symbol,
                        "price_open": eod_move.entry_price,
                        "eod_close_price": eod_move.exit_price,
                        "actual_change_pct": eod_move.return_pct,
                        "spy_return_pct": eod_spy_ret,
                        "excess_return_pct": eod_excess_ret,
                        "actual_direction": eod_move.direction,
                        "prediction_outcome": eod_outcome,
                        "baseline_up_outcome": score_direction("BULLISH", eod_move.direction),
                        "performance_summary": eod_summary,
                    }
                )
        conn.commit()

    if notifier is not None and updated_records:
        notifier.notify_eod_summary(updated_records)

    return updated_records


def seconds_until_next_us_market_close(
    now_utc: datetime.datetime | None = None,
    close_hour_et: int = 16,
    close_minute_et: int = 15,
) -> float:
    """
    Calculates seconds until the next US market close evaluation window
    (default 16:15 America/New_York, Monday-Friday).
    """
    current_utc = now_utc or datetime.datetime.now(datetime.timezone.utc)
    now_et = current_utc.astimezone(US_EASTERN_TZ)

    target_et = now_et.replace(
        hour=close_hour_et,
        minute=close_minute_et,
        second=0,
        microsecond=0,
    )
    if now_et >= target_et:
        target_et += datetime.timedelta(days=1)

    while target_et.weekday() >= 5:
        target_et += datetime.timedelta(days=1)

    return max(1.0, (target_et - now_et).total_seconds())


def start_us_market_close_scheduler(
    db_path: Path,
    notifier: NotificationPort | None = None,
) -> threading.Thread:
    active_notifier = notifier or create_notifier_from_env()

    def _scheduler_loop() -> None:
        while True:
            wait_sec = seconds_until_next_us_market_close()
            next_run_et = (
                datetime.datetime.now(datetime.timezone.utc)
                + datetime.timedelta(seconds=wait_sec)
            ).astimezone(US_EASTERN_TZ)
            logger.info(
                "Scheduled next US Market Close EOD evaluation for %s ET (in %.1f hours)",
                next_run_et.strftime("%Y-%m-%d %H:%M:%S"),
                wait_sec / 3600.0,
            )
            time.sleep(wait_sec)
            try:
                logger.info("US Market Close bell reached — running post-signal EOD evaluation...")
                records = run_eod_evaluation(
                    db_path=db_path,
                    notifier=active_notifier,
                    limit=100,
                    force_all=False,
                )
                logger.info("Completed scheduled EOD evaluation (%d signals).", len(records))
            except Exception as exc:
                logger.error("Scheduled EOD evaluation failed: %s", exc)
            time.sleep(60)

    thread = threading.Thread(target=_scheduler_loop, name="us-market-close-eod", daemon=True)
    thread.start()
    return thread


def main() -> None:
    repo_env = Path(__file__).resolve().parent.parent / ".env"
    if repo_env.exists():
        load_dotenv(dotenv_path=repo_env, override=False)

    parser = argparse.ArgumentParser(
        description="Evaluate analyzed news signals on post-signal 5m bars (+60m & EOD) vs SPY and always-up baseline."
    )
    parser.add_argument("-n", "--limit", type=int, default=50, help="Max latest signals to evaluate.")
    parser.add_argument("--only-new", action="store_true", help="Only evaluate unevaluated signals.")
    parser.add_argument("--no-discord", action="store_true", help="Skip sending Discord scorecard.")
    parser.add_argument("--db", type=str, default=None, help="Custom path to market_signals.db.")
    args = parser.parse_args()

    db_path = resolve_db_path(args.db)
    if not db_path.exists():
        print(f"Database not found at: {db_path}", file=sys.stderr)
        sys.exit(1)

    notifier = None if args.no_discord else create_notifier_from_env()
    results = run_eod_evaluation(
        db_path=db_path,
        notifier=notifier,
        limit=args.limit,
        force_all=not args.only_new,
    )

    directional = [r for r in results if r["sentiment"] in ("BULLISH", "BEARISH")]
    matched = [r for r in directional if r["prediction_outcome"] == "ACCURATE"]
    missed = [r for r in directional if r["prediction_outcome"] == "DIVERGENT"]
    base_up_hits = [r for r in directional if r["baseline_up_outcome"] == "ACCURATE"]
    denom = len(matched) + len(missed)
    win_rate = (len(matched) / denom * 100.0) if denom > 0 else 0.0
    base_rate = (len(base_up_hits) / denom * 100.0) if denom > 0 else 0.0

    print(
        f"=== Evaluated {len(results)} Post-Signal EOD Record(s) | "
        f"Model: {win_rate:.1f}% ({len(matched)}/{denom}) vs Always-Up Baseline: {base_rate:.1f}% ===\n"
    )
    for item in results:
        print(f"[{item['id']}] {item['title']}")
        print(f"    Predicted : {item['sentiment']} ({item['sentiment_score']:+.2f})")
        print(f"    Result    : {item['performance_summary']}")
        print("-" * 88)


if __name__ == "__main__":
    main()
