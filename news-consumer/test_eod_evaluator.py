import datetime
import json
import sqlite3
import httpx
import pytest

import schema.article_pb2 as article_pb2
from consumer.domain.models import MarketSignalSchema, SentimentEnum
from consumer.ports.market_data import EODQuote, MarketDataPort, PriceBar
from consumer.ports.notifier import NotificationPort
from consumer.adapters.discord_adapter import DiscordWebhookAdapter
from consumer.adapters.market_data_adapter import (
    YahooFinanceMarketDataAdapter,
    resolve_market_symbol,
)
from consumer.adapters.sink_adapter import SQLiteSinkAdapter
from evaluate_eod import (
    compute_post_signal_move,
    run_eod_evaluation,
    seconds_until_next_us_market_close,
)
from query_signals import fetch_last_n_signals


def test_resolve_market_symbol_prefers_ticker_then_maps_index():
    yf_sym, display = resolve_market_symbol(["$NVDA", "MSFT"], ["S&P 500"])
    assert yf_sym == "NVDA"
    assert display == "NVDA"

    yf_sym, display = resolve_market_symbol([], ["NASDAQ-100", "S&P 500"])
    assert yf_sym == "^NDX"
    assert display == "NASDAQ-100 (^NDX)"

    yf_sym_in, display_in = resolve_market_symbol([], ["NIFTY 50"])
    assert yf_sym_in == "^NSEI"
    assert display_in == "NIFTY 50 (^NSEI)"


def test_yahoo_finance_adapter_parses_v8_chart_response():
    mock_chart_json = {
        "chart": {
            "result": [
                {
                    "meta": {"currency": "USD", "symbol": "NVDA"},
                    "timestamp": [1763078400, 1763164800],
                    "indicators": {
                        "quote": [
                            {
                                "open": [138.0, 140.0],
                                "close": [139.5, 145.6],
                                "high": [140.2, 146.5],
                                "low": [137.5, 139.8],
                            }
                        ]
                    },
                }
            ]
        }
    }

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=mock_chart_json)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    adapter = YahooFinanceMarketDataAdapter(http_client=client)
    assert isinstance(adapter, MarketDataPort)

    quote = adapter.get_eod_quote("NVDA")
    assert quote is not None
    assert quote.symbol == "NVDA"
    assert quote.open_price == 140.0
    assert quote.close_price == 145.6
    assert pytest.approx(quote.change_pct, 0.01) == 4.0
    assert quote.direction == "UP"


def test_compute_post_signal_move_excludes_pre_signal_and_weekend_bars():
    # Friday 2026-11-13 intraday bars (EST = UTC-5)
    t_0930 = int(datetime.datetime(2026, 11, 13, 14, 30, tzinfo=datetime.timezone.utc).timestamp())
    t_1500 = int(datetime.datetime(2026, 11, 13, 20, 0, tzinfo=datetime.timezone.utc).timestamp())
    t_1600 = int(datetime.datetime(2026, 11, 13, 21, 0, tzinfo=datetime.timezone.utc).timestamp())
    t_sat = int(datetime.datetime(2026, 11, 14, 15, 0, tzinfo=datetime.timezone.utc).timestamp())

    bars = [
        PriceBar(t_0930, open_price=100.0, close_price=110.0, high_price=111.0, low_price=99.0),
        PriceBar(t_1500, open_price=110.0, close_price=112.0, high_price=112.5, low_price=109.5),
        PriceBar(t_1600, open_price=112.0, close_price=115.5, high_price=116.0, low_price=111.5),
    ]

    # Signal at 15:00 ET MUST start at 110.0 (NOT 100.0 from 09:30!)
    eod_move = compute_post_signal_move("NVDA", bars, after_unix=t_1500, window_label="eod", window_seconds=None)
    assert eod_move is not None
    assert eod_move.entry_price == 110.0
    assert eod_move.exit_price == 115.5
    assert pytest.approx(eod_move.return_pct, 0.01) == 5.0
    assert eod_move.direction == "UP"

    # +60m window from 15:00 ET exits at 16:00 ET bar
    m60 = compute_post_signal_move("NVDA", bars, after_unix=t_1500, window_label="60m", window_seconds=3600)
    assert m60 is not None
    assert m60.exit_price == 115.5

    # Saturday news MUST return None (no post-signal bar exists yet!)
    sat_move = compute_post_signal_move("NVDA", bars, after_unix=t_sat, window_label="eod", window_seconds=None)
    assert sat_move is None


def test_eod_evaluation_populates_signal_evaluations_and_baselines(tmp_path):
    db_path = tmp_path / "market_signals.db"
    sink = SQLiteSinkAdapter(db_path=db_path)

    t_1400 = int(datetime.datetime(2026, 11, 13, 19, 0, tzinfo=datetime.timezone.utc).timestamp())
    t_1500 = int(datetime.datetime(2026, 11, 13, 20, 0, tzinfo=datetime.timezone.utc).timestamp())
    t_1600 = int(datetime.datetime(2026, 11, 13, 21, 0, tzinfo=datetime.timezone.utc).timestamp())

    art_nvda = article_pb2.Article(
        id="art-nvda-1",
        title="NVIDIA Posts Record Datacenter Revenue",
        source="CNBC",
        url="https://cnbc.com/nvda-q3",
    )
    sig_nvda = MarketSignalSchema(
        companies=["NVIDIA Corporation"],
        tickers=["NVDA"],
        sectors=["Technology", "Semiconductors"],
        index_identifiers=["NASDAQ-100"],
        sentiment=SentimentEnum.BULLISH,
        sentiment_score=0.90,
        confidence=0.95,
        reasoning="Record GPU demand.",
    )
    sink.save_idempotent(article=art_nvda, signal=sig_nvda)

    # Set processed_at_unix to 14:00 ET Friday
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE market_signals SET processed_at_unix = ?", (t_1400,))
        conn.commit()

    class MockBarsAdapter:
        def get_eod_quote(self, symbol: str) -> EODQuote | None:
            return None

        def get_intraday_bars(self, symbol: str, interval: str = "5m", range_str: str = "5d") -> list[PriceBar]:
            if symbol == "NVDA":
                return [
                    PriceBar(t_1400, 140.0, 142.0, 143.0, 139.5),
                    PriceBar(t_1500, 142.0, 144.2, 145.0, 141.5),  # +3.0% at 60m
                    PriceBar(t_1600, 144.0, 147.0, 148.0, 143.5),  # +5.0% at EOD
                ]
            if symbol == "SPY":
                return [
                    PriceBar(t_1400, 500.0, 501.0, 501.5, 499.5),
                    PriceBar(t_1500, 501.0, 505.0, 505.5, 500.5),  # +1.0% at 60m
                    PriceBar(t_1600, 505.0, 510.0, 510.5, 504.5),  # +2.0% at EOD
                ]
            return []

    updated = run_eod_evaluation(db_path=db_path, market_data=MockBarsAdapter(), limit=10, force_all=True)
    assert len(updated) == 1
    assert updated[0]["actual_change_pct"] == 5.0
    assert updated[0]["spy_return_pct"] == 2.0
    assert updated[0]["excess_return_pct"] == 3.0
    assert updated[0]["prediction_outcome"] == "ACCURATE"
    assert updated[0]["baseline_up_outcome"] == "ACCURATE"

    with sqlite3.connect(db_path) as conn:
        eval_rows = conn.execute(
            "SELECT window_label, return_pct, spy_return_pct, excess_return_pct, outcome, baseline_up_outcome FROM signal_evaluations ORDER BY window_label"
        ).fetchall()
    assert len(eval_rows) == 2
    assert eval_rows[0] == ("60m", 3.0, 1.0, 2.0, "ACCURATE", "ACCURATE")
    assert eval_rows[1] == ("eod", 5.0, 2.0, 3.0, "ACCURATE", "ACCURATE")


def test_discord_webhook_real_time_signal_and_eod_scorecard():
    sent_payloads: list[dict] = []

    def handler(req: httpx.Request) -> httpx.Response:
        sent_payloads.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    notifier = DiscordWebhookAdapter(
        webhook_url="https://discord.com/api/webhooks/123/abc",
        http_client=client,
    )
    assert isinstance(notifier, NotificationPort)

    article = article_pb2.Article(
        id="art-disc-1",
        title="NVIDIA Announces Record Q4 Revenue Guidance",
        source="CNBC",
        url="https://cnbc.com/nvda-q4",
    )

    neutral_sig = MarketSignalSchema(
        companies=["NVIDIA Corporation"],
        tickers=["NVDA"],
        sectors=["Semiconductors"],
        index_identifiers=["SOX"],
        sentiment=SentimentEnum.NEUTRAL,
        sentiment_score=0.0,
        confidence=0.80,
        reasoning="Routine filing.",
    )
    assert notifier.notify_signal(article, neutral_sig) is False
    assert len(sent_payloads) == 0

    bullish_sig = MarketSignalSchema(
        companies=["NVIDIA Corporation"],
        tickers=["NVDA"],
        sectors=["Semiconductors"],
        index_identifiers=["SOX", "NASDAQ-100"],
        sentiment=SentimentEnum.BULLISH,
        sentiment_score=0.92,
        confidence=0.96,
        reasoning="Hyperscaler AI GPU demand beat consensus.",
    )
    assert notifier.notify_signal(article, bullish_sig) is True
    assert len(sent_payloads) == 1
    assert "BULLISH" in sent_payloads[0]["embeds"][0]["title"]

    sample_eod_records = [
        {
            "id": 1,
            "title": "NVIDIA Announces Record Q4 Revenue Guidance",
            "sentiment": "BULLISH",
            "sentiment_score": 0.92,
            "evaluated_symbol": "NVDA",
            "price_open": 140.0,
            "eod_close_price": 148.4,
            "actual_change_pct": 6.0,
            "actual_direction": "UP",
            "prediction_outcome": "ACCURATE",
        },
        {
            "id": 2,
            "title": "Brookfield Expands Industrial Storage Portfolio",
            "sentiment": "BULLISH",
            "sentiment_score": 0.70,
            "evaluated_symbol": "BN",
            "price_open": 41.64,
            "eod_close_price": 40.97,
            "actual_change_pct": -1.61,
            "actual_direction": "DOWN",
            "prediction_outcome": "DIVERGENT",
        },
    ]
    assert notifier.notify_eod_summary(sample_eod_records) is True
    assert len(sent_payloads) == 2
    assert "Win Rate: 50.0% (1/2 Directional)" in sent_payloads[1]["embeds"][0]["title"]


def test_seconds_until_next_us_market_close_skips_weekends():
    fri_after_close = datetime.datetime(2026, 11, 13, 21, 30, 0, tzinfo=datetime.timezone.utc)
    wait_sec = seconds_until_next_us_market_close(now_utc=fri_after_close)
    assert 250000 <= wait_sec <= 265000
