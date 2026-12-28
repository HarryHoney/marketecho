from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class PriceBar:
    """Single OHLC price bar (e.g., 5-minute intraday bar)."""

    timestamp_unix: int
    open_price: float
    close_price: float
    high_price: float
    low_price: float


@dataclass(frozen=True)
class WindowMove:
    """
    Measured price move strictly AFTER a signal was produced (`after_unix`),
    avoiding lookahead bias and weekend/pre-market scoring errors.
    """

    symbol: str
    window_label: str  # '60m' or 'eod'
    entry_time_unix: int
    entry_price: float
    exit_time_unix: int
    exit_price: float
    return_pct: float
    direction: str  # 'UP', 'DOWN', or 'FLAT'
    currency: str = "USD"


@dataclass(frozen=True)
class EODQuote:
    """Represents End-of-Day (or latest trading session) market price action for a symbol."""

    symbol: str
    open_price: float
    close_price: float
    high_price: float
    low_price: float
    previous_close: float
    change_pct: float
    direction: str  # 'UP', 'DOWN', or 'FLAT'
    trading_date: str
    currency: str = "USD"


@runtime_checkable
class MarketDataPort(Protocol):
    """Port interface for fetching free End-of-Day and intraday stock, ETF, and index data."""

    def get_eod_quote(self, symbol: str) -> EODQuote | None:
        """
        Fetches the latest trading day Open/Close/Change% quote for the given ticker or index symbol.
        Returns None if the symbol cannot be resolved.
        """
        ...

    def get_intraday_bars(self, symbol: str, interval: str = "5m", range_str: str = "5d") -> list[PriceBar]:
        """
        Fetches intraday OHLC bars ordered chronologically by timestamp_unix.
        """
        ...
