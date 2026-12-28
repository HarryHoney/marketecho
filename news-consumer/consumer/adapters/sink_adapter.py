from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
from pathlib import Path
from typing import Sequence

import schema.article_pb2 as article_pb2
from consumer.domain.models import MarketSignalSchema


def compute_dedup_key(article: article_pb2.Article) -> str:
    """
    Computes a deterministic SHA-256 fingerprint from normalized Title + URL.
    Matches Go's dedup.ComputeSHA256Key(title, url) so broker redeliveries and
    cross-source identical articles are blocked at the SQLite layer as well.
    """
    norm_title = (article.title or "").strip().lower()
    norm_url = (article.url or "").strip().lower()
    if norm_title or norm_url:
        payload = f"{norm_title}|{norm_url}"
    else:
        norm_source = (article.source or "").strip().lower()
        norm_id = (article.id or "").strip().lower()
        payload = f"{norm_source}|{norm_id}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class JSONLSinkAdapter:
    """Appends validated MarketSignal records as newline-delimited JSON objects."""

    def __init__(self, file_path: str | Path = "data/market_signals.jsonl") -> None:
        self.file_path = Path(file_path)
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._seen_keys: set[str] = set()

    def save(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> article_pb2.MarketSignal:
        pb_signal, _ = self.save_idempotent(article, signal, semantic_cache_hit)
        return pb_signal

    def save_idempotent(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> tuple[article_pb2.MarketSignal, bool]:
        pb_signal = signal.to_protobuf(
            article_id=article.id,
            semantic_cache_hit=semantic_cache_hit,
        )
        dedup_key = compute_dedup_key(article)
        with self._lock:
            if dedup_key in self._seen_keys:
                return pb_signal, False
            self._seen_keys.add(dedup_key)

            record = {
                "dedup_key": dedup_key,
                "article_id": pb_signal.article_id,
                "title": article.title,
                "source": article.source,
                "url": article.url,
                "trace_id": article.trace_id,
                "published_at_unix": article.published_at_unix,
                "company_name": signal.display_company_or_scope(),
                "companies": list(pb_signal.companies),
                "sectors": list(pb_signal.sectors),
                "sector": ", ".join(pb_signal.sectors),
                "tickers": list(pb_signal.tickers),
                "index_identifier": ", ".join(pb_signal.index_identifiers),
                "index_identifiers": list(pb_signal.index_identifiers),
                "sentiment": signal.sentiment.value,
                "sentiment_score": pb_signal.sentiment_score,
                "confidence": pb_signal.confidence,
                "reasoning": pb_signal.reasoning,
                "semantic_cache_hit": pb_signal.semantic_cache_hit,
                "processed_at_unix": pb_signal.processed_at_unix,
            }
            with self.file_path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
        return pb_signal, True


class SQLiteSinkAdapter:
    """
    Persists validated MarketSignal records into a local SQLite database.
    Uses WAL mode for safe concurrent reads/writes and enforces a UNIQUE index
    on `dedup_key` so redelivered messages never create duplicate rows or alerts.
    """

    def __init__(self, db_path: str | Path = "data/market_signals.db") -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS market_signals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    dedup_key TEXT,
                    article_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    source TEXT,
                    url TEXT,
                    trace_id TEXT,
                    published_at_unix INTEGER,
                    company_name TEXT DEFAULT '',
                    companies_json TEXT DEFAULT '[]',
                    sector TEXT DEFAULT '',
                    sectors_json TEXT DEFAULT '[]',
                    tickers_json TEXT NOT NULL,
                    index_identifier TEXT DEFAULT '',
                    index_identifiers_json TEXT DEFAULT '[]',
                    sentiment TEXT NOT NULL,
                    sentiment_score REAL NOT NULL,
                    confidence REAL NOT NULL,
                    reasoning TEXT,
                    semantic_cache_hit INTEGER NOT NULL,
                    processed_at_unix INTEGER NOT NULL,
                    evaluated_symbol TEXT DEFAULT '',
                    price_open REAL DEFAULT 0.0,
                    eod_close_price REAL DEFAULT 0.0,
                    actual_change_pct REAL DEFAULT 0.0,
                    actual_direction TEXT DEFAULT '',
                    prediction_outcome TEXT DEFAULT '',
                    performance_summary TEXT DEFAULT '',
                    evaluated_at_unix INTEGER DEFAULT 0
                )
                """
            )

            # Auto-migrate existing SQLite tables without dropping data
            existing_cols = {
                row[1]
                for row in conn.execute("PRAGMA table_info(market_signals)").fetchall()
            }
            migrations = [
                ("dedup_key", "TEXT"),
                ("company_name", "TEXT DEFAULT ''"),
                ("companies_json", "TEXT DEFAULT '[]'"),
                ("sector", "TEXT DEFAULT ''"),
                ("sectors_json", "TEXT DEFAULT '[]'"),
                ("index_identifier", "TEXT DEFAULT ''"),
                ("index_identifiers_json", "TEXT DEFAULT '[]'"),
                ("evaluated_symbol", "TEXT DEFAULT ''"),
                ("price_open", "REAL DEFAULT 0.0"),
                ("eod_close_price", "REAL DEFAULT 0.0"),
                ("actual_change_pct", "REAL DEFAULT 0.0"),
                ("actual_direction", "TEXT DEFAULT ''"),
                ("prediction_outcome", "TEXT DEFAULT ''"),
                ("performance_summary", "TEXT DEFAULT ''"),
                ("evaluated_at_unix", "INTEGER DEFAULT 0"),
            ]
            for col_name, col_def in migrations:
                if col_name not in existing_cols:
                    conn.execute(
                        f"ALTER TABLE market_signals ADD COLUMN {col_name} {col_def}"
                    )

            # Backfill dedup_key for any legacy rows that have NULL dedup_key
            null_rows = conn.execute(
                "SELECT id, title, url, source, article_id FROM market_signals WHERE dedup_key IS NULL OR dedup_key = ''"
            ).fetchall()
            for row_id, title, url, source, art_id in null_rows:
                norm_title = (title or "").strip().lower()
                norm_url = (url or "").strip().lower()
                if norm_title or norm_url:
                    raw = f"{norm_title}|{norm_url}"
                else:
                    raw = f"{(source or '').strip().lower()}|{(art_id or '').strip().lower()}"
                key = hashlib.sha256(raw.encode("utf-8")).hexdigest()
                conn.execute(
                    "UPDATE market_signals SET dedup_key = ? WHERE id = ?",
                    (key, row_id),
                )

            # Deduplicate any pre-existing duplicate rows before adding the UNIQUE index
            conn.execute(
                """
                DELETE FROM market_signals
                WHERE id NOT IN (
                    SELECT MIN(id) FROM market_signals GROUP BY dedup_key
                )
                """
            )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_market_signals_dedup_key ON market_signals (dedup_key)"
            )

            # Phase 5 v2: Dedicated signal_evaluations table (one row per signal, symbol, window)
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS signal_evaluations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    signal_id INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    window_label TEXT NOT NULL,
                    entry_time_unix INTEGER NOT NULL,
                    entry_price REAL NOT NULL,
                    exit_time_unix INTEGER NOT NULL,
                    exit_price REAL NOT NULL,
                    return_pct REAL NOT NULL,
                    spy_return_pct REAL,
                    excess_return_pct REAL,
                    actual_direction TEXT NOT NULL,
                    sentiment TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    baseline_up_outcome TEXT NOT NULL,
                    evaluated_at_unix INTEGER NOT NULL,
                    UNIQUE(signal_id, symbol, window_label),
                    FOREIGN KEY(signal_id) REFERENCES market_signals(id)
                )
                """
            )
            conn.commit()

    def save(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> article_pb2.MarketSignal:
        pb_signal, _ = self.save_idempotent(article, signal, semantic_cache_hit)
        return pb_signal

    def save_idempotent(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> tuple[article_pb2.MarketSignal, bool]:
        """
        Inserts the signal using ON CONFLICT(dedup_key) DO NOTHING.
        Returns (pb_signal, inserted) where `inserted` is False if a row with the
        same dedup_key already exists.
        """
        pb_signal = signal.to_protobuf(
            article_id=article.id,
            semantic_cache_hit=semantic_cache_hit,
        )
        dedup_key = compute_dedup_key(article)
        company_name_str = signal.display_company_or_scope()
        sector_str = ", ".join(pb_signal.sectors)
        index_identifier_str = ", ".join(pb_signal.index_identifiers)

        with self._lock:
            with self._connect() as conn:
                cursor = conn.execute(
                    """
                    INSERT INTO market_signals (
                        dedup_key, article_id, title, source, url, trace_id, published_at_unix,
                        company_name, companies_json, sector, sectors_json, tickers_json,
                        index_identifier, index_identifiers_json,
                        sentiment, sentiment_score, confidence, reasoning,
                        semantic_cache_hit, processed_at_unix
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dedup_key) DO NOTHING
                    """,
                    (
                        dedup_key,
                        pb_signal.article_id,
                        article.title,
                        article.source,
                        article.url,
                        article.trace_id,
                        article.published_at_unix,
                        company_name_str,
                        json.dumps(list(pb_signal.companies)),
                        sector_str,
                        json.dumps(list(pb_signal.sectors)),
                        json.dumps(list(pb_signal.tickers)),
                        index_identifier_str,
                        json.dumps(list(pb_signal.index_identifiers)),
                        signal.sentiment.value,
                        pb_signal.sentiment_score,
                        pb_signal.confidence,
                        pb_signal.reasoning,
                        1 if pb_signal.semantic_cache_hit else 0,
                        pb_signal.processed_at_unix,
                    ),
                )
                conn.commit()
                inserted = cursor.rowcount == 1
        return pb_signal, inserted


class CompositeSinkAdapter:
    """Fan-out SinkPort adapter that writes to multiple sinks (e.g., SQLite + JSONL)."""

    def __init__(self, sinks: Sequence[object]) -> None:
        if not sinks:
            raise ValueError("CompositeSinkAdapter requires at least one sink.")
        self.sinks = list(sinks)

    def save(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> article_pb2.MarketSignal:
        pb_signal, _ = self.save_idempotent(article, signal, semantic_cache_hit)
        return pb_signal

    def save_idempotent(
        self,
        article: article_pb2.Article,
        signal: MarketSignalSchema,
        semantic_cache_hit: bool = False,
    ) -> tuple[article_pb2.MarketSignal, bool]:
        result: article_pb2.MarketSignal | None = None
        any_inserted = False
        for sink in self.sinks:
            if hasattr(sink, "save_idempotent"):
                res, inserted = sink.save_idempotent(
                    article=article,
                    signal=signal,
                    semantic_cache_hit=semantic_cache_hit,
                )
                result = res
                any_inserted = any_inserted or inserted
            else:
                result = sink.save(
                    article=article,
                    signal=signal,
                    semantic_cache_hit=semantic_cache_hit,
                )
                any_inserted = True
        assert result is not None
        return result, any_inserted


def create_sink_from_env(data_dir: str | Path | None = None):
    """
    Factory that builds the configured SinkPort based on SINK_BACKEND:
    - 'sqlite' (default): SQLiteSinkAdapter only (compact binary relational DB)
    - 'jsonl': JSONLSinkAdapter
    - 'both': CompositeSinkAdapter([SQLiteSinkAdapter, JSONLSinkAdapter])
    """
    base_dir = Path(data_dir or os.environ.get("SINK_DATA_DIR", "data"))
    backend = os.environ.get("SINK_BACKEND", "sqlite").strip().lower()

    sqlite_path = base_dir / "market_signals.db"
    jsonl_path = base_dir / "market_signals.jsonl"

    if backend == "both":
        return CompositeSinkAdapter(
            [
                SQLiteSinkAdapter(db_path=sqlite_path),
                JSONLSinkAdapter(file_path=jsonl_path),
            ]
        )
    if backend == "jsonl":
        return JSONLSinkAdapter(file_path=jsonl_path)
    return SQLiteSinkAdapter(db_path=sqlite_path)
