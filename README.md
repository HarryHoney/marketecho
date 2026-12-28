# MarketEcho

An event-driven, polyglot (**Go + Python + Protobuf**) financial news ingestion and AI market-signal extraction pipeline designed to run at **\$0.00 cost** using free feeds, local CPU embeddings, and swappable LLM/cache/storage adapters (Hexagonal Architecture).

---

## Architecture

```text
[Yahoo Finance RSS / CNBC RSS / NewsData.io]
                    │
                    ▼  (Go goroutines, continuous time.Ticker, 10s HTTP timeout)
           ┌─────────────────┐
           │  news-fetcher   │◄──► [Redis Stack: L1 Dedup (24h TTL)]
           │   (Golang)      │     1. Exact SHA-256 (Title + URL)
           │  :2112/metrics  │     2. 64-bit SimHash (Hamming <= 3)
           └────────┬────────┘     *Marked seen ONLY after broker confirm*
                    │  Protobuf (Article) + W3C traceparent + Publisher Confirms
                    ▼
           ┌─────────────────┐
           │    RabbitMQ     │──(parse/inference fail)──► [marketecho.dlx]
           │ (Durable + Vol) │                                   │
           └────────┬────────┘                                   ▼
                    │  Prefetch=1                        [news_articles_dlq]
                    ▼
           ┌─────────────────┐
           │  news-consumer  │◄──► [Redis Stack: L2 Vector Cache (12h TTL)]
           │    (Python)     │     FastEmbed BAAI/bge-small-en-v1.5 (384-d)
           │  :8000/metrics  │     RediSearch HNSW (threshold: 0.92*)
           └────────┬────────┘
                    │  On cache miss: Constrained Decoding JSON Schema
                    ▼
        [Gemini 3 Flash / Local Ollama]  (auto-detected via GEMINI_API_KEY)
                    │
                    ▼
       [SQLite WAL (market_signals.db)]  ──► [Discord Alerts & EOD Scorecard]
       - UNIQUE(dedup_key) upsert            - Real-time BULLISH/BEARISH embeds
       - signal_evaluations (60m & EOD)      - Mon-Fri 16:15 ET evaluation vs SPY
```

*\*`L2_CACHE_SIMILARITY_THRESHOLD=0.92` is a configurable starting heuristic; it should be tuned on labeled headline pairs collected from live traffic.*

---

## Quickstart (One Command)

```bash
cp .env.example .env
# Edit .env with GEMINI_API_KEY (optional — falls back to local Ollama)
# and optional NEWSDATA_API_KEY / DISCORD_WEBHOOK_URL

docker compose up -d --build
```

Internal ports (`5672`, `15672`, `6379`, `2112`, `8000`) bind to `127.0.0.1` by default. Set `REDIS_PASSWORD` and pass `--requirepass` in `REDIS_ARGS` before exposing Redis beyond localhost.

### Inspect Extracted Signals & Run EOD Evaluation

```bash
# View latest 10 signals from SQLite
make signals N=10

# Evaluate signals on post-signal 5m bars (+60m & EOD) vs SPY & always-up baseline
make evaluate-eod N=20
```

### Run Tests

```bash
make test      # Go (-race) + Python unit tests
make test-e2e  # Integration test against local RabbitMQ & Redis
```

---

## Signal Scoring Methodology

Signals are evaluated strictly on **post-signal 5-minute intraday bars** starting at the first bar **at or after `processed_at_unix`** (preventing lookahead bias and weekend-vs-Friday scoring errors):

- **Windows:** `+60m` and `eod` (end of the entry bar's US/Eastern trading session).
- **Storage:** Dedicated `signal_evaluations` table (`UNIQUE(signal_id, symbol, window_label)`).
- **Baselines:** Every signal is compared against a naive **`always_up` baseline** and **`SPY` return over the exact same window** (`excess_return_pct`).

> **Note on Metrics:** Live production throughput, cache hit rates, LLM calls saved, and post-signal win rates are **not yet published** — they will be added after a 1–2 week run on Oracle Cloud Always Free (`VM.Standard.A1.Flex`, ARM64).

---

## Further Documentation

See [`ARCHITECTURE_CONTEXT.md`](ARCHITECTURE_CONTEXT.md) for the full Low-Level Design, Protobuf schema, Redis lifecycle, Discord setup, and Oracle Cloud deployment guide.
