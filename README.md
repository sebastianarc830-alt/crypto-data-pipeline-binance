# Crypto Data Pipeline — Binance + AWS

> Production data pipeline for **real-time and historical crypto market data**: Binance WebSocket → S3 (Parquet) + Athena + anomaly detection + Telegram alerts. Used as the data layer for a live algorithmic trading system.

[![Python](https://img.shields.io/badge/Python-3.11-blue)](https://python.org)
[![Binance API](https://img.shields.io/badge/Binance-API-yellow)](https://binance-docs.github.io/apidocs/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## What this does

```
Binance WebSocket          Processing              Storage & Analytics
(OHLCV, Order Book,   ──► Python Pipeline  ──►  S3 (Parquet, partitioned)
 Funding Rate,                  │                 Athena (SQL queries)
 Liquidations)                  ├──► Anomaly      CloudWatch metrics
                                │    Detection
                                └──► Telegram
                                     Alerts
```

**Data collected per symbol:**
- `klines` — OHLCV candles (1m, 5m, 1h, 4h, 1d)
- `depth` — Order book snapshots (top 20 levels)
- `fundingRate` — Perpetual futures funding rate
- `openInterest` — Aggregated open interest
- `liquidations` — Large liquidation events

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    INGESTION LAYER                          │
│  BinanceWebSocketClient  ←──────  WebSocket streams        │
│  BinanceRestClient       ←──────  REST polling (OI, FR)    │
└────────────────┬────────────────────────────────────────────┘
                 │
┌────────────────▼────────────────────────────────────────────┐
│                   PROCESSING LAYER                          │
│  DataNormalizer    — schema validation, type casting        │
│  AnomalyDetector   — Z-score on volume/price/OI            │
│  AlertManager      — Telegram notifications                 │
└────────────────┬────────────────────────────────────────────┘
                 │
┌────────────────▼────────────────────────────────────────────┐
│                    STORAGE LAYER                            │
│  S3Writer      — buffered Parquet, partitioned by symbol/date│
│  AthenaManager — table creation, partition repair, queries  │
└─────────────────────────────────────────────────────────────┘
```

---

## Features

- ✅ **Multi-symbol** — Configurable list (ETH, BTC, SOL, any Binance future)
- ✅ **Resilient WebSocket** — Auto-reconnect with exponential backoff
- ✅ **Anomaly detection** — Z-score alerts on volume spikes, price jumps, OI changes
- ✅ **Telegram alerts** — Real-time notifications for anomalies and system events
- ✅ **Parquet/S3** — Columnar storage, partitioned by symbol + date, Athena-ready
- ✅ **SSL-safe** — Uses `certifi` for TLS verification (corporate proxy compatible)
- ✅ **Backfill** — Historical OHLCV fetch up to Binance API limits (1500 candles)

---

## Quick Start

```bash
git clone https://github.com/sebastianarc830-alt/crypto-data-pipeline-binance.git
cd crypto-data-pipeline-binance
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Configure credentials
cp .env.example .env
# Edit .env: BINANCE_API_KEY, BINANCE_API_SECRET, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

# Run live pipeline
python src/pipeline.py --symbols ETHUSDT,BTCUSDT --mode live

# Backfill historical data
python src/pipeline.py --symbols ETHUSDT --mode backfill --days 30

# Run anomaly detector only (no WebSocket)
python src/anomaly_detector.py --symbols ETHUSDT,BTCUSDT
```

---

## Sample Alerts

```
⚠️ [ETHUSDT] Volume spike detected
   Volume: 42,150 (Z-score: 4.2σ)
   Price: $3,284.50 (+1.8% in 5min)
   OI change: +8.3%

🔴 [BTCUSDT] Large liquidation
   Side: LONG  Size: $2.4M
   Price: $67,420
```

---

## Repository Structure

```
crypto-data-pipeline-binance/
├── src/
│   ├── pipeline.py           # Main orchestrator
│   ├── binance_client.py     # WebSocket + REST client
│   ├── storage.py            # S3 Parquet writer + Athena manager
│   ├── anomaly_detector.py   # Z-score anomaly detection
│   └── alerts.py             # Telegram alert sender
├── infrastructure/
│   └── athena_tables.sql     # DDL for Athena tables
├── tests/
│   └── test_anomaly_detector.py
├── .env.example
└── requirements.txt
```

---

## Tech Stack

`Python 3.11` · `websockets` · `boto3` · `pandas` · `pyarrow` · `requests` · `certifi`

---

## License

MIT © Jhoan Arciniegas
