"""
pipeline.py — Main orchestrator for the Binance crypto data pipeline.

Usage:
    python src/pipeline.py --symbols ETHUSDT,BTCUSDT --mode live
    python src/pipeline.py --symbols ETHUSDT --mode backfill --days 30
"""
import argparse
import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

# Load .env if present
_env = Path(__file__).parent.parent / ".env"
if _env.exists():
    for line in _env.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

from binance_client import BinanceWebSocketClient, BinanceRestClient
from storage import S3ParquetWriter
from anomaly_detector import AnomalyDetector
from alerts import TelegramAlerter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)


class CryptoPipeline:
    def __init__(self, symbols: list[str], bucket: str, dry_run: bool = False):
        self._symbols  = symbols
        self._dry_run  = dry_run
        self._ws       = BinanceWebSocketClient(symbols, streams=["kline_1m", "depth20@100ms"])
        self._rest     = BinanceRestClient(
            api_key=os.environ.get("BINANCE_API_KEY", ""),
            api_secret=os.environ.get("BINANCE_API_SECRET", ""),
        )
        self._writer   = S3ParquetWriter(bucket, flush_records=500, flush_seconds=30.0)
        self._detector = AnomalyDetector()
        self._alerter  = TelegramAlerter()
        self._running  = True
        self._prev_oi: dict[str, float] = {}

    async def run_live(self) -> None:
        self._alerter.send_system("started", f"Monitoring: {', '.join(self._symbols)}")
        logger.info(f"Starting live pipeline for {self._symbols}")

        async for msg in self._ws.stream():
            if not self._running:
                break
            try:
                self._process_message(msg)
            except Exception as e:
                logger.error(f"Message processing error: {e}")

        self._writer.flush_all()
        self._alerter.send_system("stopped")

    def _process_message(self, msg: dict) -> None:
        stream = msg.get("e", "")

        if stream == "kline":
            k = msg.get("k", {})
            symbol = k.get("s", "")
            if not k.get("x"):   # only closed candles
                return

            record = {
                "symbol":       symbol,
                "open_time":    k.get("t"),
                "open":         float(k.get("o", 0)),
                "high":         float(k.get("h", 0)),
                "low":          float(k.get("l", 0)),
                "close":        float(k.get("c", 0)),
                "volume":       float(k.get("v", 0)),
                "close_time":   k.get("T"),
                "num_trades":   int(k.get("n", 0)),
                "interval":     k.get("i"),
            }

            if not self._dry_run:
                self._writer.write("klines", symbol, record)

            anomalies = self._detector.check_kline(symbol, record)
            for a in anomalies:
                logger.warning(f"ANOMALY {symbol} {a.metric} z={a.zscore}")
                self._alerter.send_anomaly(a)

        elif stream == "depthUpdate":
            symbol = msg.get("s", "")
            record = {
                "symbol": symbol,
                "ts":     msg.get("T"),
                "bids":   str(msg.get("b", [])[:5]),   # top 5 bids
                "asks":   str(msg.get("a", [])[:5]),   # top 5 asks
            }
            if not self._dry_run:
                self._writer.write("orderbook", symbol, record)

    def run_backfill(self, days: int = 30) -> None:
        """Fetch historical OHLCV for all symbols and write to S3."""
        from math import ceil
        CANDLES_PER_DAY = {"1m": 1440, "5m": 288, "1h": 24}
        intervals = ["1m", "1h"]

        for symbol in self._symbols:
            for interval in intervals:
                per_day  = CANDLES_PER_DAY.get(interval, 24)
                total    = days * per_day
                fetches  = ceil(total / 1500)
                logger.info(f"Backfilling {symbol} {interval}: {total} candles ({fetches} requests)")

                for i in range(fetches):
                    try:
                        candles = self._rest.get_klines(symbol, interval, limit=1500)
                        for c in candles:
                            if not self._dry_run:
                                self._writer.write(f"klines_{interval}", symbol, c)
                        logger.info(f"  [{symbol}/{interval}] batch {i+1}/{fetches}: {len(candles)} candles")
                    except Exception as e:
                        logger.error(f"Backfill error {symbol}/{interval} batch {i}: {e}")

        self._writer.flush_all()
        logger.info("Backfill complete")

    def stop(self) -> None:
        self._running = False


def main() -> None:
    parser = argparse.ArgumentParser(description="Crypto data pipeline")
    parser.add_argument("--symbols", default="ETHUSDT,BTCUSDT",
                        help="Comma-separated symbol list")
    parser.add_argument("--mode",    choices=["live", "backfill"], default="live")
    parser.add_argument("--days",    type=int, default=30,
                        help="Days to backfill (backfill mode only)")
    parser.add_argument("--bucket",  default=os.environ.get("S3_BUCKET", "crypto-data-lake"))
    parser.add_argument("--dry-run", action="store_true",
                        help="Process data but don't write to S3")
    args = parser.parse_args()

    symbols  = [s.strip().upper() for s in args.symbols.split(",")]
    pipeline = CryptoPipeline(symbols, bucket=args.bucket, dry_run=args.dry_run)

    if args.mode == "live":
        signal.signal(signal.SIGINT,  lambda *_: pipeline.stop())
        signal.signal(signal.SIGTERM, lambda *_: pipeline.stop())
        asyncio.run(pipeline.run_live())
    else:
        pipeline.run_backfill(days=args.days)


if __name__ == "__main__":
    main()
