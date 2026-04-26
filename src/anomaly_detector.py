"""
AnomalyDetector — Z-score based anomaly detection on crypto market data.
Detects: volume spikes, price jumps, open interest surges, funding rate extremes.
"""
import logging
from collections import deque
from dataclasses import dataclass
from typing import Optional
import math

logger = logging.getLogger(__name__)


@dataclass
class Anomaly:
    symbol:    str
    metric:    str
    value:     float
    zscore:    float
    threshold: float
    direction: str   # "spike" | "drop"
    context:   dict


class RollingStats:
    """Welford online algorithm for rolling mean + std (O(1) per update)."""

    def __init__(self, window: int = 200):
        self._window  = window
        self._data: deque[float] = deque(maxlen=window)
        self._mean    = 0.0
        self._m2      = 0.0
        self._count   = 0

    def update(self, value: float) -> None:
        if len(self._data) == self._window:
            old = self._data[0]
            old_mean = self._mean
            self._mean += (value - old) / self._window
            self._m2   += (value - old) * (value - self._mean + old - old_mean)
        else:
            self._count += 1
            delta        = value - self._mean
            self._mean  += delta / self._count
            self._m2    += delta * (value - self._mean)
        self._data.append(value)

    @property
    def mean(self) -> float:
        return self._mean

    @property
    def std(self) -> float:
        n = len(self._data)
        if n < 2:
            return 0.0
        return math.sqrt(self._m2 / (n - 1))

    @property
    def ready(self) -> bool:
        return len(self._data) >= 30   # minimum observations before alerting


class AnomalyDetector:
    """Detects anomalies across multiple symbols and metrics."""

    THRESHOLDS = {
        "volume":       3.5,   # 3.5σ volume spike
        "price_change": 3.0,   # 3.0σ price move
        "open_interest": 3.0,  # 3.0σ OI change
        "funding_rate": 2.5,   # 2.5σ funding extreme
    }

    def __init__(self, window: int = 200):
        # stats[symbol][metric] → RollingStats
        self._stats: dict[str, dict[str, RollingStats]] = {}

    def _get_stats(self, symbol: str, metric: str) -> RollingStats:
        if symbol not in self._stats:
            self._stats[symbol] = {}
        if metric not in self._stats[symbol]:
            self._stats[symbol][metric] = RollingStats()
        return self._stats[symbol][metric]

    def check_kline(self, symbol: str, kline: dict) -> list[Anomaly]:
        """Check a new 1m candle for anomalies."""
        anomalies = []
        volume     = float(kline.get("volume", 0))
        open_price = float(kline.get("open", 1))
        close      = float(kline.get("close", 1))
        price_change_pct = abs(close - open_price) / open_price * 100

        for metric, value in [("volume", volume), ("price_change", price_change_pct)]:
            stats = self._get_stats(symbol, metric)
            stats.update(value)

            if not stats.ready or stats.std == 0:
                continue

            zscore = (value - stats.mean) / stats.std
            threshold = self.THRESHOLDS[metric]

            if abs(zscore) >= threshold:
                direction = "spike" if zscore > 0 else "drop"
                anomalies.append(Anomaly(
                    symbol=symbol,
                    metric=metric,
                    value=value,
                    zscore=round(zscore, 2),
                    threshold=threshold,
                    direction=direction,
                    context={
                        "close":        close,
                        "open":         open_price,
                        "price_change": f"{price_change_pct:.2f}%",
                        "volume_mean":  round(stats.mean, 0),
                    },
                ))

        return anomalies

    def check_open_interest(self, symbol: str, oi: float, prev_oi: float) -> Optional[Anomaly]:
        """Check OI change for anomaly."""
        if prev_oi == 0:
            return None
        pct_change = (oi - prev_oi) / prev_oi * 100
        stats = self._get_stats(symbol, "open_interest")
        stats.update(pct_change)

        if not stats.ready or stats.std == 0:
            return None

        zscore = (pct_change - stats.mean) / stats.std
        if abs(zscore) >= self.THRESHOLDS["open_interest"]:
            return Anomaly(
                symbol=symbol,
                metric="open_interest",
                value=oi,
                zscore=round(zscore, 2),
                threshold=self.THRESHOLDS["open_interest"],
                direction="spike" if zscore > 0 else "drop",
                context={"oi_change_pct": f"{pct_change:.2f}%", "prev_oi": prev_oi},
            )
        return None

    def check_funding_rate(self, symbol: str, rate: float) -> Optional[Anomaly]:
        """Alert on extreme funding rates (>0.1% or <-0.05%)."""
        HARD_THRESHOLD_LONG  =  0.001   # 0.1%
        HARD_THRESHOLD_SHORT = -0.0005  # -0.05%

        stats = self._get_stats(symbol, "funding_rate")
        stats.update(rate)

        if rate >= HARD_THRESHOLD_LONG or rate <= HARD_THRESHOLD_SHORT:
            zscore = (rate - stats.mean) / stats.std if stats.std > 0 else 0
            return Anomaly(
                symbol=symbol,
                metric="funding_rate",
                value=rate,
                zscore=round(zscore, 2),
                threshold=self.THRESHOLDS["funding_rate"],
                direction="spike" if rate > 0 else "drop",
                context={"rate_pct": f"{rate * 100:.4f}%"},
            )
        return None
