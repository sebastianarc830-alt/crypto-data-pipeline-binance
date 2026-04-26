"""Tests for AnomalyDetector — Z-score logic and edge cases."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import pytest
from anomaly_detector import AnomalyDetector, RollingStats


def make_kline(symbol: str, volume: float, close: float = 100.0) -> dict:
    return {"symbol": symbol, "volume": volume, "open": 100.0, "close": close}


class TestRollingStats:
    def test_mean_converges(self):
        stats = RollingStats(window=100)
        for _ in range(100):
            stats.update(10.0)
        assert abs(stats.mean - 10.0) < 0.01

    def test_std_is_zero_for_constant(self):
        stats = RollingStats(window=50)
        for _ in range(50):
            stats.update(5.0)
        assert stats.std < 0.001

    def test_not_ready_below_30(self):
        stats = RollingStats()
        for _ in range(29):
            stats.update(1.0)
        assert not stats.ready

    def test_ready_at_30(self):
        stats = RollingStats()
        for _ in range(30):
            stats.update(1.0)
        assert stats.ready


class TestAnomalyDetector:
    def _warm_up(self, detector: AnomalyDetector, symbol: str, n: int = 50) -> None:
        """Feed normal data to build baseline."""
        for _ in range(n):
            detector.check_kline(symbol, make_kline(symbol, volume=1000.0))

    def test_no_anomaly_on_normal_volume(self):
        det = AnomalyDetector()
        self._warm_up(det, "ETHUSDT")
        result = det.check_kline("ETHUSDT", make_kline("ETHUSDT", volume=1050.0))
        assert result == []

    def test_volume_spike_detected(self):
        det = AnomalyDetector()
        self._warm_up(det, "ETHUSDT")
        # Volume 10x normal should trigger 3.5σ anomaly
        result = det.check_kline("ETHUSDT", make_kline("ETHUSDT", volume=10_000.0))
        assert any(a.metric == "volume" for a in result)

    def test_price_jump_detected(self):
        det = AnomalyDetector()
        self._warm_up(det, "BTCUSDT", n=60)
        # 5% price jump with normal volume
        kline = {"symbol": "BTCUSDT", "volume": 1000.0, "open": 100.0, "close": 105.0}
        result = det.check_kline("BTCUSDT", kline)
        assert any(a.metric == "price_change" for a in result)

    def test_funding_rate_extreme_long(self):
        det = AnomalyDetector()
        result = det.check_funding_rate("ETHUSDT", rate=0.002)   # 0.2% — extreme
        assert result is not None
        assert result.metric == "funding_rate"

    def test_funding_rate_normal(self):
        det = AnomalyDetector()
        result = det.check_funding_rate("ETHUSDT", rate=0.00005)  # 0.005% — normal
        assert result is None

    def test_anomaly_has_symbol(self):
        det = AnomalyDetector()
        self._warm_up(det, "SUIUSDT")
        result = det.check_kline("SUIUSDT", make_kline("SUIUSDT", volume=50_000.0))
        for a in result:
            assert a.symbol == "SUIUSDT"

    def test_zscore_sign(self):
        det = AnomalyDetector()
        self._warm_up(det, "WLDUSDT")
        result = det.check_kline("WLDUSDT", make_kline("WLDUSDT", volume=50_000.0))
        volume_anomalies = [a for a in result if a.metric == "volume"]
        if volume_anomalies:
            assert volume_anomalies[0].zscore > 0   # spike → positive
