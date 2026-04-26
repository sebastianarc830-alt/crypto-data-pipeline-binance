"""
AlertManager — Telegram notifications for anomalies and system events.
Uses requests + certifi for SSL-safe connections (works behind corporate proxies).
"""
import logging
import os
from dataclasses import dataclass
from typing import Optional
import certifi
import requests

logger = logging.getLogger(__name__)


class TelegramAlerter:
    """Send formatted alerts to a Telegram bot."""

    def __init__(
        self,
        token:   Optional[str] = None,
        chat_id: Optional[str] = None,
    ):
        self._token   = token   or os.environ.get("TELEGRAM_BOT_TOKEN", "")
        self._chat_id = chat_id or os.environ.get("TELEGRAM_CHAT_ID", "")
        self._base    = f"https://api.telegram.org/bot{self._token}"
        self._session = requests.Session()
        self._session.verify = certifi.where()
        self._enabled = bool(self._token and self._chat_id)

        if not self._enabled:
            logger.warning("Telegram not configured — alerts disabled")

    def send(self, text: str, parse_mode: str = "HTML") -> bool:
        if not self._enabled:
            return False
        try:
            r = self._session.post(
                f"{self._base}/sendMessage",
                data={
                    "chat_id":    self._chat_id,
                    "text":       text,
                    "parse_mode": parse_mode,
                },
                timeout=10,
            )
            if r.status_code == 200 and r.json().get("ok"):
                return True
            logger.warning(f"Telegram send failed: {r.text[:200]}")
            return False
        except Exception as e:
            logger.error(f"Telegram error: {e}")
            return False

    def send_anomaly(self, anomaly) -> bool:
        ICONS = {
            "volume":        "📊",
            "price_change":  "💰",
            "open_interest": "📈",
            "funding_rate":  "💸",
        }
        DIRECTION_ICONS = {"spike": "🔺", "drop": "🔻"}

        icon = ICONS.get(anomaly.metric, "⚠️")
        dir_icon = DIRECTION_ICONS.get(anomaly.direction, "")

        lines = [
            f"{icon} <b>[{anomaly.symbol}] {anomaly.metric.replace('_', ' ').title()} {anomaly.direction.upper()}</b> {dir_icon}",
            f"   Z-score: <code>{anomaly.zscore:+.1f}σ</code>  (threshold: {anomaly.threshold}σ)",
            f"   Value: <code>{anomaly.value:,.4f}</code>",
        ]
        for k, v in anomaly.context.items():
            lines.append(f"   {k}: <code>{v}</code>")

        return self.send("\n".join(lines))

    def send_system(self, event: str, details: str = "") -> bool:
        text = f"🤖 <b>Pipeline</b> {event}"
        if details:
            text += f"\n{details}"
        return self.send(text)
