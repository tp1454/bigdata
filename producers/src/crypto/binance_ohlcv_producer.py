"""Publish Binance daily klines into the crypto OHLCV topic."""

import logging
import time

import requests

from .. import config
from ..base_producer import BaseProducer

log = logging.getLogger(__name__)

SYMBOLS = config.crypto_symbols()
INTERVAL = "1d"
INTERVAL_SECONDS = 3600  # daily bars; re-read recent history hourly
LIMIT = 5
BACKFILL_LIMIT = 90  # matches the table's 90-day TTL


class BinanceOHLCVProducer(BaseProducer):
    def __init__(self):
        super().__init__(config.TOPIC_CRYPTO_OHLCV)
        self._backfilled: set[str] = set()

    def _fetch_symbol(self, symbol):
        limit = LIMIT if symbol in self._backfilled else BACKFILL_LIMIT
        resp = requests.get(
            "https://api.binance.com/api/v3/klines",
            params={"symbol": symbol, "interval": INTERVAL, "limit": limit},
            timeout=15,
        )
        resp.raise_for_status()
        now_ms = int(time.time() * 1000)
        for kline in resp.json():
            # Skip the in-progress bar: its close and volume still move.
            if kline[6] >= now_ms:
                continue
            self.publish(symbol, {
                "symbol": symbol,
                "interval": INTERVAL,
                "timestamp": kline[0],
                "open": float(kline[1]),
                "high": float(kline[2]),
                "low": float(kline[3]),
                "close": float(kline[4]),
                "volume": float(kline[5]),
                "source": "binance",
            })
        self._backfilled.add(symbol)

    def run(self):
        while True:
            for symbol in SYMBOLS:
                try:
                    self._fetch_symbol(symbol)
                except Exception as e:
                    log.error("Binance klines failed for %s: %s", symbol, e)
            self.flush()
            time.sleep(INTERVAL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    BinanceOHLCVProducer().run()
