"""Publish dividends and splits into the corporate actions topic."""

import logging
from datetime import date

import yfinance as yf

from .. import config
from ..base_producer import BaseProducer
from .actions import history_kwargs

log = logging.getLogger(__name__)

SYMBOLS = config.equity_symbols()
INTERVAL_SECONDS = 86400  # daily


class CorporateActionsProducer(BaseProducer):
    def __init__(self):
        super().__init__(config.TOPIC_ACTIONS)
        self._last_fetch: dict[str, date] = {}

    def _history(self, symbol):
        return yf.Ticker(symbol).history(**history_kwargs(self._last_fetch.get(symbol)))

    def _fetch(self):
        for symbol in SYMBOLS:
            try:
                history = self._history(symbol)
                for ts, row in history.iterrows():
                    actions = (
                        ("dividend", row.get("Dividends", 0)),
                        ("split", row.get("Stock Splits", 0)),
                    )
                    for action, value in actions:
                        if value:
                            self.publish(symbol, {
                                "symbol": symbol,
                                "action": action,
                                "action_date": ts.date().isoformat(),
                                "value": float(value),
                                "source": "yahoo",
                            })
                self._last_fetch[symbol] = date.today()
            except Exception as e:
                log.error("Corporate actions fetch failed for %s: %s", symbol, e)
        return True

    def run(self):
        self.poll_forever(self._fetch, INTERVAL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    CorporateActionsProducer().run()
