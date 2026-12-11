"""Read the downloaded Yahoo OHLCV CSVs as pipeline-shaped rows.

The Kaggle dataset is `data/<class>/<interval>/<SYMBOL>.csv` with columns
Datetime, Open, High, Low, Close, Adj Close, Volume.
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path


def parse_timestamp(value: str) -> datetime:
    """Parse both `+0000` and ISO `+00:00` offsets as UTC."""
    value = value.strip()
    for fmt in ("%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S%z"):
        try:
            return datetime.strptime(value, fmt).astimezone(timezone.utc)
        except ValueError:
            pass
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def iter_rows(data_dir: str | Path, symbols=None, max_rows=None):
    """Yield equities.prices rows, cycling files when max_rows is not set."""
    directory = Path(data_dir)
    files = sorted(directory.glob("*.csv"))
    if not files:
        raise FileNotFoundError(f"no CSV files in {directory}")
    wanted = {symbol.upper() for symbol in symbols} if symbols else None

    emitted = 0
    while True:
        for path in files:
            symbol = path.stem.upper()
            if wanted and symbol not in wanted:
                continue
            with path.open(newline="") as handle:
                for record in csv.DictReader(handle):
                    try:
                        ts = parse_timestamp(record["Datetime"])
                        open_, high, low, close, volume = (
                            float(record["Open"]),
                            float(record["High"]),
                            float(record["Low"]),
                            float(record["Close"]),
                            float(record["Volume"]),
                        )
                    except (KeyError, TypeError, ValueError):
                        continue
                    yield {
                        "symbol": symbol,
                        "ts": ts.isoformat(),
                        "open": open_,
                        "high": high,
                        "low": low,
                        "close": close,
                        "volume": int(volume),
                    }
                    emitted += 1
                    if max_rows and emitted >= max_rows:
                        return
