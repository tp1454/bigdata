"""Fetch window for corporate actions.

The first poll backfills history; later polls only re-read a short overlap so
the same dividends and splits are not republished every day.
"""

from datetime import date, timedelta

BACKFILL_PERIOD = "10y"
OVERLAP_DAYS = 14


def history_kwargs(last_fetch: date | None) -> dict:
    if last_fetch is None:
        return {"period": BACKFILL_PERIOD, "actions": True}
    start = (last_fetch - timedelta(days=OVERLAP_DAYS)).isoformat()
    return {"start": start, "actions": True}
