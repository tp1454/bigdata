from datetime import date, timedelta

from equities.actions import OVERLAP_DAYS, history_kwargs


def test_first_poll_backfills_history():
    assert history_kwargs(None) == {"period": "10y", "actions": True}


def test_later_polls_use_a_short_overlap():
    last = date(2026, 11, 20)
    start = last - timedelta(days=OVERLAP_DAYS)
    assert history_kwargs(last) == {"start": start.isoformat(), "actions": True}
