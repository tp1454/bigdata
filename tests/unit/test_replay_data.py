from datetime import timezone

from replay_data import iter_rows, parse_timestamp


def test_parses_compact_and_iso_offsets():
    compact = parse_timestamp("2026-07-21T13:30:00+0000")
    iso = parse_timestamp("2026-07-21T13:30:00+00:00")
    assert compact == iso
    assert compact.tzinfo == timezone.utc


def test_iter_rows_reads_yahoo_csv(tmp_path):
    path = tmp_path / "AAPL.csv"
    path.write_text(
        "Datetime,Open,High,Low,Close,Adj Close,Volume\n"
        "2026-07-21T13:30:00+0000,1.0,1.2,0.9,1.1,1.1,100\n"
        "2026-07-21T13:31:00+0000,1.1,1.3,1.0,1.2,1.2,200\n"
    )
    rows = list(iter_rows(tmp_path, max_rows=2))
    assert rows[0]["symbol"] == "AAPL"
    assert rows[0]["ts"] == "2026-07-21T13:30:00+00:00"
    assert rows[0]["close"] == 1.1
    assert rows[0]["volume"] == 100
