#!/usr/bin/env python3
"""Generate the paper/report figures for this project.

Reads the running ClickHouse cluster over HTTP (credentials from .env) and
writes vector figures to docs/plots/. Every figure is reproducible from SQL;
the optional experiment figures read CSV files from docs/data/.

Usage:
    .venv/bin/python scripts/report_plots.py            # all available figures
    .venv/bin/python scripts/report_plots.py --only pipeline retention
    .venv/bin/python scripts/report_plots.py --list

Optional experiment CSVs (figures are skipped when the file is missing):
    docs/data/throughput.csv   rate,produced_per_s,stored_per_s
    docs/data/failure.csv      scenario,success_pct,p95_ms
    docs/experiments/data/e01_ingestion.csv, e02_flink.csv, e03_latency.csv,
    e04_ramp*.csv, e05_inserts.csv, e06_query_perf.csv, e10_dedup.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import time
import base64
import urllib.request
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
PLOTS = ROOT / "docs" / "plots"
DATA = ROOT / "docs" / "data"
EXP_DATA = ROOT / "docs" / "experiments" / "data"

BLUE = "#0072B2"
ORANGE = "#E69F00"
GREEN = "#009E73"
VERMILLION = "#D55E00"
GREY = "#7A7A7A"

plt.rcParams.update(
    {
        "font.family": "serif",
        "font.serif": ["DejaVu Serif"],
        "font.size": 9,
        "axes.titlesize": 10,
        "axes.labelsize": 9,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.dpi": 150,
        "savefig.bbox": "tight",
        "svg.fonttype": "none",
    }
)

# TTL DELETE intervals from init/clickhouse/*.sql, in days.
RETENTION = {
    "equities_prices": 90,
    "crypto_trades": 90,
    "crypto_market_data": 90,
    "forex_rates": 90,
    "crypto_ohlcv": 90,
    "options_metrics": 5 * 365,
    "macro_indicators": 10 * 365,
    "company_filings": 10 * 365,
    "corporate_actions": 10 * 365,
    "fundamentals": 10 * 365,
    "insider_transactions": 10 * 365,
    "institutional_holdings": 10 * 365,
    "symbol_catalog": 30,
    "pipeline_errors": 30,
}

DUP_KEYS = {
    "equities_prices": ("ts", "symbol, ts"),
    "crypto_trades": ("timestamp", "source, symbol, trade_id"),
    "crypto_market_data": ("timestamp", "source, symbol, timestamp"),
    "forex_rates": ("timestamp", "source, pair, timestamp"),
    "macro_indicators": ("timestamp", "source, indicator, timestamp"),
    "crypto_ohlcv": ("timestamp", "source, symbol, interval, timestamp"),
    "corporate_actions": ("action_date", "symbol, action, action_date"),
    "company_filings": ("filing_date", "cik, accession_number"),
    "fundamentals": ("end_date", "symbol, statement, period, end_date, line_item"),
    "insider_transactions": (
        "transaction_date",
        "symbol, insider, transaction_date, shares",
    ),
    "options_metrics": ("timestamp", "symbol, expiry, timestamp"),
    "institutional_holdings": ("filing_date", "filer_cik, accession_number, cusip"),
    "symbol_catalog": ("ingested_at", "symbol"),
}


def load_env() -> dict[str, str]:
    env: dict[str, str] = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip("'\"")
    return env


ENV = load_env()
CH_USER = ENV.get("CLICKHOUSE_USER", "default")
CH_PASSWORD = ENV.get("CLICKHOUSE_PASSWORD")
CH_PORT = ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
CH_URL = f"http://localhost:{CH_PORT}/"


def _request(sql: str) -> urllib.request.Request:
    if not CH_PASSWORD:
        raise SystemExit("CLICKHOUSE_PASSWORD is missing from .env")
    token = base64.b64encode(f"{CH_USER}:{CH_PASSWORD}".encode()).decode()
    return urllib.request.Request(
        CH_URL,
        data=sql.encode(),
        headers={"Authorization": f"Basic {token}"},
    )


def ch_query(sql: str, timeout: int = 300) -> list[dict]:
    with urllib.request.urlopen(
        _request(sql + "\nFORMAT JSON"), timeout=timeout
    ) as response:
        return json.load(response)["data"]


def ch_timed(sql: str) -> float:
    started = time.perf_counter()
    with urllib.request.urlopen(_request(sql), timeout=300) as response:
        response.read()
    return (time.perf_counter() - started) * 1000


def save(fig, name: str) -> Path:
    PLOTS.mkdir(parents=True, exist_ok=True)
    for suffix in ("svg", "pdf", "png"):
        fig.savefig(PLOTS / f"{name}.{suffix}", dpi=300)
    plt.close(fig)
    print(f"wrote {PLOTS / (name + '.svg')}")
    return PLOTS / f"{name}.svg"


def total_rows() -> dict[str, int]:
    rows = ch_query(
        """SELECT replaceAll(table, '_local', '') AS dataset, sum(rows) AS rows
           FROM (
               SELECT DISTINCT table, partition, name, rows
               FROM clusterAllReplicas('analytics_cluster', system.parts)
               WHERE active AND database = 'analytics'
                 AND endsWith(table, '_local')
           )
           GROUP BY dataset
           ORDER BY rows DESC"""
    )
    return {row["dataset"]: int(row["rows"]) for row in rows}


def coverage() -> dict[str, int]:
    rows = ch_query(
        """SELECT 'equities_prices' AS dataset,
                  dateDiff('day', min(ts), max(ts)) AS days
           FROM analytics.equities_prices
           UNION ALL SELECT 'crypto_trades', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.crypto_trades
           UNION ALL SELECT 'crypto_market_data', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.crypto_market_data
           UNION ALL SELECT 'forex_rates', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.forex_rates
           UNION ALL SELECT 'crypto_ohlcv', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.crypto_ohlcv
           UNION ALL SELECT 'options_metrics', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.options_metrics
           UNION ALL SELECT 'macro_indicators', dateDiff('day', min(timestamp), max(timestamp))
           FROM analytics.macro_indicators
           UNION ALL SELECT 'company_filings', dateDiff('day', min(filing_date), max(filing_date))
           FROM analytics.company_filings
           UNION ALL SELECT 'corporate_actions', dateDiff('day', min(action_date), max(action_date))
           FROM analytics.corporate_actions
           UNION ALL SELECT 'fundamentals', dateDiff('day', min(end_date), max(end_date))
           FROM analytics.fundamentals
           UNION ALL SELECT 'insider_transactions', dateDiff('day', min(transaction_date), max(transaction_date))
           FROM analytics.insider_transactions
           UNION ALL SELECT 'institutional_holdings', dateDiff('day', min(filing_date), max(filing_date))
           FROM analytics.institutional_holdings
           UNION ALL SELECT 'symbol_catalog', dateDiff('day', min(ingested_at), max(ingested_at))
           FROM analytics.symbol_catalog
           UNION ALL SELECT 'pipeline_errors', dateDiff('day', min(ts), max(ts))
           FROM analytics.pipeline_errors"""
    )
    return {row["dataset"]: max(int(row["days"]), 0) for row in rows}


# --------------------------------------------------------------------------
# Figures
# --------------------------------------------------------------------------


def fig_pipeline() -> Path:
    fig, ax = plt.subplots(figsize=(12, 4.6))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 44)
    ax.axis("off")

    def box(x, y, w, h, title, lines, face, edge):
        ax.add_patch(
            FancyBboxPatch(
                (x, y),
                w,
                h,
                boxstyle="round,pad=0.3,rounding_size=1.2",
                linewidth=1.2,
                edgecolor=edge,
                facecolor=face,
            )
        )
        ax.text(x + w / 2, y + h - 1.8, title, ha="center", va="top",
                fontsize=9, fontweight="bold", color="#222222")
        if lines:
            ax.text(x + w / 2, y + h - 4.6, "\n".join(lines), ha="center",
                    va="top", fontsize=7.2, color="#333333", linespacing=1.45)

    def arrow(x1, y1, x2, y2, label=None, dashed=False):
        ax.add_patch(
            FancyArrowPatch(
                (x1, y1),
                (x2, y2),
                arrowstyle="-|>",
                mutation_scale=12,
                linewidth=1.2,
                color="#4D4D4D",
                linestyle="--" if dashed else "-",
            )
        )
        if label:
            ax.text((x1 + x2) / 2, y1 + 1.2, label, ha="center", va="bottom",
                    fontsize=6.8, color="#4D4D4D")

    box(1, 9, 17, 29, "Producers", [
        "Yahoo Finance (equities)",
        "Binance (trades, klines)",
        "CoinGecko (market data)",
        "SEC EDGAR / 13F",
        "BLS + US Treasury",
        "Yahoo futures (commodities)",
    ], "#E8F1FA", BLUE)
    box(21, 9, 15, 29, "Kafka", [
        "3 brokers, RF = 3",
        "13 topics",
        "3 partitions",
        "compact + 30d retention",
        "loadgen harness",
    ], "#FDF2E0", ORANGE)
    box(39, 9, 15, 29, "Flink", [
        "4 topic groups",
        "equities · crypto",
        "fundamentals · macro",
        "checkpointing",
        "at-least-once sink",
    ], "#E6F5EF", GREEN)
    box(57, 9, 24, 29, "ClickHouse analytics_cluster", [], "#EFEAF7", "#6A4C93")
    ax.text(69, 34.8, "2 shards × 2 replicas · Keeper", ha="center", va="top",
            fontsize=7.2, color="#333333")
    box(59, 20, 20, 12, "Hot: ReplicatedMergeTree", [
        "shard 1: by symbol",
        "shard 2: by trade_id",
        "FINAL dedupes on read",
    ], "#DCD3F0", "#6A4C93")
    box(59, 10, 20, 8.5, "Cold: S3Proxy tier", [
        "TTL moves older parts",
        "90d hot → 10y reference",
    ], "#F4F1FB", "#6A4C93")
    arrow(69, 20, 69, 18.7, dashed=True)

    box(85, 9, 14, 29, "Query layer", [
        "Grafana dashboards",
        "REST API /api/*",
        "Alpha Vantage /query",
        "MCP (52 tools)",
        "Distributed + FINAL reads",
    ], "#F2F2F2", GREY)

    arrow(18.6, 23.5, 20.7, 23.5)
    arrow(36.6, 23.5, 38.7, 23.5)
    arrow(54.6, 23.5, 56.7, 23.5)
    arrow(81.6, 23.5, 84.7, 23.5)

    ax.text(50, 3.2,
            "Producers → Kafka → Flink (at-least-once sink) → ClickHouse (2×2, tiered) → dashboards, REST, Alpha Vantage, MCP",
            ha="center", va="center", fontsize=8, style="italic", color="#444444")
    return save(fig, "fig01_pipeline_architecture")


def fig_retention() -> Path:
    days = coverage()
    items = sorted(days.items(), key=lambda kv: kv[1])
    names = [name for name, _ in items]
    values = [max(value, 0.8) for _, value in items]
    policies = [RETENTION.get(name, 0) for name in names]

    fig, ax = plt.subplots(figsize=(7.0, 4.8))
    y = range(len(names))
    ax.barh(list(y), values, color=BLUE, height=0.6, label="days stored")
    ax.scatter(policies, list(y), marker="|", s=90, color=VERMILLION,
               label="TTL policy")
    ax.set_xscale("log")
    ax.set_yticks(list(y))
    ax.set_yticklabels(names, fontsize=7.5)
    ax.set_xlabel("days covered (log scale)")
    ax.set_title("Retention and history coverage per table")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=2,
              frameon=False, fontsize=8)
    for index, (value, policy) in enumerate(zip(values, policies)):
        ax.text(1.02, index, f"{day_label(value)} / {day_label(policy)}",
                transform=ax.get_yaxis_transform(), va="center", ha="left",
                fontsize=6.8, color="#333333", clip_on=False)
    ax.set_xlim(0.35, max(max(values), max(policies)) * 3.2)
    return save(fig, "fig02_retention_coverage")


def day_label(days: float) -> str:
    if days >= 720:
        return f"{days / 365:.0f}y"
    if days >= 60:
        return f"{days / 30:.0f}mo"
    return f"{days:.0f}d"


def fig_storage() -> Path:
    rows = ch_query(
        """SELECT replaceAll(table, '_local', '') AS dataset, disk_name,
                  sum(bytes_on_disk) AS compressed,
                  sum(data_uncompressed_bytes) AS uncompressed
           FROM (
               SELECT DISTINCT table, partition, name, disk_name,
                               bytes_on_disk, data_uncompressed_bytes
               FROM clusterAllReplicas('analytics_cluster', system.parts)
               WHERE active AND database = 'analytics'
                 AND endsWith(table, '_local')
           )
           GROUP BY dataset, disk_name
           ORDER BY compressed DESC"""
    )
    hot: dict[str, float] = {}
    cold: dict[str, float] = {}
    raw: dict[str, float] = {}
    packed: dict[str, float] = {}
    for row in rows:
        name = row["dataset"]
        compressed = float(row["compressed"])
        packed[name] = packed.get(name, 0.0) + compressed
        raw[name] = raw.get(name, 0.0) + float(row["uncompressed"])
        size = compressed / 1024 / 1024
        if row["disk_name"] == "s3":
            cold[name] = cold.get(name, 0.0) + size
        else:
            hot[name] = hot.get(name, 0.0) + size

    names = sorted(raw, key=lambda n: hot.get(n, 0) + cold.get(n, 0))
    hot_values = [hot.get(n, 0) for n in names]
    cold_values = [cold.get(n, 0) for n in names]

    fig, ax = plt.subplots(figsize=(7.0, 4.4))
    y = range(len(names))
    height = 0.34
    def clean(values: list[float]) -> list[float]:
        return [value if value > 0 else float("nan") for value in values]

    ax.barh([i - height for i in y], clean(hot_values), height=height, color=BLUE,
            label="hot (local disk)")
    ax.barh([i for i in y], clean(cold_values), height=height, color=ORANGE,
            label="cold (S3 tier)")
    ax.set_xscale("log")
    ax.set_yticks(list(y))
    ax.set_yticklabels(names, fontsize=7.5)
    ax.set_xlabel("stored size (MiB, compressed, log scale)")
    ax.set_title("Storage footprint and tiering per table")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=2,
              frameon=False, fontsize=8)
    for index, name in enumerate(names):
        total = hot_values[index] + cold_values[index]
        ratio = raw.get(name, 0) / max(packed.get(name, 0), 1.0)
        ax.text(1.02, index, f"{size_label(total)} · {ratio:.1f}×",
                transform=ax.get_yaxis_transform(), va="center", ha="left",
                fontsize=6.8, color="#333333", clip_on=False)
    largest = max([h + c for h, c in zip(hot_values, cold_values)] + [0.01])
    ax.set_xlim(0.005, largest * 3.0)
    return save(fig, "fig03_storage_tiers")


def fig_duplicates() -> Path:
    parts = []
    for name, (column, key) in DUP_KEYS.items():
        parts.append(
            f"""SELECT '{name}' AS dataset,
                       if(count() = 0, 0,
                          round((count() - uniqExact({key})) / count() * 100, 2)) AS duplicate_pct
                FROM analytics.{name}
                WHERE {column} >= now() - INTERVAL 7 DAY"""
        )
    rows = ch_query("\nUNION ALL ".join(parts) + "\nORDER BY duplicate_pct DESC")
    rows = [row for row in rows if float(row["duplicate_pct"]) > 0]
    if not rows:
        print("skip fig04: no duplicates in the last 7 days")
        return PLOTS / "fig04_duplicate_rate.svg"

    rows = sorted(rows, key=lambda row: float(row["duplicate_pct"]))
    names = [row["dataset"] for row in rows]
    values = [float(row["duplicate_pct"]) for row in rows]

    fig, ax = plt.subplots(figsize=(7.0, 4.0))
    ax.barh(names, values, color=VERMILLION, height=0.6)
    ax.set_xlabel("duplicate rows (% of the 7-day window)")
    ax.set_title("At-least-once delivery leaves duplicate rows before merge")
    ax.tick_params(axis="y", labelsize=7.5)
    for index, value in enumerate(values):
        ax.text(value + max(values) * 0.01, index, f"{value:.2f}%", va="center",
                fontsize=7)
    ax.set_xlim(0, max(values) * 1.18)
    return save(fig, "fig04_duplicate_rate")


def fig_dedupe_cost() -> Path:
    cases = [
        ("equities_prices", "ts", "symbol = 'AAPL'"),
        ("crypto_trades", "timestamp", "symbol = 'BTCUSDT'"),
    ]
    results: list[dict] = []
    for table, column, where in cases:
        base = (
            f"SELECT {column}, * FROM analytics.{table} "
            f"WHERE {where} AND {column} >= now() - INTERVAL 1 DAY "
            f"ORDER BY {column} DESC LIMIT 500 FORMAT JSON"
        )
        queries = {
            "raw": base.replace(" LIMIT 500", " LIMIT 500"),
            "FINAL": base.replace(f"FROM analytics.{table}", f"FROM analytics.{table} FINAL"),
        }
        timings: dict[str, list[float]] = {"raw": [], "FINAL": []}
        for _ in range(7):
            for mode in ("raw", "FINAL"):
                timings[mode].append(ch_timed(queries[mode]))
        for mode in ("raw", "FINAL"):
            results.append(
                {
                    "table": table,
                    "mode": mode,
                    "median_ms": round(statistics.median(timings[mode]), 2),
                    "p95_ms": round(sorted(timings[mode])[int(len(timings[mode]) * 0.95) - 1], 2),
                }
            )

    DATA.mkdir(parents=True, exist_ok=True)
    path = DATA / "dedupe_timing.csv"
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["table", "mode", "median_ms", "p95_ms"])
        writer.writeheader()
        writer.writerows(results)

    tables = [table for table, _, _ in cases]
    width = 0.36
    x = range(len(tables))
    fig, ax = plt.subplots(figsize=(5.2, 3.3))
    for offset, mode, color, label in (
        (-width / 2, "raw", GREY, "raw scan"),
        (width / 2, "FINAL", BLUE, "FINAL (deduplicated)"),
    ):
        values = [next(r["median_ms"] for r in results if r["table"] == t and r["mode"] == mode)
                  for t in tables]
        ax.bar([i + offset for i in x], values, width=width, color=color, label=label)
    ax.set_xticks(list(x))
    ax.set_xticklabels(tables, fontsize=8.5)
    ax.set_ylabel("median latency (ms)")
    ax.set_title("Cost of deduplication on 500-row reads")
    ax.legend(frameon=False, fontsize=8)
    return save(fig, "fig05_dedupe_cost")


def size_label(mib: float) -> str:
    return f"{mib * 1024:.0f} KiB" if mib < 1 else f"{mib:.1f} MiB"


def fig_coverage_skew() -> Path:
    rows = total_rows()
    items = sorted(rows.items(), key=lambda kv: kv[1])
    names = [name for name, _ in items]
    values = [max(value, 1) for _, value in items]

    fig, ax = plt.subplots(figsize=(7.0, 4.0))
    ax.barh(names, values, color=BLUE, height=0.6)
    ax.set_xscale("log")
    ax.set_xlabel("rows stored (log scale)")
    ax.set_title("Data volume is highly skewed across tables")
    ax.tick_params(axis="y", labelsize=7.5)
    for index, value in enumerate(values):
        ax.text(value * 1.25, index, f"{value:,}", va="center", fontsize=6.8)
    ax.set_xlim(0.8, max(values) * 3.0)
    return save(fig, "fig06_coverage_skew")


def fig_gaps() -> Path:
    tables = [
        ("equities_prices", "ts"),
        ("crypto_trades", "timestamp"),
        ("crypto_market_data", "timestamp"),
        ("forex_rates", "timestamp"),
        ("options_metrics", "timestamp"),
    ]
    results = []
    for table, column in tables:
        rows = ch_query(
            f"""SELECT round(quantile(0.5)(gap), 1) AS p50,
                       round(quantile(0.95)(gap), 1) AS p95
                FROM (
                    SELECT dateDiff('second',
                                    lagInFrame(bucket, 1, bucket) OVER (ORDER BY bucket),
                                    bucket) AS gap
                    FROM (
                        SELECT toStartOfMinute({column}) AS bucket
                        FROM analytics.{table}
                        WHERE {column} >= now() - INTERVAL 1 DAY
                        GROUP BY bucket
                    )
                )
                WHERE gap > 0"""
        )
        if rows:
            results.append((table, float(rows[0]["p50"] or 0), float(rows[0]["p95"] or 0)))
    results = [row for row in results if row[1] > 0]
    if not results:
        print("skip fig07: no inter-arrival data")
        return PLOTS / "fig07_interarrival.svg"

    names = [row[0] for row in results]
    p50 = [row[1] for row in results]
    p95 = [row[2] for row in results]
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    y = range(len(names))
    height = 0.36
    ax.barh([i - height / 2 for i in y], p50, height=height, color=BLUE, label="p50")
    ax.barh([i + height / 2 for i in y], p95, height=height, color=ORANGE, label="p95")
    ax.set_xscale("log")
    ax.set_yticks(list(y))
    ax.set_yticklabels(names, fontsize=8)
    ax.set_xlabel("seconds between minute buckets (log scale)")
    ax.set_title("Source intermittency: gap between updates")
    ax.legend(frameon=False, fontsize=8)
    all_gaps = p50 + p95
    ax.set_xlim(min(all_gaps) * 0.6, max(all_gaps) * 2.2)
    return save(fig, "fig07_interarrival")


def fig_throughput() -> Path:
    path = DATA / "throughput.csv"
    if not path.exists():
        print(f"skip throughput: {path} not found (see module docstring)")
        return PLOTS / "fig08_throughput.svg"
    with path.open() as handle:
        rows = list(csv.DictReader(handle))
    offered = [float(row["rate"]) for row in rows]
    stored = [float(row["stored_per_s"]) for row in rows]

    fig, ax = plt.subplots(figsize=(5.2, 3.4))
    ax.plot(offered, offered, linestyle="--", color=GREY, linewidth=1, label="offered = stored")
    ax.plot(offered, stored, marker="o", color=BLUE, linewidth=1.6, label="measured")
    ax.set_xlabel("offered load (rows/s)")
    ax.set_ylabel("stored rows/s")
    ax.set_title("Throughput tracks offered load")
    ax.legend(frameon=False, fontsize=8)
    return save(fig, "fig08_throughput")


def _ramp_rows(name: str) -> list[dict]:
    path = DATA / name
    if not path.exists():
        return []
    with path.open() as handle:
        return [row for row in csv.DictReader(handle) if row.get("offered_rate")]


def _stored_ratio(row: dict) -> float:
    if row.get("stored_ratio"):
        return float(row["stored_ratio"])
    offered = float(row["offered_rate"])
    return float(row["stored_rate"]) / offered if offered else 0.0


def _sustainable(rows: list[dict]) -> float:
    best = 0.0
    for row in rows:
        rate = float(row["offered_rate"])
        if float(row["published_rate"]) >= 0.9 * rate and _stored_ratio(row) >= 0.99:
            best = rate
    return best


def fig_ramp() -> Path:
    rows = _ramp_rows("ramp_after.csv") or _ramp_rows("ramp.csv")
    if not rows:
        print("skip ramp: no ramp CSV (run: make ramp)")
        return PLOTS / "fig08_ramp_saturation.svg"
    offered = [float(row["offered_rate"]) for row in rows]
    published = [float(row["published_rate"]) for row in rows]
    stored = [float(row["stored_rate"]) for row in rows]
    ratios = [_stored_ratio(row) for row in rows]

    fig, (ax_top, ax_bottom) = plt.subplots(
        2, 1, figsize=(6.4, 5.0), sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1]},
    )
    ax_top.plot(offered, offered, linestyle="--", color=GREY, linewidth=1,
                label="offered")
    ax_top.plot(offered, published, marker="o", color=BLUE, linewidth=1.5,
                label="accepted by Kafka")
    ax_top.plot(offered, stored, marker="s", color=GREEN, linewidth=1.5,
                label="stored in ClickHouse")
    ax_top.set_ylabel("rows/s")
    ax_top.set_title("Ramp test with tuned sink")
    best = _sustainable(rows)
    if best:
        ax_top.axvline(
            best, color=ORANGE, linewidth=1, linestyle=":",
            label=f"verified ≤ {best:.0f} rows/s",
        )
    ax_top.legend(frameon=False, fontsize=8, loc="upper left")

    ax_bottom.plot(offered, ratios, marker="o", color=VERMILLION, linewidth=1.4)
    ax_bottom.axhline(0.99, color=GREY, linewidth=1, linestyle="--")
    ax_bottom.set_ylabel("stored / sent")
    ax_bottom.set_ylim(0, 1.05)
    ax_bottom.set_xlabel("offered rate (rows/s)")
    return save(fig, "fig08_ramp_saturation")


def fig_ramp_compare() -> Path:
    before = _ramp_rows("ramp_before.csv")
    after = _ramp_rows("ramp_after.csv")
    if not before or not after:
        print("skip compare: need ramp_before.csv and ramp_after.csv")
        return PLOTS / "fig09_ramp_compare.svg"

    hold = _ramp_rows("hold_12000c.csv")
    if hold:
        before = before + hold

    before.sort(key=lambda row: float(row["offered_rate"]))
    after.sort(key=lambda row: float(row["offered_rate"]))

    fig, (ax_top, ax_bottom) = plt.subplots(
        2, 1, figsize=(6.6, 5.2), sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1]},
    )
    series = (
        ("before: 3 tasks · 2k batch", before, BLUE, "o"),
        ("after: 6 tasks · 10k batch", after, GREEN, "s"),
    )
    ax_top.plot([0, 26000], [0, 26000], linestyle="--", color=GREY, linewidth=1)
    for label, rows, color, marker in series:
        ax_top.plot(
            [float(row["offered_rate"]) for row in rows],
            [float(row["stored_rate"]) for row in rows],
            marker=marker, color=color, linewidth=1.6, label=label,
        )
    ax_top.set_ylabel("stored rows/s")
    ax_top.set_title("Ramp test: before vs after sink tuning")
    ax_top.legend(frameon=False, fontsize=8, loc="upper left")

    for label, rows, color, marker in series:
        ax_bottom.plot(
            [float(row["offered_rate"]) for row in rows],
            [min(_stored_ratio(row), 1.02) for row in rows],
            marker=marker, color=color, linewidth=1.5, label=label,
        )
    ax_bottom.axhline(0.99, color=GREY, linewidth=1, linestyle="--")
    ax_bottom.set_ylim(0, 1.05)
    ax_bottom.set_ylabel("stored / sent")
    ax_bottom.set_xlabel("offered rate (rows/s)")

    best_before = _sustainable(before)
    best_after = _sustainable(after)
    ax_top.axvline(best_after, color=ORANGE, linewidth=1, linestyle=":")
    ax_top.text(
        best_after - 400, ax_top.get_ylim()[1] * 0.12,
        f"after ≤ {best_after:.0f}\nbefore ≤ {best_before:.0f}",
        ha="right", fontsize=7.5, color=VERMILLION,
    )
    return save(fig, "fig09_ramp_compare")


def fig_failure() -> Path:
    path = DATA / "failure.csv"
    if not path.exists():
        print(f"skip failure: {path} not found (see module docstring)")
        return PLOTS / "fig09_failure.svg"
    with path.open() as handle:
        rows = list(csv.DictReader(handle))
    names = [row["scenario"] for row in rows]
    success = [float(row["success_pct"]) for row in rows]
    p95 = [float(row["p95_ms"]) for row in rows]

    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    ax.bar(names, success, color=GREEN, width=0.55)
    ax.set_ylim(0, 105)
    ax.set_ylabel("successful requests (%)")
    ax.set_title("Availability under injected failures")
    for index, value in enumerate(success):
        ax.text(index, value + 2, f"{value:.0f}%\n{p95[index]:.0f} ms",
                ha="center", fontsize=7)
    ax.tick_params(axis="x", labelsize=8)
    return save(fig, "fig09_failure")


def _experiment_rows(name: str) -> list[dict]:
    path = EXP_DATA / name
    if not path.exists():
        return []
    with path.open() as handle:
        return list(csv.DictReader(handle))


def fig_ingestion() -> Path:
    rows = _experiment_rows("e01_ingestion.csv")
    if not rows:
        print("skip ingestion: run scripts/experiments.py e01e02e03")
        return PLOTS / "fig10_ingestion.svg"
    offered = [float(row["rate"]) for row in rows]
    messages = [float(row["kafka_messages_s"]) for row in rows]
    stored = [float(row["stored_rows_s"]) for row in rows]

    fig, (ax_kafka, ax_ch) = plt.subplots(1, 2, figsize=(9.4, 3.5))
    ax_kafka.plot(offered, messages, marker="o", color=BLUE, linewidth=1.6)
    ax_kafka.set_xlabel("offered load (crypto trades/s)")
    ax_kafka.set_ylabel("Kafka messages/s")
    ax_kafka.set_title("Kafka ingress (200 trades per message)")
    for x, y in zip(offered, messages):
        ax_kafka.annotate(f"{y:.1f}", (x, y), textcoords="offset points",
                          xytext=(0, 6), ha="center", fontsize=7)

    ax_ch.plot(offered, offered, linestyle="--", color=GREY, linewidth=1,
               label="offered")
    ax_ch.plot(offered, stored, marker="s", color=GREEN, linewidth=1.6,
               label="stored")
    ax_ch.set_xlabel("offered load (rows/s)")
    ax_ch.set_ylabel("ClickHouse rows/s")
    ax_ch.set_title("Stored throughput tracks the offer")
    ax_ch.legend(frameon=False, fontsize=8)
    return save(fig, "fig10_ingestion_throughput")


def fig_flink_throughput() -> Path:
    rows = _experiment_rows("e02_flink.csv")
    if not rows:
        print("skip flink: run scripts/experiments.py e01e02e03")
        return PLOTS / "fig11_flink.svg"
    offered = [float(row["rate"]) for row in rows]
    process = [float(row["process_rows_s"]) for row in rows]
    sink = [float(row["sink_rows_s"]) for row in rows]
    lag = [float(row["lag_end"]) for row in rows]

    fig, (ax_top, ax_bottom) = plt.subplots(
        2, 1, figsize=(6.4, 4.8), sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1]},
    )
    ax_top.plot(offered, offered, linestyle="--", color=GREY, linewidth=1,
                label="offered")
    ax_top.plot(offered, process, marker="o", color=BLUE, linewidth=1.5,
                label="parser output")
    ax_top.plot(offered, sink, marker="s", color=GREEN, linewidth=1.3,
                label="sink input")
    ax_top.set_ylabel("rows/s")
    ax_top.set_title("Flink processing throughput (exact counters)")
    ax_top.legend(frameon=False, fontsize=8, loc="upper left")

    ax_bottom.bar(offered, lag, width=max(offered) * 0.03, color=ORANGE)
    ax_bottom.axhline(0, color=GREY, linewidth=0.8)
    ax_bottom.set_ylabel("committed lag\n(messages)")
    ax_bottom.set_xlabel("offered load (rows/s)")
    return save(fig, "fig11_flink_throughput")


def fig_latency() -> Path:
    rows = _experiment_rows("e03_latency.csv")
    if not rows:
        print("skip latency: run scripts/experiments.py e01e02e03")
        return PLOTS / "fig12_latency.svg"
    offered = [float(row["rate"]) for row in rows]
    series = (
        ("p50", [float(row["p50_ms"]) for row in rows], BLUE, "o"),
        ("p95", [float(row["p95_ms"]) for row in rows], ORANGE, "s"),
        ("p99", [float(row["p99_ms"]) for row in rows], VERMILLION, "^"),
        ("max", [float(row["max_ms"]) for row in rows], GREY, "."),
    )
    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    for label, values, color, marker in series:
        ax.plot(offered, values, marker=marker, color=color, linewidth=1.4,
                label=label, markersize=4)
    ax.axhline(2000, color=GREY, linewidth=1, linestyle="--")
    ax.text(max(offered), 2030, "2 s sink flush interval", ha="right",
            fontsize=7, color=GREY)
    ax.set_xscale("log")
    ax.set_xlabel("offered load (rows/s, log scale)")
    ax.set_ylabel("end-to-end latency (ms)")
    ax.set_title("Producer timestamp to ClickHouse insert")
    ax.legend(frameon=False, fontsize=8, ncol=4)
    ax.set_ylim(0, max(2100, ax.get_ylim()[1]))
    return save(fig, "fig12_e2e_latency")


def fig_e04_ramp() -> Path:
    rows = _experiment_rows("e04_ramp_low.csv") + _experiment_rows("e04_ramp.csv")
    if not rows:
        print("skip e04 ramp: run scripts/experiments.py e04")
        return PLOTS / "fig13_e04_ramp.svg"
    rows.sort(key=lambda row: float(row["offered_rate"]))
    offered = [float(row["offered_rate"]) for row in rows]
    published = [float(row["published_rate"]) for row in rows]
    stored = [float(row["stored_rate"]) for row in rows]
    ratios = [min(_stored_ratio(row), 1.02) for row in rows]

    fig, (ax_top, ax_bottom) = plt.subplots(
        2, 1, figsize=(6.4, 5.0), sharex=True,
        gridspec_kw={"height_ratios": [2.2, 1]},
    )
    ax_top.plot(offered, offered, linestyle="--", color=GREY, linewidth=1,
                label="offered")
    ax_top.plot(offered, published, marker="o", color=BLUE, linewidth=1.5,
                label="accepted by Kafka")
    ax_top.plot(offered, stored, marker="s", color=GREEN, linewidth=1.5,
                label="stored in ClickHouse")
    ax_top.set_ylabel("rows/s")
    ax_top.set_title("E04 ramp: no saturation up to 24k rows/s")
    ax_top.legend(frameon=False, fontsize=8, loc="upper left")

    ax_bottom.plot(offered, ratios, marker="o", color=VERMILLION, linewidth=1.4)
    ax_bottom.axhline(0.99, color=GREY, linewidth=1, linestyle="--")
    ax_bottom.set_ylim(0, 1.05)
    ax_bottom.set_ylabel("stored / sent")
    ax_bottom.set_xlabel("offered load (rows/s)")
    return save(fig, "fig13_e04_ramp")


def fig_inserts() -> Path:
    rows = [row for row in _experiment_rows("e05_inserts.csv")
            if row.get("scope") != "total"]
    if not rows:
        print("skip inserts: run scripts/experiments.py e05")
        return PLOTS / "fig14_inserts.svg"
    names = [row["scope"] for row in rows]
    avg = [float(row["avg_ms"]) for row in rows]
    p95 = [float(row["p95_ms"]) for row in rows]
    batch = [float(row["rows_per_insert"]) for row in rows]

    fig, ax = plt.subplots(figsize=(5.4, 3.4))
    x = range(len(names))
    width = 0.36
    ax.bar([i - width / 2 for i in x], avg, width=width, color=BLUE,
           label="average")
    ax.bar([i + width / 2 for i in x], p95, width=width, color=ORANGE,
           label="p95")
    ax.set_xticks(list(x))
    ax.set_xticklabels(names, fontsize=8)
    ax.set_ylabel("INSERT duration (ms)")
    ax.set_title("ClickHouse batch insert duration")
    for index, value in enumerate(batch):
        ax.text(index, max(avg[index], p95[index]) + 2,
                f"{value:,.0f} rows/insert", ha="center", fontsize=7)
    ax.legend(frameon=False, fontsize=8)
    ax.set_ylim(0, max(p95) * 1.35)
    return save(fig, "fig14_clickhouse_inserts")


def fig_queries() -> Path:
    rows = [row for row in _experiment_rows("e06_query_perf.csv")
            if not row.get("error") and float(row.get("warm_p50_server_ms") or 0) > 0]
    if not rows:
        print("skip queries: run scripts/experiments.py e06")
        return PLOTS / "fig16_queries.svg"
    rows.sort(key=lambda row: float(row["warm_p50_server_ms"]))
    names = [row["query"] for row in rows]
    values = [float(row["warm_p50_server_ms"]) for row in rows]
    read = [int(row["warm_rows_read"]) for row in rows]

    fig, ax = plt.subplots(figsize=(6.6, 3.8))
    ax.barh(names, values, color=BLUE, height=0.6)
    ax.set_xlabel("warm server execution time (ms, median)")
    ax.set_title("ClickHouse query latency (5 runs, warm cache)")
    for index, (value, rows_read) in enumerate(zip(values, read)):
        ax.text(value + max(values) * 0.015, index,
                f"{value:.1f} ms · {rows_read:,} rows", va="center", fontsize=7)
    ax.set_xlim(0, max(values) * 1.55)
    ax.tick_params(axis="y", labelsize=8)
    return save(fig, "fig16_query_performance")


def fig_dedup() -> Path:
    rows = _experiment_rows("e10_dedup.csv")
    if not rows:
        print("skip dedup: run scripts/experiments.py e10")
        return PLOTS / "fig15_dedup.svg"
    row = rows[-1]
    values = [int(row["physical_rows"]), int(row["unique_keys"]),
              int(row["final_rows"])]
    names = ["physical rows", "unique keys", "FINAL rows"]
    fig, ax = plt.subplots(figsize=(5.2, 3.3))
    ax.bar(names, values, color=[VERMILLION, BLUE, GREEN], width=0.55)
    for index, value in enumerate(values):
        ax.text(index, value + max(values) * 0.02, f"{value:,}", ha="center",
                fontsize=8)
    ax.set_ylabel("rows")
    ax.set_title(
        f"Replayed batch: {row['duplicate_pct']}% physical duplicates observed"
    )
    ax.tick_params(axis="x", labelsize=8)
    ax.set_ylim(0, max(values) * 1.15)
    return save(fig, "fig15_dedup_replay")


FIGURES = {
    "pipeline": fig_pipeline,
    "retention": fig_retention,
    "storage": fig_storage,
    "duplicates": fig_duplicates,
    "dedupe": fig_dedupe_cost,
    "skew": fig_coverage_skew,
    "gaps": fig_gaps,
    "ramp": fig_ramp,
    "compare": fig_ramp_compare,
    "throughput": fig_throughput,
    "failure": fig_failure,
    "ingestion": fig_ingestion,
    "flink": fig_flink_throughput,
    "latency": fig_latency,
    "e04": fig_e04_ramp,
    "inserts": fig_inserts,
    "queries": fig_queries,
    "dedup": fig_dedup,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", nargs="+", choices=sorted(FIGURES), help="render a subset")
    parser.add_argument("--list", action="store_true", help="list figure names and exit")
    args = parser.parse_args()

    if args.list:
        for name in FIGURES:
            print(name)
        return

    for name in args.only or FIGURES:
        try:
            FIGURES[name]()
        except Exception as error:  # keep going so one broken query does not block the rest
            print(f"FAILED {name}: {error}")


if __name__ == "__main__":
    main()
