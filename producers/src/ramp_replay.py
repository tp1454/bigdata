"""Replay the downloaded Yahoo OHLCV dataset into `equities.prices`.

The offered rate ramps up step by step until the pipeline stops keeping up
(producer backpressure, Kafka/fink backlog, or ClickHouse stored rate falls
below the offered rate). Results are written as CSV for `report_plots.py`.

Run through Compose:
    make ramp START=100 STEP=100 MAX=2000 STEP_SECONDS=20
"""

from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path

from confluent_kafka import Producer

from . import config
from .replay_data import iter_rows

CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://clickhouse-lb:8123")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "analytics")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")

LAG_QUERY = (
    'sum(kafka_consumergroup_lag'
    '{consumergroup=~"flink_consumer_group_equities.*"})'
)


def _get(url: str, auth: str | None = None, timeout: int = 30) -> str:
    headers = {"Authorization": auth} if auth else {}
    with urllib.request.urlopen(
        urllib.request.Request(url, headers=headers), timeout=timeout
    ) as response:
        return response.read().decode()


def clickhouse_count() -> int:
    token = base64.b64encode(
        f"{CLICKHOUSE_USER}:{CLICKHOUSE_PASSWORD}".encode()
    ).decode()
    body = f"SELECT count() FROM {CLICKHOUSE_DB}.equities_prices"
    with urllib.request.urlopen(
        urllib.request.Request(
            CLICKHOUSE_URL,
            data=body.encode(),
            headers={"Authorization": f"Basic {token}"},
        ),
        timeout=60,
    ) as response:
        return int(response.read().decode().strip())


def prometheus_value(expression: str) -> float | None:
    try:
        payload = json.loads(
            _get(
                PROMETHEUS_URL
                + "/api/v1/query?"
                + urllib.parse.urlencode({"query": expression})
            )
        )
        return float(payload["data"]["result"][0]["value"][1])
    except (OSError, KeyError, IndexError, TypeError, ValueError):
        return None


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", default="/data/stocks_us/1m")
    parser.add_argument("--topic", default=config.TOPIC_EQUITIES)
    parser.add_argument("--symbols", default="", help="comma-separated filter")
    parser.add_argument("--start", type=float, default=100.0)
    parser.add_argument("--step", type=float, default=100.0)
    parser.add_argument("--max", type=float, default=2000.0)
    parser.add_argument("--step-seconds", type=float, default=20.0)
    parser.add_argument("--max-lag", type=float, default=200_000.0)
    parser.add_argument("--settle-seconds", type=float, default=15.0)
    parser.add_argument("--skip-rows", type=int, default=0)
    parser.add_argument("--out", default="/out/ramp.csv")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--dry-run-rows", type=int, default=5)
    return parser.parse_args()


def publish_step(producer, topic, rows, target, seconds):
    counters = {"ok": 0, "error": 0}

    def on_delivery(error, _message):
        counters["ok" if error is None else "error"] += 1

    start = time.monotonic()
    deadline = start + seconds
    sent = 0
    dropped = 0
    while time.monotonic() < deadline:
        row = next(rows)
        try:
            producer.produce(
                topic,
                key=row["symbol"],
                value=json.dumps(row, separators=(",", ":")),
                callback=on_delivery,
            )
        except BufferError:
            dropped += 1
            producer.poll(0.05)
            continue
        sent += 1
        producer.poll(0)
        delay = start + sent / target - time.monotonic()
        if delay > 0:
            time.sleep(min(delay, 0.01))
    producer.flush(timeout=120)
    elapsed = time.monotonic() - start
    return {
        "sent": sent,
        "dropped": dropped,
        "delivered": counters["ok"],
        "failed": counters["error"],
        "elapsed": elapsed,
    }


def main():
    args = parse_args()
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    rows = iter_rows(args.data, symbols or None)
    for _ in range(args.skip_rows):
        next(rows)

    if args.dry_run:
        for _ in range(args.dry_run_rows):
            print(json.dumps(next(rows)))
        print(f"dry run ok: {args.dry_run_rows} rows from {args.data}")
        return

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BROKER,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "queue.buffering.max.messages": 200_000,
            "queue.buffering.max.kbytes": 262_144,
        }
    )

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "step",
                "offered_rate",
                "published_rate",
                "stored_rate",
                "lag_start",
                "lag_end",
                "dropped",
                "failed",
                "seconds",
                "sent",
                "stored_total",
                "stored_ratio",
            ]
        )
        handle.flush()

        rate = args.start
        step = 0
        sustainable = 0.0
        saturation = None
        reason = "max reached"
        while rate <= args.max:
            step += 1
            lag_start = prometheus_value(LAG_QUERY)
            count_start = clickhouse_count()
            stats = publish_step(
                producer, args.topic, rows, rate, args.step_seconds
            )
            # ClickHouse buffers async inserts; give them time to land before
            # counting, otherwise a fast producer looks like a slow sink.
            time.sleep(args.settle_seconds)
            stored_delta = clickhouse_count() - count_start
            lag_end = prometheus_value(LAG_QUERY)

            published_rate = stats["sent"] / stats["elapsed"]
            stored_rate = stored_delta / stats["elapsed"]
            stored_ratio = stored_delta / max(stats["sent"], 1)
            tracking = (
                stats["dropped"] == 0
                and published_rate >= 0.9 * rate
                and stored_ratio >= 0.99
            )
            backlog = lag_end is not None and lag_end > args.max_lag

            writer.writerow(
                [
                    step,
                    rate,
                    round(published_rate, 2),
                    round(stored_rate, 2),
                    lag_start,
                    lag_end,
                    stats["dropped"],
                    stats["failed"],
                    round(stats["elapsed"], 2),
                    stats["sent"],
                    stored_delta,
                    round(stored_ratio, 4),
                ]
            )
            handle.flush()
            print(
                f"rate={rate:7.0f} published={published_rate:7.1f} "
                f"stored={stored_rate:7.1f} ratio={stored_ratio:.3f} "
                f"lag={lag_end} dropped={stats['dropped']}"
            )

            if tracking and not backlog:
                sustainable = rate
            else:
                saturation = rate
                reason = "backlog" if backlog else "pipeline below offered rate"
                break
            if args.step <= 0:
                break
            rate += args.step

    print(
        json.dumps(
            {
                "max_sustainable_rate": sustainable,
                "saturation_rate": saturation,
                "reason": reason,
                "csv": str(out),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
