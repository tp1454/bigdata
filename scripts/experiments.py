#!/usr/bin/env python3
"""Controlled Chapter 5 experiments (E01-E05, E10).

These are measurements, not the functional checks in the Makefile. Each run
records the offered load, Kafka offsets, Flink operator rates, consumer lag,
backpressure, ClickHouse rows and latency percentiles to CSV under
docs/experiments/data/; raw output goes to docs/experiments/logs/.

Usage:
    .venv/bin/python scripts/experiments.py metadata
    .venv/bin/python scripts/experiments.py e01e02e03 --rates 100 500 1000 2000 5000
    .venv/bin/python scripts/experiments.py e04 --start 3000 --step 3000 --max 24000
    .venv/bin/python scripts/experiments.py e05
    .venv/bin/python scripts/experiments.py e10
    .venv/bin/python scripts/experiments.py self-check

Run e01e02e03 with the live producers stopped: producer traffic is noise in
the Kafka offset delta. The e04 replay needs a dataset under data/stocks_us/1m;
generate one with `e04 --generate-data` when absent.
"""

from __future__ import annotations

import argparse
import base64
import csv
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EXP = ROOT / "docs" / "experiments"
DATA = EXP / "data"
LOGS = EXP / "logs"

TOPIC = "crypto.trades"
JOB = "Kafka_to_ClickHouse_crypto"
GROUP = "flink_consumer_group_crypto"
RAMP_TOPIC = "equities.prices"

INSERTS = (
    "kafka-1", "kafka-2", "kafka-3",
    "taskmanager", "clickhouse", "clickhouse-2", "clickhouse-3", "clickhouse-4",
)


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
CH_PASSWORD = ENV.get("CLICKHOUSE_PASSWORD", "")
CH_PORT = ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
PROM_URL = f"http://localhost:{ENV.get('PROMETHEUS_PORT', '9090')}"
FLINK_PARALLELISM = int(ENV.get("FLINK_PARALLELISM", "1"))


def run(cmd: list[str], timeout: int | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd, cwd=ROOT, text=True, capture_output=True, timeout=timeout
    )


def compose(*args: str, timeout: int | None = None) -> str:
    result = run(["docker", "compose", *args], timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError(
            f"docker compose {' '.join(args)} failed:\n{result.stderr[-2000:]}"
        )
    return result.stdout


def ch(sql: str, timeout: int = 300) -> str:
    token = base64.b64encode(f"{CH_USER}:{CH_PASSWORD}".encode()).decode()
    request = urllib.request.Request(
        f"http://localhost:{CH_PORT}/",
        data=sql.encode(),
        headers={"Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode()


def ch_json(sql: str) -> list[dict]:
    return json.loads(ch(sql.rstrip() + "\nFORMAT JSON"))["data"]


def prom(expression: str) -> list[float]:
    url = PROM_URL + "/api/v1/query?" + urllib.parse.urlencode({"query": expression})
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            payload = json.load(response)
        return [float(item["value"][1]) for item in payload["data"]["result"]]
    except (OSError, KeyError, ValueError):
        return []


def prom_sum(expression: str) -> float | None:
    values = prom(expression)
    return sum(values) if values else None


def prom_max(expression: str) -> float | None:
    values = prom(expression)
    return max(values) if values else None


def kafka_total(topic: str = TOPIC) -> int:
    out = compose(
        "exec", "-T", "kafka-1", "kafka-get-offsets",
        "--bootstrap-server", "kafka-1:29092", "--topic", topic,
    )
    return sum(int(line.rsplit(":", 1)[1]) for line in out.splitlines() if line.strip())


def wait_lag(group: str = GROUP, threshold: float = 100, timeout: int = 180) -> float:
    deadline = time.monotonic() + timeout
    lag = None
    while time.monotonic() < deadline:
        lag = prom_sum(f'sum(kafka_consumergroup_lag{{consumergroup="{group}"}})')
        if lag is not None and lag <= threshold:
            return lag
        time.sleep(3)
    return lag if lag is not None else float("nan")


def docker_stats() -> dict[str, tuple[float, float]]:
    out = run([
        "docker", "stats", "--no-stream", "--format",
        "{{.Name}}::{{.CPUPerc}}::{{.MemUsage}}", *INSERTS,
    ]).stdout
    stats: dict[str, tuple[float, float]] = {}
    for line in out.splitlines():
        parts = line.split("::")
        if len(parts) != 3:
            continue
        name, cpu, mem = parts
        try:
            cpu_pct = float(cpu.rstrip("%"))
        except ValueError:
            cpu_pct = 0.0
        match = re.match(r"([\d.]+)\s*([KMG]i?B)", mem.strip())
        mib = 0.0
        if match:
            value, unit = float(match.group(1)), match.group(2)
            mib = value * {"B": 1 / 1048576, "KiB": 1 / 1024, "KB": 1 / 1024,
                           "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1024}.get(unit, 0)
        stats[name] = (cpu_pct, mib)
    return stats


def ts_ms(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S." + f"{epoch_ms % 1000:03d}"
    )


def ensure_dirs() -> None:
    for directory in (DATA, LOGS):
        directory.mkdir(parents=True, exist_ok=True)


def append_csv(path: Path, fieldnames: list[str], row: dict) -> None:
    ensure_dirs()
    exists = path.exists()
    with path.open("a", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        if not exists:
            writer.writeheader()
        writer.writerow(row)


def write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    ensure_dirs()
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def metadata() -> dict:
    ensure_dirs()
    lscpu = run(["lscpu"]).stdout
    model = next((line.split(":", 1)[1].strip() for line in lscpu.splitlines()
                  if line.startswith("Model name")), platform.processor())
    request = urllib.request.Request(
        "http://localhost:8081/jobs/overview"
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            jobs = [
                {"name": job["name"], "state": job["state"],
                 "tasks": job["tasks"]["total"]}
                for job in json.load(response)["jobs"]
            ]
    except OSError:
        jobs = []
    try:
        cluster = ch_json(
            "SELECT cluster, shard_num, replica_num, host_name "
            "FROM system.clusters WHERE cluster = 'analytics_cluster' "
            "ORDER BY shard_num, replica_num"
        )
    except OSError:
        cluster = []
    info = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "git_commit": run(["git", "rev-parse", "HEAD"]).stdout.strip(),
        "git_branch": run(["git", "rev-parse", "--abbrev-ref", "HEAD"]).stdout.strip(),
        "hostname": platform.node(),
        "cpu_model": model,
        "cpu_count": os.cpu_count(),
        "memory_total_gib": round(
            int(run(["bash", "-c", "free -b | awk '/^Mem:/{print $2}'"]).stdout or 0)
            / 1024**3, 1
        ),
        "docker_version": run(
            ["docker", "version", "--format", "{{.Server.Version}}"]
        ).stdout.strip(),
        "flink_jobs": jobs,
        "clickhouse_cluster": cluster,
        "config": {
            "FLINK_PARALLELISM": ENV.get("FLINK_PARALLELISM"),
            "TASKMANAGER_SLOTS": ENV.get("TASKMANAGER_SLOTS"),
            "TOPIC_PARTITIONS": ENV.get("TOPIC_PARTITIONS"),
            "CLICKHOUSE_BATCH_SIZE": ENV.get("CLICKHOUSE_BATCH_SIZE"),
            "CLICKHOUSE_FLUSH_MS": ENV.get("CLICKHOUSE_FLUSH_MS"),
            "CHECKPOINT_INTERVAL_MS": ENV.get("CHECKPOINT_INTERVAL_MS", "60000 (compose default)"),
            "CHECKPOINT_TIMEOUT_MS": ENV.get("CHECKPOINT_TIMEOUT_MS"),
        },
        "dataset": "loadgen crypto.trades (200 trades/message); "
                   "ramp replay equities.prices (synthetic OHLCV)",
    }
    (EXP / "metadata.json").write_text(json.dumps(info, indent=2) + "\n")
    print(json.dumps(info, indent=2))
    return info


def load_command(rate: float, duration: float) -> list[str]:
    return [
        "docker", "compose", "--profile", "load", "run", "--rm", "-T",
        "loadgen", "python", "-m", "src.loadgen",
        "--rate", str(rate), "--duration", str(duration), "--topic", TOPIC,
    ]


def sample(expression_sink: str, expression_source: str) -> dict:
    return {
        "sink_rows_s": prom_sum(expression_sink),
        "source_msgs_s": prom_sum(expression_source),
        "lag": prom_sum(f'sum(kafka_consumergroup_lag{{consumergroup="{GROUP}"}})'),
        "backpressure_pct": prom_sum(
            f'avg(flink_taskmanager_job_task_backPressuredTimeMsPerSecond'
            f'{{job_name="{JOB}"}})/10'
        ),
        "checkpoint_ms": prom_max(
            f'flink_jobmanager_job_lastCheckpointDuration{{job_name="{JOB}"}}'
        ),
    }


SINK_EXPR = (
    f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
    f'{{job_name="{JOB}",operator_name="Sink:_ClickHouse"}})'
)
SOURCE_EXPR = (
    f'sum(flink_taskmanager_job_task_operator_numRecordsInPerSecond'
    f'{{job_name="{JOB}",operator_name=~"Source:_Kafka_crypto_trades"}})'
)
PROCESS_EXPR = (
    f'sum(flink_taskmanager_job_task_operator_numRecordsOutPerSecond'
    f'{{job_name="{JOB}",operator_name="Process",'
    f'task_name=~"Source:_Kafka_crypto_trades.*"}})'
)
def metric_lines(text: str, metric: str, **want: str) -> float:
    """Sum one Prometheus text metric, keeping only matching labels."""
    total = 0.0
    for line in text.splitlines():
        if not line.startswith(metric + "{"):
            continue
        labels = line.split("}", 1)[0][len(metric) + 1:].rstrip(",")
        values = dict(part.split("=", 1) for part in labels.split(","))
        if all(values.get(k, "").strip('"') == v for k, v in want.items()):
            total += float(line.rsplit(" ", 1)[1])
    return total


def counters() -> dict[str, float]:
    """Read the TaskManager's live counters (Prometheus scrape is up to 15 s stale)."""
    text = compose("exec", "-T", "taskmanager", "curl", "-s",
                   "http://localhost:9249/metrics")
    base = {"job_name": JOB}
    return {
        "sink": metric_lines(
            text, "flink_taskmanager_job_task_operator_numRecordsIn",
            operator_name="Sink:_ClickHouse", **base),
        "source": metric_lines(
            text, "flink_taskmanager_job_task_operator_numRecordsOut",
            operator_name="Source:_Kafka_crypto_trades", **base),
        "process": metric_lines(
            text, "flink_taskmanager_job_task_operator_numRecordsOut",
            operator_name="Process",
            task_name="Source:_Kafka_crypto_trades____Process", **base),
    }


def run_one(rate: float, duration: float, settle: float) -> dict:
    wait_lag(threshold=100)
    time.sleep(3)
    start_ms = int(time.time() * 1000)
    start_offset = kafka_total()
    start_counters = counters()
    samples: list[dict] = []
    stats_mid: dict[str, tuple[float, float]] = {}
    log = LOGS / f"e01e02_rate_{int(rate)}.log"

    process = subprocess.Popen(
        load_command(rate, duration), cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    started = time.monotonic()
    while process.poll() is None:
        elapsed = time.monotonic() - started
        point = sample(SINK_EXPR, SOURCE_EXPR)
        point["t_s"] = round(elapsed, 1)
        point["process_rows_s"] = prom_sum(PROCESS_EXPR)
        samples.append(point)
        if not stats_mid and elapsed >= duration / 2:
            stats_mid = docker_stats()
        time.sleep(5)

    output = process.stdout.read() if process.stdout else ""
    with log.open("a") as handle:
        handle.write(f"# rate={rate} duration={duration} {ts_ms(start_ms)}\n")
        handle.write(output)
        handle.write("\n")
    if process.returncode != 0:
        raise RuntimeError(f"loadgen rate={rate} failed; see {log}")

    match = re.search(r"sent (\d+) records in ([\d.]+)s", output)
    if not match:
        raise RuntimeError(f"cannot parse loadgen output; see {log}")
    sent_rows, producer_seconds = int(match.group(1)), float(match.group(2))

    time.sleep(5)
    end_offset = kafka_total()
    end_counters = counters()
    msg_count = sent_rows // 200

    def delta(key: str) -> float | None:
        before, after = start_counters[key], end_counters[key]
        if before is None or after is None:
            return None
        return max(after - before, 0.0)

    time.sleep(settle)
    end_ms = int(time.time() * 1000)
    start_iso, end_iso = ts_ms(start_ms), ts_ms(end_ms)
    latency = ch_json(
        f"""SELECT count() AS n,
                   round(avg(lat), 1) AS avg_ms,
                   round(quantile(0.5)(lat), 1) AS p50_ms,
                   round(quantile(0.95)(lat), 1) AS p95_ms,
                   round(quantile(0.99)(lat), 1) AS p99_ms,
                   max(lat) AS max_ms
            FROM (
                SELECT toUnixTimestamp64Milli(ingested_at)
                       - toUnixTimestamp64Milli(timestamp) AS lat
                FROM analytics.crypto_trades
                WHERE source = 'binance'
                  AND timestamp >= toDateTime64('{start_iso}', 3, 'UTC')
                  AND ingested_at >= toDateTime64('{start_iso}', 3, 'UTC')
                  AND ingested_at <= toDateTime64('{end_iso}', 3, 'UTC')
            )"""
    )[0]
    stored = int(ch_json(
        f"""SELECT count() AS n FROM analytics.crypto_trades
            WHERE source = 'binance'
              AND timestamp >= toDateTime64('{start_iso}', 3, 'UTC')
              AND ingested_at >= toDateTime64('{start_iso}', 3, 'UTC')
              AND ingested_at <= toDateTime64('{end_iso}', 3, 'UTC')"""
    )[0]["n"])
    latency = {
        "count": int(latency["n"]),
        "avg_ms": float(latency["avg_ms"] or 0),
        "p50_ms": float(latency["p50_ms"] or 0),
        "p95_ms": float(latency["p95_ms"] or 0),
        "p99_ms": float(latency["p99_ms"] or 0),
        "max_ms": float(latency["max_ms"] or 0),
    }
    end_lag = prom_sum(f'sum(kafka_consumergroup_lag{{consumergroup="{GROUP}"}})')

    if stats_mid:
        tm = stats_mid.get("taskmanager", (0.0, 0.0))
        kafka_cpu = sum(stats_mid.get(c, (0.0, 0.0))[0] for c in ("kafka-1", "kafka-2", "kafka-3"))
        kafka_mem = sum(stats_mid.get(c, (0.0, 0.0))[1] for c in ("kafka-1", "kafka-2", "kafka-3"))
        ch_cpu = sum(stats_mid.get(c, (0.0, 0.0))[0]
                     for c in ("clickhouse", "clickhouse-2", "clickhouse-3", "clickhouse-4"))
        ch_mem = sum(stats_mid.get(c, (0.0, 0.0))[1]
                     for c in ("clickhouse", "clickhouse-2", "clickhouse-3", "clickhouse-4"))
    else:
        tm = (0.0, 0.0)
        kafka_cpu = kafka_mem = ch_cpu = ch_mem = 0.0

    def mean(values: list[float | None]) -> float | None:
        clean = [float(v) for v in values if v is not None]
        return round(statistics.mean(clean), 2) if clean else None

    result = {
        "rate": int(rate),
        "duration_s": duration,
        "sent_rows": sent_rows,
        "sent_messages": msg_count,
        "producer_seconds": round(producer_seconds, 2),
        "producer_rows_s": round(sent_rows / producer_seconds, 2),
        "kafka_messages": end_offset - start_offset,
        "kafka_messages_s": round((end_offset - start_offset) / producer_seconds, 2),
        "stored_rows": int(stored),
        "stored_rows_s": round(stored / producer_seconds, 2),
        "stored_ratio": round(stored / max(sent_rows, 1), 4),
        "source_msgs_s": round((delta("source") or 0) / producer_seconds, 2),
        "process_rows_s": round((delta("process") or 0) / producer_seconds, 2),
        "sink_rows_s": round((delta("sink") or 0) / producer_seconds, 2),
        "source_msgs_s_ewma": mean([p["source_msgs_s"] for p in samples]),
        "process_rows_s_ewma": mean([p["process_rows_s"] for p in samples]),
        "sink_rows_s_ewma": mean([p["sink_rows_s"] for p in samples]),
        "lag_end": end_lag,
        "backpressure_pct": mean([p["backpressure_pct"] for p in samples]),
        "checkpoint_ms": max(
            (p["checkpoint_ms"] for p in samples if p["checkpoint_ms"] is not None),
            default=None,
        ),
        "tm_cpu_pct": round(tm[0], 1),
        "tm_mem_mib": round(tm[1], 0),
        "kafka_cpu_pct": round(kafka_cpu, 1),
        "kafka_mem_mib": round(kafka_mem, 0),
        "clickhouse_cpu_pct": round(ch_cpu, 1),
        "clickhouse_mem_mib": round(ch_mem, 0),
        "latency": latency,
    }
    sample_path = DATA / f"e02_samples_rate_{int(rate)}.csv"
    write_csv(
        sample_path,
        ["t_s", "sink_rows_s", "process_rows_s", "source_msgs_s", "lag",
         "backpressure_pct", "checkpoint_ms"],
        samples,
    )
    print(json.dumps({k: v for k, v in result.items() if k != "latency"}, indent=2))
    return result


E01_FIELDS = [
    "rate", "duration_s", "sent_rows", "sent_messages", "producer_seconds",
    "producer_rows_s", "kafka_messages", "kafka_messages_s", "stored_rows",
    "stored_rows_s", "stored_ratio", "source_msgs_s", "process_rows_s",
    "sink_rows_s", "source_msgs_s_ewma", "process_rows_s_ewma",
    "sink_rows_s_ewma", "lag_end", "backpressure_pct", "checkpoint_ms",
    "tm_cpu_pct", "tm_mem_mib", "kafka_cpu_pct", "kafka_mem_mib",
    "clickhouse_cpu_pct", "clickhouse_mem_mib",
]
E02_FIELDS = [
    "rate", "source_msgs_s", "process_rows_s", "sink_rows_s",
    "source_msgs_s_ewma", "process_rows_s_ewma", "sink_rows_s_ewma",
    "lag_end", "backpressure_pct", "checkpoint_ms", "tm_cpu_pct", "tm_mem_mib",
]
E03_FIELDS = ["rate", "count", "avg_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms"]


def e01e02e03(rates: list[float], duration: float, settle: float) -> None:
    ensure_dirs()
    (LOGS / "e01e02e03_start.log").write_text(
        f"{datetime.now(timezone.utc).isoformat()} rates={rates} "
        f"duration={duration} commit={run(['git', 'rev-parse', 'HEAD']).stdout.strip()}\n"
    )
    for rate in rates:
        result = run_one(rate, duration, settle)
        append_csv(DATA / "e01_ingestion.csv", E01_FIELDS,
                   {k: result[k] for k in E01_FIELDS})
        append_csv(DATA / "e02_flink.csv", E02_FIELDS,
                   {k: result[k] for k in E02_FIELDS})
        latency = dict(result["latency"])
        latency["rate"] = int(rate)
        append_csv(DATA / "e03_latency.csv", E03_FIELDS, latency)


def generate_ramp_data(symbols: int = 30, rows: int = 80_000) -> Path:
    directory = ROOT / "data" / "stocks_us" / "1m"
    directory.mkdir(parents=True, exist_ok=True)
    existing = list(directory.glob("*.csv"))
    total = 0
    for path in existing:
        with path.open("rb") as handle:
            total += sum(1 for _ in handle) - 1
    if len(existing) >= symbols and total >= symbols * rows * 0.95:
        print(f"ramp data present: {len(existing)} files, {total} rows")
        return directory
    names = [f"SYN{i:02d}" for i in range(symbols)]
    start = datetime(2026, 10, 18, 13, 30, tzinfo=timezone.utc)
    import math
    for name in names:
        path = directory / f"{name}.csv"
        with path.open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(["Datetime", "Open", "High", "Low", "Close",
                             "Adj Close", "Volume"])
            base = 100 + int(name[3:]) * 0.5
            for index in range(rows):
                stamp = start.timestamp() + index * 60
                stamp_iso = datetime.fromtimestamp(stamp, tz=timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%S+0000"
                )
                price = base + math.sin(index / 300) * 2 + index * 0.0001
                writer.writerow([
                    stamp_iso, f"{price:.4f}", f"{price * 1.001:.4f}",
                    f"{price * 0.999:.4f}", f"{price:.4f}",
                    f"{price:.4f}", 1000 + index % 500,
                ])
    print(f"wrote {symbols} files x {rows} rows to {directory}")
    return directory


def e04(start: float, step: float, maximum: float, step_seconds: float,
        settle: float, generate: bool, max_lag: float, skip_rows: int) -> None:
    ensure_dirs()
    if generate:
        generate_ramp_data()
    data_dir = ROOT / "data" / "stocks_us" / "1m"
    if not list(data_dir.glob("*.csv")):
        raise SystemExit(
            f"no replay CSVs in {data_dir}; rerun with --generate-data"
        )
    wait_lag("flink_consumer_group_equities", threshold=200)
    out = ROOT / "docs" / "data" / "e04_ramp.csv"
    command = [
        "docker", "compose", "--profile", "load", "run", "--rm", "-T",
        "rampgen", "python", "-m", "src.ramp_replay",
        "--data", "/data/stocks_us/1m", "--topic", RAMP_TOPIC,
        "--start", str(start), "--step", str(step), "--max", str(maximum),
        "--step-seconds", str(step_seconds), "--settle-seconds", str(settle),
        "--max-lag", str(max_lag), "--skip-rows", str(skip_rows),
        "--out", "/out/e04_ramp.csv",
    ]
    log_path = LOGS / "e04_ramp.log"
    with log_path.open("w") as log:
        log.write(f"# {datetime.now(timezone.utc).isoformat()} "
                  f"start={start} step={step} max={maximum} "
                  f"step_seconds={step_seconds} settle={settle}\n")
        log.flush()
        process = subprocess.Popen(
            command, cwd=ROOT, text=True, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        for line in process.stdout:  # type: ignore[union-attr]
            print(line, end="")
            log.write(line)
        process.wait()
    if process.returncode != 0:
        raise SystemExit(f"ramp failed; see {log_path}")
    if out.exists():
        (DATA / "e04_ramp.csv").write_text(out.read_text())
        print(f"copied {out} -> {DATA / 'e04_ramp.csv'}")


def e05(since_ms: int | None, until_ms: int | None) -> None:
    ensure_dirs()
    now_ms = int(time.time() * 1000)
    since = ts_ms(since_ms if since_ms else now_ms - 3_600_000)
    until = ts_ms(until_ms if until_ms else now_ms)
    rows = ch_json(
        f"""SELECT extract(query, 'INSERT INTO ([a-zA-Z_]+)') AS scope,
                   count() AS insert_count,
                   sum(written_rows) AS rows,
                   round(avg(query_duration_ms), 1) AS avg_ms,
                   round(quantile(0.95)(query_duration_ms), 1) AS p95_ms,
                   max(query_duration_ms) AS max_ms,
                   round(avg(memory_usage) / 1048576, 1) AS avg_mem_mib,
                   round(max(memory_usage) / 1048576, 1) AS max_mem_mib
            FROM system.query_log
            WHERE type = 'QueryFinish' AND query_kind = 'Insert'
              AND event_time >= toDateTime64('{since}', 3, 'UTC')
              AND event_time <= toDateTime64('{until}', 3, 'UTC')
              AND (query LIKE 'INSERT INTO equities_prices%'
                   OR query LIKE 'INSERT INTO crypto_trades%')
            GROUP BY scope ORDER BY scope"""
    )
    results = []
    for row in rows:
        results.append({
            "scope": row["scope"],
            "insert_count": int(row["insert_count"]),
            "rows": int(row["rows"] or 0),
            "rows_per_insert": round(
                int(row["rows"] or 0) / max(int(row["insert_count"]), 1), 1),
            "avg_ms": float(row["avg_ms"] or 0),
            "p95_ms": float(row["p95_ms"] or 0),
            "max_ms": float(row["max_ms"] or 0),
            "avg_mem_mib": float(row["avg_mem_mib"] or 0),
            "max_mem_mib": float(row["max_mem_mib"] or 0),
        })
    total_inserts = sum(r["insert_count"] for r in results)
    total_rows = sum(r["rows"] for r in results)
    results.append({
        "scope": "total",
        "insert_count": total_inserts,
        "rows": total_rows,
        "rows_per_insert": round(total_rows / max(total_inserts, 1), 1),
        "avg_ms": round(sum(r["avg_ms"] * r["insert_count"] for r in results)
                        / max(total_inserts, 1), 1),
        "p95_ms": max((r["p95_ms"] for r in results), default=0),
        "max_ms": max((r["max_ms"] for r in results), default=0),
        "avg_mem_mib": max((r["avg_mem_mib"] for r in results), default=0),
        "max_mem_mib": max((r["max_mem_mib"] for r in results), default=0),
    })
    errors = ch_json(
        f"""SELECT count() AS errors
            FROM clusterAllReplicas('analytics_cluster', system.query_log)
            WHERE type = 'ExceptionWhileProcessing'
              AND event_time >= toDateTime64('{since}', 3, 'UTC')
              AND event_time <= toDateTime64('{until}', 3, 'UTC')"""
    )[0]["errors"]
    for result in results:
        result["cluster_errors"] = int(errors)
    path = DATA / "e05_inserts.csv"
    write_csv(path, list(results[0]) if results else ["scope"], results)
    print(json.dumps({"since": since, "until": until, "tables": results,
                      "cluster_errors": int(errors)}, indent=2))


def e06(runs: int = 5) -> None:
    ensure_dirs()
    local_symbol = ch("SELECT any(symbol) FROM analytics.equities_prices_local").strip()
    queries = {
        "single_symbol": (
            "SELECT ts, close FROM analytics.equities_prices "
            "WHERE symbol = 'AAPL' ORDER BY ts DESC LIMIT 500"
        ),
        "time_range": (
            "SELECT count(), avg(close) FROM analytics.equities_prices "
            "WHERE ts >= now() - INTERVAL 1 DAY"
        ),
        "minute_avg": (
            "SELECT toStartOfMinute(ts) AS minute, avg(close) "
            "FROM analytics.equities_prices WHERE symbol = 'SYN00' "
            "AND ts >= now() - INTERVAL 1 DAY GROUP BY minute "
            "ORDER BY minute LIMIT 500"
        ),
        "multi_symbol": (
            "SELECT symbol, count() AS n, avg(close) "
            "FROM analytics.equities_prices WHERE ts >= now() - INTERVAL 7 DAY "
            "GROUP BY symbol ORDER BY n DESC LIMIT 20"
        ),
        "indicators_snapshot": (
            "SELECT * FROM analytics.equities_indicators_snapshot LIMIT 100"
        ),
        "indicators_view": (
            "SELECT * FROM analytics.equities_indicators LIMIT 100"
        ),
        "distributed": (
            f"SELECT count() FROM analytics.equities_prices "
            f"WHERE symbol = '{local_symbol}'"
        ),
        "local_shard": (
            f"SELECT count() FROM analytics.equities_prices_local "
            f"WHERE symbol = '{local_symbol}'"
        ),
    }
    results = []
    for label, query in queries.items():
        timings, details = [], []
        error = ""
        for iteration in range(runs):
            marker = f"e06_{label}_{iteration}_{int(time.time() * 1000)}"
            try:
                started = time.perf_counter()
                ch(f"/* {marker} */\n{query}")
                wall_ms = (time.perf_counter() - started) * 1000
                ch("SYSTEM FLUSH LOGS")
                rows = ch_json(
                    f"""SELECT query_duration_ms, read_rows, read_bytes,
                               memory_usage
                        FROM system.query_log
                        WHERE type = 'QueryFinish' AND query LIKE '%{marker}%'
                        ORDER BY event_time DESC LIMIT 1"""
                )
            except Exception as exc:  # record the failure and keep going
                error = f"{type(exc).__name__}: {exc}"[:120]
                break
            detail = rows[0] if rows else {}
            timings.append(wall_ms)
            details.append({
                "server_ms": float(detail.get("query_duration_ms") or 0),
                "rows_read": int(detail.get("read_rows") or 0),
                "bytes_read": int(detail.get("read_bytes") or 0),
                "mem_mib": round(float(detail.get("memory_usage") or 0) / 1048576, 1),
            })
        if not timings:
            results.append({
                "query": label, "runs": 0, "cold_wall_ms": 0,
                "warm_p50_wall_ms": 0, "warm_p50_server_ms": 0,
                "warm_rows_read": 0, "warm_bytes_read": 0,
                "max_mem_mib": 0, "error": error,
            })
            continue
        warm = timings[1:] or timings
        warm_detail = details[1:] or details
        results.append({
            "query": label,
            "runs": len(timings),
            "cold_wall_ms": round(timings[0], 1),
            "warm_p50_wall_ms": round(statistics.median(warm), 1),
            "warm_p50_server_ms": round(statistics.median(
                [d["server_ms"] for d in warm_detail]), 1),
            "warm_rows_read": int(statistics.median(
                [d["rows_read"] for d in warm_detail])),
            "warm_bytes_read": int(statistics.median(
                [d["bytes_read"] for d in warm_detail])),
            "max_mem_mib": max(d["mem_mib"] for d in details),
            "error": "",
        })
    write_csv(DATA / "e06_query_perf.csv", list(results[0]), results)
    print(json.dumps(results, indent=2))


def e10(rate: float = 500, duration: float = 20) -> None:
    ensure_dirs()
    symbol = "ETHUSDT"
    first_ms = None
    wait_lag(threshold=100)
    for run_index in (1, 2):
        start_ms = int(time.time() * 1000)
        if first_ms is None:
            first_ms = start_ms
        command = load_command(rate, duration) + ["--symbol", symbol]
        completed = run(command, timeout=300)
        if completed.returncode != 0:
            raise SystemExit(f"loadgen failed: {completed.stderr[-1000:]}")
        output = completed.stdout
        print(f"run {run_index}: {output.strip().splitlines()[-1] if output.strip() else ''}")
        time.sleep(6)
    end_ms = int(time.time() * 1000)
    start, end = ts_ms(first_ms - 2000), ts_ms(end_ms)
    physical = int(ch_json(
        f"""SELECT count() AS n FROM analytics.crypto_trades
            WHERE symbol = '{symbol}' AND source = 'binance'
              AND ingested_at >= toDateTime64('{start}', 3, 'UTC')
              AND ingested_at <= toDateTime64('{end}', 3, 'UTC')"""
    )[0]["n"])
    logical = ch_json(
        f"""SELECT count() AS n, uniqExact(source, symbol, trade_id) AS keys
            FROM analytics.crypto_trades
            WHERE symbol = '{symbol}' AND source = 'binance'
              AND ingested_at >= toDateTime64('{start}', 3, 'UTC')
              AND ingested_at <= toDateTime64('{end}', 3, 'UTC')"""
    )[0]
    keys = int(logical["keys"])
    final = int(ch_json(
        f"""SELECT count() AS n FROM analytics.crypto_trades FINAL
            WHERE symbol = '{symbol}' AND source = 'binance'
              AND ingested_at >= toDateTime64('{start}', 3, 'UTC')
              AND ingested_at <= toDateTime64('{end}', 3, 'UTC')"""
    )[0]["n"])
    result = {
        "symbol": symbol, "rate": int(rate), "duration_s": duration,
        "physical_rows": physical, "unique_keys": keys, "final_rows": final,
        "duplicate_rows": physical - keys,
        "duplicate_pct": round((physical - keys) / max(physical, 1) * 100, 2),
    }
    write_csv(DATA / "e10_dedup.csv", list(result), [result])
    print(json.dumps(result, indent=2))


def self_check() -> None:
    assert kafka_total  # function exists
    line = "crypto.trades:0:75970\ncrypto.trades:1:36353\n"
    assert sum(int(x.rsplit(":", 1)[1]) for x in line.splitlines()) == 112323
    assert ts_ms(0) == "1970-01-01 00:00:00.000"
    assert ts_ms(1_700_000_000_123) == "2023-11-14 22:13:20.123"
    stats_line = "taskmanager::123.45%::1.5GiB / 6GiB"
    parts = stats_line.split("::")
    assert parts[0] == "taskmanager" and float(parts[1].rstrip("%")) == 123.45
    text = ('flink_taskmanager_job_task_operator_numRecordsIn{job_name="j",'
            'operator_name="Sink:_ClickHouse",subtask_index="1",} 10.0\n'
            'flink_taskmanager_job_task_operator_numRecordsIn{job_name="j",'
            'operator_name="Sink:_ClickHouse",subtask_index="2",} 5.0\n'
            'flink_taskmanager_job_task_operator_numRecordsIn{job_name="x",'
            'operator_name="Sink:_ClickHouse",subtask_index="3",} 99.0\n')
    assert metric_lines(
        text, "flink_taskmanager_job_task_operator_numRecordsIn",
        job_name="j", operator_name="Sink:_ClickHouse") == 15.0
    print("self-check ok")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("metadata")
    sub.add_parser("self-check")

    run_parser = sub.add_parser("e01e02e03")
    run_parser.add_argument("--rates", nargs="+", type=float,
                            default=[100, 500, 1000, 2000, 5000])
    run_parser.add_argument("--duration", type=float, default=60)
    run_parser.add_argument("--settle", type=float, default=10)

    ramp_parser = sub.add_parser("e04")
    ramp_parser.add_argument("--start", type=float, default=3000)
    ramp_parser.add_argument("--step", type=float, default=3000)
    ramp_parser.add_argument("--max", type=float, default=24000)
    ramp_parser.add_argument("--step-seconds", type=float, default=20)
    ramp_parser.add_argument("--settle", type=float, default=15)
    ramp_parser.add_argument("--generate-data", action="store_true")
    ramp_parser.add_argument("--max-lag", type=float, default=2_000_000)
    ramp_parser.add_argument("--skip-rows", type=int, default=0)

    e05_parser = sub.add_parser("e05")
    e05_parser.add_argument("--since-ms", type=int, default=None)
    e05_parser.add_argument("--until-ms", type=int, default=None)

    e06_parser = sub.add_parser("e06")
    e06_parser.add_argument("--runs", type=int, default=5)

    e10_parser = sub.add_parser("e10")
    e10_parser.add_argument("--rate", type=float, default=500)
    e10_parser.add_argument("--duration", type=float, default=20)

    args = parser.parse_args()
    if args.command == "metadata":
        metadata()
    elif args.command == "self-check":
        self_check()
    elif args.command == "e01e02e03":
        e01e02e03(args.rates, args.duration, args.settle)
    elif args.command == "e04":
        e04(args.start, args.step, args.max, args.step_seconds, args.settle,
            args.generate_data, args.max_lag, args.skip_rows)
    elif args.command == "e05":
        e05(args.since_ms, args.until_ms)
    elif args.command == "e06":
        e06(args.runs)
    elif args.command == "e10":
        e10(args.rate, args.duration)


if __name__ == "__main__":
    sys.exit(main())
