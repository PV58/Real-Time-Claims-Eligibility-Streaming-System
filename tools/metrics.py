from __future__ import annotations

import json
import statistics
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

import typer


app = typer.Typer(no_args_is_help=True)


def parse_ts(s: str) -> datetime:
    # Handles both "Z" and "+00:00" forms.
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s).astimezone(timezone.utc)


@dataclass
class Metrics:
    n: int
    eps: float
    latency_ms_p50: Optional[float]
    latency_ms_p95: Optional[float]
    latency_ms_p99: Optional[float]
    latency_ms_max: Optional[float]


def percentile(values: list[float], p: float) -> float:
    if not values:
        raise ValueError("empty")
    values_sorted = sorted(values)
    k = (len(values_sorted) - 1) * p
    f = int(k)
    c = min(f + 1, len(values_sorted) - 1)
    if f == c:
        return values_sorted[f]
    return values_sorted[f] * (c - k) + values_sorted[c] * (k - f)


def iter_jsonl(path: Path, start_line: int = 0) -> Iterable[dict]:
    with path.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i < start_line:
                continue
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def compute_metrics(
    rows: Iterable[dict],
    *,
    window_seconds: float,
) -> Metrics:
    now = datetime.now(tz=timezone.utc)
    cutoff = now.timestamp() - window_seconds

    in_window = 0
    latencies: list[float] = []

    for r in rows:
        processed_ts = r.get("processed_ts")
        event_ts = r.get("event_ts")
        if not processed_ts or not event_ts:
            continue

        try:
            processed_dt = parse_ts(str(processed_ts))
            event_dt = parse_ts(str(event_ts))
        except Exception:
            continue

        if processed_dt.timestamp() < cutoff:
            continue

        in_window += 1
        latencies.append((processed_dt - event_dt).total_seconds() * 1000.0)

    eps = in_window / window_seconds if window_seconds > 0 else 0.0

    if not latencies:
        return Metrics(
            n=in_window,
            eps=eps,
            latency_ms_p50=None,
            latency_ms_p95=None,
            latency_ms_p99=None,
            latency_ms_max=None,
        )

    return Metrics(
        n=in_window,
        eps=eps,
        latency_ms_p50=percentile(latencies, 0.50),
        latency_ms_p95=percentile(latencies, 0.95),
        latency_ms_p99=percentile(latencies, 0.99),
        latency_ms_max=max(latencies),
    )


@app.command()
def snapshot(
    path: Path = typer.Option(Path("out/curated_events.jsonl"), help="Curated JSONL path."),
    window_seconds: float = typer.Option(30.0, help="Lookback window in seconds."),
):
    """
    One-shot throughput + e2e latency snapshot over the last window.
    """
    m = compute_metrics(iter_jsonl(path), window_seconds=window_seconds)
    print(
        json.dumps(
            {
                "window_seconds": window_seconds,
                "events_in_window": m.n,
                "events_per_second": round(m.eps, 2),
                "e2e_latency_ms_p50": None if m.latency_ms_p50 is None else round(m.latency_ms_p50, 1),
                "e2e_latency_ms_p95": None if m.latency_ms_p95 is None else round(m.latency_ms_p95, 1),
                "e2e_latency_ms_p99": None if m.latency_ms_p99 is None else round(m.latency_ms_p99, 1),
                "e2e_latency_ms_max": None if m.latency_ms_max is None else round(m.latency_ms_max, 1),
            },
            separators=(",", ":"),
        )
    )
    sys.stdout.flush()


@app.command()
def watch(
    path: Path = typer.Option(Path("out/curated_events.jsonl"), help="Curated JSONL path."),
    window_seconds: float = typer.Option(30.0, help="Lookback window in seconds."),
    every_seconds: float = typer.Option(5.0, help="Refresh interval."),
):
    """
    Periodically prints snapshots so you can copy/paste numbers for your resume.
    """
    while True:
        try:
            snapshot(path=path, window_seconds=window_seconds)
        except FileNotFoundError:
            print(json.dumps({"error": "file_not_found", "path": str(path)}))
            sys.stdout.flush()
        time.sleep(every_seconds)


if __name__ == "__main__":
    app()

