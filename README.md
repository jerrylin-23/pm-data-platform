# Prediction market data platform

Live Polymarket order books with a C++20 core and a React dashboard. Python handles capture, storage, and replay. The app reads market data and does not place orders.

## Measured local benchmarks

Measured locally on 2026-10-07 (full methodology and caveats in [bench/CLEAN_SLATE_RESULTS.md](bench/CLEAN_SLATE_RESULTS.md) and [VALIDATION.md](VALIDATION.md)):

| Workload | Result | Conditions / Scope |
|---|---|---|
| C++20 order book (`update + top-10 depth`) | **234,227 updates/s** (`13.671 µs` p99) | 1,000 levels/side; median of 3 runs × 200,000 updates (**12.00×** Python reference) |
| Durable capture-to-processing latency | **27.06 ms p99** (`4.25 ms` p50, `10.13 ms` p95) | 2-minute live Polymarket capture across 8 markets / 16 native books |
| Observed live Polymarket arrival rate | **127.2 book states/s** (`70.5 frames/s`) | Public WebSocket feeds during 120.4 s capture (observed rate, not capacity limit) |
| Fresh-process deterministic replay | **9.28 s** for `8,486` raw records | Recovered all 16 books with matching SHA-256 state hash and record counts |
| In-memory pipeline replay | **3,614 frames/s** | Median of 3 × 1,200-frame runs (excludes disk and Kafka) |

## Run locally

Install Docker with Compose, then run:

```sh
git clone https://github.com/jerrylin-23/pm-data-platform.git
cd pm-data-platform
docker compose -f compose.local.yml up --build -d
```

Open [localhost:8765](http://127.0.0.1:8765). Use **Track a market** to search or paste a Polymarket market or event link. Public Polymarket data needs no API key.

Saved markets and captured data stay in a local Docker volume. Stop the app with:

```sh
docker compose -f compose.local.yml down
```

Stopping keeps your data. Capture stops when the computer sleeps or Docker stops.

## Features

- C++20 price-level books with snapshot and delta updates, ASan/UBSan tested in Linux CI.
- Paired YES/NO depth and shared price charts.
- Binary markets, count ranges, named choices, and sports groups from venue data.
- Raw SQLite capture, sequence-gap stale guards, deterministic replay, and byte-identical JSONL, CSV, and Parquet exports.
- Optional transactional Kafka pipeline with Redpanda, Prometheus, and Grafana.

## Development

Use Python 3.12, a C++20 compiler, and `uv`. The built dashboard is included.

```sh
uv sync --frozen --extra dev
uv run pm serve --port 8765
```

For tests and checks:

```sh
uv run pytest
uv run ruff check src tests bench
```

Use `uv run pm --help` for capture, replay, and export commands. Frontend source is in `dashboard/`.

## Status & known limits

Local research prototype. Sequence-drop stale guards, Kafka worker restart/abort recovery, and deterministic replay are covered by automated tests ([VALIDATION.md](VALIDATION.md)). Live book availability was **81.5%** across sampled checks during the 2-minute run (top-price mismatches trigger resync). Multi-hour storage retention and authenticated live Kalshi capture remain open.

[Benchmarks](bench/CLEAN_SLATE_RESULTS.md) · [Validation](VALIDATION.md) · [CI](https://github.com/jerrylin-23/pm-data-platform/actions/workflows/ci.yml) · [MIT license](LICENSE)
