# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

KlineHub is a standalone market-data service: it tracks instruments on Binance, Bybit, OKX and OANDA, streams live candles, backfills history, and serves normalized klines over HTTP (`/api/*`, `/internal/*`) and WebSocket (`/ws/market`, `/ws/chart`). `README.md` is the authoritative API contract. **When you add or change routes, update README.md in the same change.**

Layout: `backend/` (FastAPI + asyncpg/SQLAlchemy + Redis, Python 3.12), `frontend/` (small Vite/React/Tailwind dashboard, single `src/App.tsx`), `deploy/nginx/` (reverse proxy on `127.0.0.1:8088` routing `/`, `/api/`, `/internal/`, `/ws/`).

## Commands

Tests (run from `backend/`; `pytest.ini` sets `asyncio_mode = auto` and `pythonpath = .`; tests are fully mocked, no DB/Redis/network needed):

```sh
cd backend
PYTHONDONTWRITEBYTECODE=1 ../venv/bin/python -m pytest -q                         # all
../venv/bin/python -m pytest -q tests/test_stream_subscriptions.py               # one file
../venv/bin/python -m pytest -q tests/test_klines_caching.py -k some_test_name   # one test
docker compose exec -T api python -m pytest -q tests/...                         # inside the container
```

Running the stack:

```sh
docker compose up -d --build            # api, frontend, redis, postgres, nginx (needs external networks klinehub_internal, edge)
docker compose up -d --build api        # recreate API after .env changes
docker compose logs --since=10m api
```

The API container bind-mounts `./backend:/app`. Frontend: `cd frontend && npm run dev | build` (no lint/test tooling configured in either project).

Schema / price-basis maintenance (`app/price_basis_migration.py`, `price-basis-worker` service under the `maintenance` profile):

```sh
docker compose run --rm price-basis-worker python -m app.price_basis_migration schema   # fresh DB init / verify
docker compose run --rm price-basis-worker python -m app.price_basis_migration migrate
docker compose run --rm price-basis-worker python -m app.price_basis_migration audit
```

API startup only *verifies* the schema (`verify_price_basis_schema`) and refuses to start if it is incomplete; it never migrates or deletes historical rows. Do not reintroduce startup migrations. New production indexes must be created `CONCURRENTLY` by an operator.

## Architecture

**Wiring** — `app/main.py` constructs singleton services and attaches them to `app.state` (`stream_manager`, `backfill_service`, `realtime_service`, `chart_ws_service`, `popular_pairs_service`, `on_demand_tracking_service`). Routers access them via `request.app.state`. `app/state.py:runtime_state` is a global mutable metrics object surfaced by `/internal/health` and `/internal/stats`. Settings are `pydantic-settings` in `app/config.py` (env vars / `.env`).

**Provider adapters** (`app/exchanges/`) — each provider subclasses `ProviderAdapter` (`base.py`): stream naming/URLs, subscribe/unsubscribe messages and ACK matching, message parsing into kline or price events, REST `fetch_klines`, symbol validation, instrument listing. `registry.get_adapter(exchange, market)` is the single dispatch point; adding a provider/market means an adapter + registry entry + `price_basis.py` entries. Notable differences:
- OANDA has no native kline stream: it streams prices over HTTP and KlineHub builds candles (`OpenCandleService`); canonical interval is `1m`, higher intervals are aggregated. Its instrument list is part of the stream URL, so changes restart that worker.
- Bybit futures MARK has no WS subscription; it is served from REST (with a short Redis open-candle cache) and history repair.
- OKX uses native IDs (`BTC-USDT`, `BTC-USDT-SWAP`) but resolves compact aliases; has a control-request budget and REST rate limiting (`OkxRateLimitError` → HTTP 503).
- Binance `metals` market uses INDEX basis via polling.

**Price basis is part of every identity** — `app/price_basis.py` defines `PriceBasis` (`trade`, `mark`, `mid`, `index`) plus supported/default bases per (exchange, market). Basis is distinct from ingestion `source` (`rest`/`ws`/`aggregation`/`reconciled`). Candle rows, tracked pairs, Redis keys, aggregation, stream subscriptions and WS channels all include `price_basis`; any new key or query must too. Legacy (basis-less) Redis keys are read only as a fallback for the default basis (`CandleService._get_with_legacy_default_fallback`). Note: MARK/TRADE series are not expected to match.

**Storage** — PostgreSQL (`app/models.py`: `tracked_pairs`, `candles`) holds tracked pairs and closed candles. Redis holds open/last/recent candles (`md:kline:{open|last|recent}:{exchange}:{market}:{symbol}:{interval}:{basis}`) plus small lookup caches (`md:kline:intervals:v1:*`, `md:kline:rest-open:v1:*`). `CandleService` is the write path for both WS ingestion and REST backfill.

**`GET /api/klines` flow** (`app/api/klines.py`) — normalize params → resolve basis → resolve symbol (Bybit/OKX) → `AggregationService.pick_best_source_interval` (prefers provider-native history, else aggregates from a smaller stored interval) → `validate_pair` → `OnDemandTrackingService.ensure_pair_tracked` (auto-creates a temporary `source=on_demand` tracked pair that is paused after `auto_stop_at`) → `BackfillService.ensure_range_loaded` (synchronous gap fill from REST) → read or aggregate bars from DB → append open candle. Stages are timed when `KLINES_PROFILING_ENABLED=true`.

**Streaming** (`app/services/stream_manager.py`) — supervisor owning bounded workers (`WS_STREAMS_PER_CONNECTION`). Reloads are *incremental*: each worker has a desired and an upstream-confirmed subscription set; a diff of active tracked pairs sends only subscribe/unsubscribe commands (with ACK correlation) to affected workers. `reload(force=True)` is the only global stop/start. A periodic reconcile (`STREAM_RECONCILE_INTERVAL_SEC`) recovers missed notifications; new pairs and reconnects trigger a coalescing background history-repair loop. Throttles are process-local — don't run multiple collector-owning API processes.

**Realtime fan-out** — `RealtimeService` publishes kline updates to `/ws/market` subscribers and chart sessions; `ChartWebSocketService` implements `/ws/chart` (subscribe/unsubscribe/atomic switch, snapshot, cold-stream warmup via backfill, heartbeat, bounded outbound queues and limits from `chart_ws_*` settings).

**Other services** — `PopularPairsService` (`POST /internal/refresh-popular-pairs`, uses CoinMarketCap listings), `AggregationService` (higher intervals from stored candles, UTC boundaries; helpers in `app/utils/intervals.py`), `ExchangeLimitService` / `runtime_state.record_exchange_http_*` for rate-limit telemetry.

Standalone scripts in `backend/`: `bootstrap_binance_spot_1h.py` (writes directly to PostgreSQL), `validate_bybit_price_bases.py` (MARK vs TRADE side-by-side report).

## Constraints from README

- Downstream consumer CryptoBot relies on omitted-basis Bybit futures requests resolving to MARK; don't change defaults in `_DEFAULT_BASES` without that in mind.
- When benchmarking caches, delete specific keys only — never flush Redis.
