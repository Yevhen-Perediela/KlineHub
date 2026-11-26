# KlineHub API Reference

KlineHub is a standalone market data service for tracking instruments, streaming live candles, backfilling history, and serving normalized kline data over HTTP and WebSocket.

This document is the primary API reference for the current service implementation.

## 1. Overview

KlineHub provides:

- Historical kline API
- Live market WebSocket feed
- Internal pair management API
- Health and runtime diagnostics
- Persistent candle storage in PostgreSQL
- Open and recent candle cache in Redis

Primary use cases:

- Centralized market data source for multiple internal services
- Reduced direct exchange API usage
- Unified candle model across multiple providers
- Fast replay and warm-cache access for frontend and bots

## 2. Base URL

Default reverse-proxied URL:

```text
http://127.0.0.1:8088
```

Generic form:

```text
http://<host>:8088
```

WebSocket base:

```text
ws://<host>:8088
```

## 3. API Surface

| Prefix | Purpose |
| --- | --- |
| `/health` | Public lightweight health check |
| `/api/*` | Public candle history API |
| `/internal/*` | Internal management and runtime stats |
| `/ws/*` | Real-time WebSocket API |

## 4. Supported Providers

### 4.1 Exchanges and markets

| Exchange | Market values |
| --- | --- |
| `binance` | `spot`, `futures` |
| `bybit` | `spot`, `futures` |
| `okx` | `spot`, `futures` |
| `oanda` | `forex`, `metals`, `stocks` |

### 4.2 Symbol format

| Exchange | Example symbols |
| --- | --- |
| Binance | `BTCUSDT`, `ETHUSDT` |
| Bybit | `BTCUSDT`, `ETHUSDT` |
| OKX | `BTC-USDT`, `BTC-USDT-SWAP` |
| OANDA | `EUR_USD`, `XAU_USD`, `SPX500_USD` |

### 4.3 Supported query intervals

The HTTP kline API accepts the following normalized intervals:

- `1m`
- `3m`
- `5m`
- `15m`
- `30m`
- `1h`
- `2h`
- `4h`
- `6h`
- `12h`
- `1d`
- `3d`
- `1w`
- `1M`

Provider adapters may support only a subset of these intervals natively. In particular, Bybit does not expose native `3d` history in the current adapter; `3d` can only be served if suitable smaller local candles are already available for aggregation.

### 4.4 Provider-specific notes

#### Binance

- Native exchange kline stream
- Direct backfill from exchange REST API
- Supports `spot` and `futures`

#### Bybit

- Native exchange kline stream for `spot`
- Direct backfill from Bybit REST API
- Supports `spot` and `futures`
- Uses separate public WebSocket endpoints per market internally
- Validates and resolves symbols against Bybit `instruments-info`
- Futures history uses Bybit mark-price klines; stored futures candles have `volume=0`
- Bybit native history intervals are `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `12h`, `1d`, `1w`, and `1M`

#### OKX

- Native exchange kline stream for `spot` and `futures`
- Direct backfill from OKX REST API
- Supports `spot` and perpetual swap futures (`market=futures`)
- Uses OKX native instrument IDs internally, for example `BTC-USDT` and `BTC-USDT-SWAP`
- Accepts compact aliases such as `BTCUSDT` on pair creation and kline requests when they resolve unambiguously
- Uses UTC OKX daily, weekly, and monthly candle intervals to match KlineHub UTC aggregation boundaries
- `volume` is always in the base coin, matching other providers. For SWAP (`market=futures`) KlineHub uses OKX `volCcy` (row index 6), not `vol` (contract count); this holds for linear (`BTC-USDT-SWAP`) and inverse (`BTC-USD-SWAP`) swaps. For spot, OKX `vol` (index 5) is already the base coin and is used as-is.

#### OANDA

- No native exchange kline stream in this service
- Streaming is based on live pricing stream and candle construction in KlineHub
- Historical backfill is fetched from OANDA REST candles endpoint
- Canonical ingestion interval is `1m`
- Higher intervals are aggregated from stored `1m` candles

## 5. Data Model

Normalized candle payload returned by the public history API:

```json
{
  "time": 1774379700000,
  "open": 69608.4,
  "high": 69638.3,
  "low": 69603.1,
  "close": 69612.3,
  "volume": 60.691
}
```

Field meanings:

| Field | Type | Description |
| --- | --- | --- |
| `time` | integer | Candle open time in Unix milliseconds |
| `open` | number | Open price |
| `high` | number | High price |
| `low` | number | Low price |
| `close` | number | Close price |
| `volume` | number | Traded volume or provider volume equivalent |

## 6. Authentication

The currently implemented API routes shown in this document do not require request authentication by default.

If you later enable internal gateway protection or token validation at the proxy layer, document that separately for your deployment.

## 7. Public Endpoints

### 7.1 `GET /health`

Lightweight public service health endpoint.

#### Request

```http
GET /health
```

#### Response

```json
{
  "status": "ok",
  "service": "market-data-worker-api",
  "redis": "ok",
  "db": "ok"
}
```

#### Response fields

| Field | Type | Description |
| --- | --- | --- |
| `status` | string | Overall service state: `ok` or `degraded` |
| `service` | string | Service identifier |
| `redis` | string | Redis availability: `ok` or `down` |
| `db` | string | PostgreSQL availability: `ok` or `down` |

#### Example

```bash
curl http://127.0.0.1:8088/health
```

### OANDA account instruments: `GET /api/oanda/instruments`

Returns the instruments available to the configured OANDA account, using the
same account instrument cache as symbol validation (default TTL: 900 seconds).
Optional `market` filter: `forex`, `metals`, or `stocks`.

```bash
curl "https://klinehub.cryptofromzero.com/api/oanda/instruments"
curl "https://klinehub.cryptofromzero.com/api/oanda/instruments?market=metals"
```

Response: `{ "items": [{ "symbol": "XAU_USD", "display_name": "Gold/USD",
"market": "metals", "type": "METAL", "pip_location": -2,
"display_precision": 3, "tradeable": true }], "count": 1 }`.
The example is illustrative; availability depends on the configured account.
Missing OANDA configuration returns HTTP 503; upstream HTTP or network failures
return HTTP 502. Invalid market filters return HTTP 422.

### Binance metal indices: `GET /api/binance/metals`

Returns `{ "items": [...], "count": 4 }` for currently available metal indices.
Discovery checks Binance Futures exchange information and verifies index candles;
the result is cached for 15 minutes. Candidate symbols are `XAUUSDT` (gold),
`XAGUSDT` (silver), `XPTUSDT` (platinum), and `XPDUSDT` (palladium). All four
returned index candles when checked on 2026-10-14; availability is checked at
runtime, rather than assumed. Upstream HTTP/network failures return HTTP 502.

Use `exchange=binance`, `market=metals`, and `price_basis=index` (the default
for this market) with the existing candle, tracked-pair, and chart WebSocket APIs.
These are indicative reference prices in USDT, not spot trades or futures mark
prices. Volume is `0` and trades count is absent. OANDA metals remain separate
under `exchange=oanda`, `price_basis=mid`.

```bash
curl "https://klinehub.cryptofromzero.com/api/binance/metals"
curl "https://klinehub.cryptofromzero.com/api/klines?exchange=binance&market=metals&symbol=XAUUSDT&interval=1h&price_basis=index&limit=500"

curl -X POST "http://127.0.0.1:8088/internal/pairs" \
  -H "Content-Type: application/json" \
  -d '{"exchange":"binance","market":"metals","symbol":"XAUUSDT","interval":"1m","price_basis":"index"}'
```

Existing pause, reactivate, and delete operations apply to these pairs. The Add
pair form includes `metals` and suggests symbols from the discovery endpoint.
Existing Binance `spot` and `futures` still default to traded prices.

History uses `/fapi/v1/indexPriceKlines` with `pair`, `interval`, `startTime`,
`endTime`, and `limit`, through the existing missing-range detection and upsert
logic. All configured intervals (`1m` through `1M`, including `3d`) are supported.
Binance caps each response at 1500 candles. Request weight is 1 below 100 candles,
2 below 500, 5 for 500–1000, and 10 above 1000; the existing configured backfill
limit defaults to 1000. History starts only when Binance began publishing that
index; missing earlier history cannot be reconstructed.

USDⓈ-M has no documented index-kline WebSocket. Within the existing stream
manager, active metal pairs poll the latest three index candles every
`BINANCE_METALS_POLL_INTERVAL_SEC` (default 5 seconds, minimum 1). Each pair and
interval has its own worker; incremental reload starts/stops only the affected
workers. Open candles go to the existing Redis/realtime pipeline and closed
candles to the existing PostgreSQL upsert. Startup/reconnect repairs history
before writing a newer tail, and detected polling gaps use the existing range
backfill. Requests share adapter pacing (minimum 200 ms apart, increased for
heavier backfill pages to cap index traffic at 1200 weight/minute); transient
network/5xx failures retry up to three attempts, and 418/429 honor `Retry-After`.
These limits share the server's Binance IP budget with other Binance markets.

Before starting the updated API against an existing database, expand the two
price-basis CHECK constraints explicitly:

```bash
docker compose run --rm --no-deps api python -m app.price_basis_migration index-schema
```

This idempotent command preserves rows, tables, unique constraints, and indexes.
It uses a short lock timeout when replacing the checks, then validates them
separately while ordinary reads/writes remain possible. Validation may scan the
candle table; rerun if lock acquisition times out. Fresh databases use the
existing `python -m app.price_basis_migration schema` command. Startup verifies
the schema and does not run this migration automatically.

Binance documentation:
[index candles](https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Index-Price-Kline-Candlestick-Data),
[USDⓈ-M market streams](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams).

### 7.2 `GET /api/klines`

Returns normalized historical candles for a given exchange, market, symbol, and interval.

If candles are missing from local storage, KlineHub may fetch and persist the missing history before responding.

#### Request

```http
GET /api/klines
```

#### Query parameters

| Name | Type | Required | Description |
| --- | --- | --- | --- |
| `exchange` | string | Yes | Exchange identifier: `binance`, `bybit`, `okx`, `oanda` |
| `market` | string | Yes | Market identifier for the exchange |
| `symbol` | string | Yes | Instrument symbol |
| `interval` | string | Yes | Requested normalized interval |
| `price_basis` | `trade`, `mark`, `mid` | No | Explicit candle basis; omitted uses the compatibility default below |
| `from` | integer ms | No | Start timestamp in Unix milliseconds |
| `to` | integer ms | No | End timestamp in Unix milliseconds |
| `limit` | integer | No | Maximum number of returned bars, `1..5000`, default `500` |

#### Behavior

- `exchange` is normalized to lowercase.
- `market` is normalized to lowercase.
- `symbol` is normalized to uppercase.
- Bybit and OKX symbols are resolved against provider instruments before lookup; invalid symbols return `400`.
- Unsupported intervals return an empty payload with `noData=true`.
- If `to` is omitted, the API uses the current interval open time.
- If `from` is omitted, the API calculates a backward window based on `limit`.
- Closed historical candles are served from PostgreSQL.
- Missing historical ranges are backfilled from the provider and stored.
- The resolved basis is returned once at response level as `price_basis`.
- If the requested pair is not actively tracked, KlineHub creates or resumes an `on_demand` tracked pair for a limited time.
- On-demand tracking is extended on repeated requests and is paused automatically after `ON_DEMAND_TRACKING_TTL_DAYS`.
- Auto-pausing an on-demand pair stops live streaming only; stored candles remain in PostgreSQL and Redis.
- If an open candle exists in Redis for the requested interval, it is appended or replaces the same timestamp in the response.

#### Candle metadata

Each REST bar and chart WebSocket candle includes additive `is_closed` and
`volume_available` fields. Both can be `true`, `false`, or `null` (unknown).
`is_closed` reports confirmed finality, not merely an elapsed interval. REST
returns `true` only for stored native OANDA 1m history: those bars are either
provider-complete or closed by the local tick-candle rollover. Aggregated bars,
other historical sources, and current bars return `null`: storage flags alone
are insufficient because some history adapters infer them from the clock.

Chart updates forward authoritative exchange close flags, or OANDA's local
rollover flag. Binance index polling infers its internal flag from time, so
its public status is `null`. Redis snapshots do not retain the status and
therefore also report `null`.

`volume` remains numeric for existing clients. `volume_available=false` marks
synthetic volume for Binance index and Bybit mark feeds, and OANDA live tick
candles. For OANDA REST bars and snapshots it is `null`, since stored provider
tick volume and synthetic live values cannot be reliably distinguished. Bybit
trade history and snapshots also report `null`: a live event without volume
may have been stored as zero. Live Bybit trade events report availability from
the event itself. A zero with `volume_available=true` remains a real zero.

#### Aggregation behavior

- Binance, Bybit, and OKX can provide direct native intervals for backfill where the provider adapter supports the requested interval.
- Bybit futures MARK backfill reads `/v5/market/mark-price-kline`; TRADE backfill reads `/v5/market/kline?category=linear`.
- Bybit spot backfill reads trade candles from `/v5/market/kline`.
- OKX backfill reads candles from `/api/v5/market/history-candles`; recent/open candles may read from `/api/v5/market/candles`.
- OANDA stores canonical `1m` candles and higher intervals are aggregated from them.
- If a smaller source interval already exists locally and can be aggregated to the target interval, KlineHub may serve aggregated data from stored candles.

#### Success response

```json
{
  "bars": [
    {
      "time": 1774379700000,
      "open": 69608.4,
      "high": 69638.3,
      "low": 69603.1,
      "close": 69612.3,
      "volume": 60.691
    }
  ],
  "price_basis": "mark",
  "noData": false
}
```

#### Response fields

| Field | Type | Description |
| --- | --- | --- |
| `bars` | array | Array of normalized candle objects |
| `price_basis` | string | Resolved basis for every bar in the response |
| `noData` | boolean | `true` when no candles are available |

#### Price basis defaults and validation

| Exchange | Market | Omitted | Explicitly supported |
| --- | --- | --- | --- |
| Bybit | spot | `trade` | `trade` |
| Bybit | futures | `mark` | `mark`, `trade` |
| OKX | spot, futures | `trade` | `trade` |
| Binance | spot, futures | `trade` | `trade` |
| OANDA | forex, metals, stocks | `mid` | `mid` |

Unsupported explicit combinations return `400`; they never fall back silently. Existing Bybit futures requests that omit `price_basis` remain MARK requests.

```bash
# Legacy and explicit MARK are equivalent
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1d"
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1d&price_basis=mark"

# Independent traded-price series
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1d&price_basis=trade"
```

#### Example: Binance futures

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=binance&market=futures&symbol=BTCUSDT&interval=1h&limit=100"
```

#### Example: Binance spot

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=binance&market=spot&symbol=ETHUSDT&interval=1d&limit=30"
```

#### Example: Bybit futures

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1h&limit=100"
```

#### Example: Bybit spot

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=spot&symbol=BTCUSDT&interval=1h&limit=100"
```

#### Example: OKX futures

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=okx&market=futures&symbol=BTC-USDT-SWAP&interval=1h&limit=100"
```

#### Example: OKX spot

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=okx&market=spot&symbol=BTC-USDT&interval=1h&limit=100"
```

#### Example: OANDA forex

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=oanda&market=forex&symbol=EUR_USD&interval=1h&limit=100"
```

#### Example: OANDA metals

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=oanda&market=metals&symbol=XAU_USD&interval=1h&limit=100"
```

#### Example: explicit range

```bash
curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1h&from=1710000000000&to=1710500000000&limit=200"
```

#### Empty response example

```json
{
  "bars": [],
  "noData": true
}
```

## 8. Internal Endpoints

Internal endpoints are used for runtime control, tracking, recovery, and observability.

### 8.1 `GET /internal/health`

Returns detailed runtime health, WebSocket state, and last event metadata.

#### Request

```http
GET /internal/health
```

#### Response example

```json
{
  "status": "ok",
  "redis": "ok",
  "db": "ok",
  "ws": "connected",
  "ws_connected": true,
  "ws_connecting": false,
  "ws_reconnect_count": 1,
  "active_streams_count": 2,
  "tracked_pairs_total": 2,
  "tracked_pairs_active": 2,
  "candles_persisted_total": 13,
  "ws_last_error": null,
  "ws_last_message_at": "2026-04-09T11:18:54.112345Z",
  "ws_connected_at": "2026-04-09T11:10:00.003210Z",
  "last_kline_event": {},
  "last_persisted_candle": {}
}
```

#### Response fields

| Field | Type | Description |
| --- | --- | --- |
| `status` | string | Overall internal health status |
| `redis` | string | Redis status |
| `db` | string | Database status |
| `ws` | string | WebSocket connectivity summary |
| `ws_connected` | boolean | Whether worker streams are connected |
| `ws_connecting` | boolean | Whether the stream manager is reconnecting |
| `ws_reconnect_count` | integer | Number of reconnect attempts since startup |
| `active_streams_count` | integer | Number of currently active tracked stream subscriptions |
| `tracked_pairs_total` | integer | Total tracked pairs |
| `tracked_pairs_active` | integer | Active tracked pairs |
| `candles_persisted_total` | integer | Count of persisted closed candles since runtime started |
| `ws_last_error` | string or null | Last stream-layer error |
| `ws_last_message_at` | datetime or null | Timestamp of last received market event |
| `ws_connected_at` | datetime or null | Timestamp when current stream session connected |
| `last_kline_event` | object or null | Last processed event payload |
| `last_persisted_candle` | object or null | Last persisted closed candle metadata |

#### Example

```bash
curl http://127.0.0.1:8088/internal/health
```

### 8.2 `GET /internal/stats`

Returns summarized runtime counters and storage availability.

#### Request

```http
GET /internal/stats
```

#### Response example

```json
{
  "tracked_pairs_total": 3,
  "tracked_pairs_active": 2,
  "tracked_pairs_paused": 1,
  "redis_ok": true,
  "db_ok": true,
  "active_streams_count": 2,
  "ws_connected": true,
  "ws_reconnect_count": 0,
  "candles_persisted_total": 5412
}
```

#### Example

```bash
curl http://127.0.0.1:8088/internal/stats
```

### 8.3 `GET /internal/pairs`

Returns all tracked pairs in the system.

#### Request

```http
GET /internal/pairs
```

#### Response example

```json
{
  "items": [
    {
      "id": 1,
      "exchange": "bybit",
      "market": "futures",
      "symbol": "BTCUSDT",
      "interval": "1h",
      "price_basis": "mark",
      "status": "active",
      "source": "api",
      "priority": 100,
      "created_at": "2026-04-09T11:00:00.000000",
      "updated_at": "2026-04-09T11:00:00.000000"
    }
  ],
  "count": 1
}
```

#### Example

```bash
curl http://127.0.0.1:8088/internal/pairs
```

### 8.4 `POST /internal/pairs`

Creates a new tracked pair or reactivates an existing one.

On success, KlineHub validates the instrument, runs recent backfill, and reloads the stream manager.

#### Request

```http
POST /internal/pairs
Content-Type: application/json
```

#### Body schema

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `exchange` | string | Yes | - | `binance`, `bybit`, `okx`, `oanda` |
| `market` | string | Yes | - | Exchange market |
| `symbol` | string | Yes | - | Instrument symbol; Bybit accepts canonical symbol or matching `displayName` alias |
| `interval` | string | No | `1h` | Tracked interval |
| `price_basis` | string or null | No | Provider/market default | `trade`, `mark`, or `mid`; unsupported combinations return `400` |
| `source` | string | No | `api` | Source marker for bookkeeping |
| `priority` | integer | No | `100` | Internal priority field |
| `auto_stop_at` | datetime or null | No | `null` | Auto-pause time for on-demand tracked pairs |
| `backfill_limit` | integer | No | `null` | Recent backfill size, max `1000` |

#### Request example: Bybit futures

```json
{
  "exchange": "bybit",
  "market": "futures",
  "symbol": "BTCUSDT",
  "interval": "1h",
  "backfill_limit": 300
}
```

#### Request example: Bybit spot

```json
{
  "exchange": "bybit",
  "market": "spot",
  "symbol": "BTCUSDT",
  "interval": "1h",
  "backfill_limit": 300
}
```

#### Request example: OANDA forex

```json
{
  "exchange": "oanda",
  "market": "forex",
  "symbol": "EUR_USD",
  "interval": "1m",
  "backfill_limit": 300
}
```

#### OANDA constraint

Tracked OANDA pairs must use canonical ingestion interval `1m`.

#### Response example

```json
{
  "id": 3,
  "exchange": "bybit",
  "market": "futures",
  "symbol": "BTCUSDT",
  "interval": "1h",
  "status": "active",
  "source": "api",
  "priority": 100,
  "auto_stop_at": null,
  "created_at": "2026-04-09T11:30:00.000000",
  "updated_at": "2026-04-09T11:30:00.000000"
}
```

#### Example

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{
    "exchange": "bybit",
    "market": "futures",
    "symbol": "BTCUSDT",
    "interval": "1h",
    "backfill_limit": 300
  }'
```

### 8.5 `POST /internal/pairs/{exchange}/{market}/{symbol}/{interval}/pause`

Marks a tracked pair as paused and reloads streaming workers.

#### Request

```http
POST /internal/pairs/{exchange}/{market}/{symbol}/{interval}/pause
```

#### Path parameters

| Name | Description |
| --- | --- |
| `exchange` | Exchange identifier |
| `market` | Market identifier |
| `symbol` | Symbol, path value should match stored symbol |
| `interval` | Tracked interval |

#### Example

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs/bybit/futures/BTCUSDT/1h/pause
```

### 8.6 `POST /internal/pairs/{exchange}/{market}/{symbol}/{interval}/resume`

Reactivates a paused pair, repairs missing history, and reloads stream workers.

#### Request

```http
POST /internal/pairs/{exchange}/{market}/{symbol}/{interval}/resume
```

#### Example

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs/bybit/futures/BTCUSDT/1h/resume
```

### 8.7 `DELETE /internal/pairs/{exchange}/{market}/{symbol}/{interval}`

Deletes a tracked pair and reloads stream workers.

#### Request

```http
DELETE /internal/pairs/{exchange}/{market}/{symbol}/{interval}
```

#### Success response

```json
{
  "ok": true,
  "deleted": true
}
```

#### Example

```bash
curl -X DELETE http://127.0.0.1:8088/internal/pairs/bybit/futures/BTCUSDT/1h
```

### 8.8 `POST /internal/refresh-popular-pairs`

Refreshes tracked pairs from ranked crypto bases and curated OANDA instruments.

For Bybit, the service fetches `spot` and `futures` instruments from Bybit `instruments-info`, filters active `Trading` instruments by quote coin, matches them to CoinMarketCap-ranked base assets, then adds, resumes, pauses, or deletes tracked pairs according to the selected mode.

The CoinMarketCap base ranking is fetched **once** and stored in `COINMARKETCAP_CACHE_PATH` (default `data/coinmarketcap_top_bases.json`, i.e. `backend/data/` on the host via the bind mount). Later refreshes reuse the stored ranking and do not call CoinMarketCap unless `refresh_coinmarketcap=true` is sent. If an explicit refresh fails (e.g. HTTP 429), the stored ranking is kept and used. If there is no stored ranking and CoinMarketCap is unavailable, the endpoint returns `503`.

#### Request

```http
POST /internal/refresh-popular-pairs
Content-Type: application/json
```

#### Body schema

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `dry_run` | boolean | `false` | Preview changes without applying them |
| `mode` | string | `pause` | What to do with stale tracked pairs: `pause` or `delete` |
| `refresh_coinmarketcap` | boolean | `false` | Re-fetch the CoinMarketCap ranking instead of using the stored one (falls back to the stored one on failure) |
| `crypto_interval` | string | `1h` | Interval for Binance, Bybit, and OKX tracked pairs |
| `oanda_interval` | string | `1m` | OANDA tracked interval; must be `1m` |
| `bybit.quotes` | array | `["USDT", "USDC"]` | Quote coins accepted for Bybit candidates |
| `bybit.spot_base_limit` | integer | `100` | CoinMarketCap top-base limit for Bybit spot |
| `bybit.futures_base_limit` | integer | `100` | CoinMarketCap top-base limit for Bybit futures |
| `okx.quotes` | array | `["USDT", "USDC"]` | Quote coins accepted for OKX candidates |
| `okx.spot_base_limit` | integer | `100` | CoinMarketCap top-base limit for OKX spot |
| `okx.futures_base_limit` | integer | `100` | CoinMarketCap top-base limit for OKX futures |

#### Request example: Bybit-focused dry run

```bash
curl -X POST http://127.0.0.1:8088/internal/refresh-popular-pairs \
  -H 'Content-Type: application/json' \
  -d '{
    "dry_run": true,
    "mode": "pause",
    "crypto_interval": "1h",
    "bybit": {
      "quotes": ["USDT", "USDC"],
      "spot_base_limit": 50,
      "futures_base_limit": 50
    },
    "okx": {
      "quotes": ["USDT", "USDC"],
      "spot_base_limit": 50,
      "futures_base_limit": 50
    }
  }'
```

#### Response example

```json
{
  "ok": true,
  "dry_run": true,
  "mode": "pause",
  "summary": {
    "desired_total": 1,
    "current_total": 0,
    "to_add": 1,
    "to_resume": 0,
    "to_pause": 0,
    "to_delete": 0,
    "unchanged": 0,
    "failed": 0,
    "reload_triggered": false
  },
  "groups": {
    "bybit_spot": {
      "desired": 1,
      "added": 1,
      "resumed": 0,
      "paused": 0,
      "deleted": 0,
      "unchanged": 0
    }
  },
  "added": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1h",
      "action": "add",
      "reason": "cmc top base BTC rank=1",
      "status": null,
      "error": null,
      "group": "bybit_spot"
    }
  ],
  "resumed": [],
  "paused": [],
  "deleted": [],
  "unchanged": [],
  "failed_items": []
}
```

## 9. WebSocket API

### 9.1 `WS /ws/market`

Real-time subscription endpoint for normalized candle updates.

#### Endpoint

```text
ws://127.0.0.1:8088/ws/market
```

#### Connection behavior

After connect, the server immediately sends:

```json
{
  "type": "connected",
  "message": "market realtime websocket connected"
}
```

#### Client message schema

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `action` | string | Yes | `subscribe` or `unsubscribe` |
| `exchange` | string | Yes | Exchange identifier |
| `market` | string | Yes | Market identifier |
| `symbol` | string | Yes | Symbol |
| `interval` | string | Yes | Interval |
| `price_basis` | string | No | Resolved with the same defaults as `/api/klines` |

#### Subscribe example

```json
{
  "action": "subscribe",
  "exchange": "bybit",
  "market": "spot",
  "symbol": "BTCUSDT",
  "interval": "1h",
  "price_basis": "trade"
}
```

#### Unsubscribe example

```json
{
  "action": "unsubscribe",
  "exchange": "bybit",
  "market": "spot",
  "symbol": "BTCUSDT",
  "interval": "1h"
}
```

#### Subscribe acknowledgment

```json
{
  "type": "subscribed",
  "channel": "kline:bybit:spot:BTCUSDT:1h:trade",
  "price_basis": "trade"
}
```

#### Unsubscribe acknowledgment

```json
{
  "type": "unsubscribed",
  "channel": "kline:bybit:spot:BTCUSDT:1h:trade",
  "price_basis": "trade"
}
```

#### Error responses

Invalid JSON:

```json
{
  "type": "error",
  "message": "invalid json"
}
```

Unsupported action:

```json
{
  "type": "error",
  "message": "unsupported action"
}
```

Missing fields:

```json
{
  "type": "error",
  "message": "exchange, market, symbol, interval are required"
}
```

#### Quick test with `wscat`

```bash
wscat -c ws://127.0.0.1:8088/ws/market
```

Then send:

```json
{"action":"subscribe","exchange":"bybit","market":"spot","symbol":"BTCUSDT","interval":"1h"}
```

#### Bybit realtime note

Bybit spot TRADE and Bybit futures TRADE use native kline events. Bybit futures MARK remains REST-backed and is never updated from the public linear `kline.*` topic. A MARK subscription can receive REST-backed snapshots/history but no fabricated native MARK stream is introduced.

### 9.2 `WS /ws/chart`

UI-optimized realtime chart endpoint. Each stream accepts optional `price_basis`; omitted values use the canonical compatibility default. Channels and sequence counters include the resolved basis, so MARK and TRADE cannot cross-deliver or share sequence state.

Use this endpoint when a frontend wants one long-lived WebSocket connection and fast symbol/timeframe switching without reconnecting.

#### Endpoint

```text
ws://127.0.0.1:8088/ws/chart
```

#### Connection response

```json
{
  "type": "connected",
  "protocol": "chart-v1",
  "message": "chart realtime websocket connected"
}
```

#### Subscribe

```json
{
  "action": "subscribe",
  "request_id": "req-101",
  "streams": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m"
    }
  ]
}
```

Acknowledgement:

```json
{
  "type": "subscribed",
  "request_id": "req-101",
  "streams": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m",
      "channel": "kline:bybit:spot:BTCUSDT:1m"
    }
  ]
}
```

Duplicate subscribe is idempotent.

#### Unsubscribe

```json
{
  "action": "unsubscribe",
  "request_id": "req-102",
  "streams": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m"
    }
  ]
}
```

Acknowledgement:

```json
{
  "type": "unsubscribed",
  "request_id": "req-102",
  "streams": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m",
      "channel": "kline:bybit:spot:BTCUSDT:1m"
    }
  ]
}
```

Unsubscribing an inactive stream is accepted and returns the canonical channel.

#### Atomic switch

```json
{
  "action": "switch",
  "request_id": "req-103",
  "unsubscribe": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m"
    }
  ],
  "subscribe": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "ETHUSDT",
      "interval": "1m"
    }
  ]
}
```

Acknowledgement:

```json
{
  "type": "switched",
  "request_id": "req-103",
  "unsubscribed": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "BTCUSDT",
      "interval": "1m",
      "channel": "kline:bybit:spot:BTCUSDT:1m"
    }
  ],
  "subscribed": [
    {
      "exchange": "bybit",
      "market": "spot",
      "symbol": "ETHUSDT",
      "interval": "1m",
      "channel": "kline:bybit:spot:ETHUSDT:1m"
    }
  ]
}
```

The server validates the full switch request before changing the connection subscription set. If any new stream is invalid, no partial switch is applied and existing subscriptions remain active.

#### Snapshot

After a successful `subscribe` or `switch`, the server may send a non-blocking Redis snapshot if an open or last cached candle exists:

```json
{
  "type": "snapshot",
  "request_id": "req-103",
  "stream": {
    "exchange": "bybit",
    "market": "spot",
    "symbol": "ETHUSDT",
    "interval": "1m"
  },
  "data": {
    "time": 1774379700000,
    "open": 3500.1,
    "high": 3501.8,
    "low": 3499.7,
    "close": 3501.2,
    "volume": 18.42
  }
}
```

If Redis has no cached candle, no snapshot message is sent. Full history should still be loaded through `GET /api/klines`.

#### Cold stream warmup

If the stream is not currently active, the endpoint uses the existing on-demand tracked-pair logic. Activation is single-flight per stream, so concurrent clients do not launch duplicate activation jobs.

```json
{
  "type": "warming_up",
  "request_id": "req-104",
  "stream": {
    "exchange": "okx",
    "market": "spot",
    "symbol": "NEW-USDT",
    "interval": "1m"
  }
}
```

When the existing stream manager has been activated/reloaded for that stream:

```json
{
  "type": "stream_ready",
  "request_id": "req-104",
  "stream": {
    "exchange": "okx",
    "market": "spot",
    "symbol": "NEW-USDT",
    "interval": "1m"
  }
}
```

#### Realtime kline update

```json
{
  "type": "kline",
  "stream": {
    "exchange": "bybit",
    "market": "spot",
    "symbol": "BTCUSDT",
    "interval": "1m"
  },
  "channel": "kline:bybit:spot:BTCUSDT:1m",
  "sequence": 123456,
  "data": {
    "time": 1774379700000,
    "open": 69608.4,
    "high": 69638.3,
    "low": 69603.1,
    "close": 69612.3,
    "volume": 60.691
  }
}
```

`sequence` is assigned by the chart WebSocket gateway and is monotonic per channel within the running KlineHub process.

#### Heartbeat

Server ping:

```json
{
  "type": "ping",
  "timestamp": 1774379700000
}
```

Client pong:

```json
{
  "action": "pong",
  "timestamp": 1774379700000
}
```

The server closes idle or unavailable connections after the configured timeout.

#### Error schema

```json
{
  "type": "error",
  "request_id": "req-105",
  "code": "INVALID_SYMBOL",
  "message": "Invalid symbol for bybit spot",
  "details": {
    "exchange": "bybit",
    "market": "spot",
    "symbol": "INVALID"
  }
}
```

Possible `code` values include `INVALID_JSON`, `INVALID_MESSAGE`, `UNSUPPORTED_ACTION`, `INVALID_EXCHANGE`, `INVALID_MARKET`, `INVALID_SYMBOL`, `INVALID_INTERVAL`, `INVALID_STREAM`, `SUBSCRIPTION_LIMIT_EXCEEDED`, and `INTERNAL_ERROR`.

#### Limits

Configured with environment variables:

| Variable | Default | Description |
| --- | ---: | --- |
| `CHART_WS_PING_INTERVAL_SEC` | `20` | Server ping interval |
| `CHART_WS_IDLE_TIMEOUT_SEC` | `60` | Idle timeout before close |
| `CHART_WS_MAX_SUBSCRIPTIONS` | `20` | Max active streams per connection |
| `CHART_WS_MAX_STREAMS_PER_REQUEST` | `20` | Max streams in one message |
| `CHART_WS_OUTBOUND_QUEUE_SIZE` | `100` | Per-connection outbound queue |
| `CHART_WS_MAX_MESSAGE_BYTES` | `65536` | Max inbound JSON message size |

Market updates are dropped when a client is too slow and its outbound queue is full. Acknowledgements and errors are not intentionally dropped.

#### Quick test with `wscat`

```bash
wscat -c ws://127.0.0.1:8088/ws/chart
```

Then send:

```json
{"action":"subscribe","request_id":"req-1","streams":[{"exchange":"bybit","market":"spot","symbol":"BTCUSDT","interval":"1m"}]}
```

Switch without reconnecting:

```json
{"action":"switch","request_id":"req-2","unsubscribe":[{"exchange":"bybit","market":"spot","symbol":"BTCUSDT","interval":"1m"}],"subscribe":[{"exchange":"bybit","market":"spot","symbol":"ETHUSDT","interval":"1m"}]}
```

#### Frontend flow

Recommended UI flow:

1. Open one WebSocket connection to `/ws/chart`.
2. Send `subscribe` for the first selection, then use `switch` for symbol/timeframe changes.
3. In parallel, call `GET /api/klines` for historical bars.
4. Keep realtime `snapshot` and `kline` updates that arrive while the HTTP request is running.
5. After history returns, merge bars by `time`, with realtime data taking precedence for the open candle.
6. Ignore messages whose `request_id` no longer matches the current UI selection.
7. Do not reconnect the WebSocket when changing symbol or interval.

Example TypeScript client:

```ts
type Stream = {
  exchange: string;
  market: string;
  symbol: string;
  interval: string;
};

const ws = new WebSocket("ws://127.0.0.1:8088/ws/chart");
let currentRequestId = "";
let currentStream: Stream = { exchange: "bybit", market: "spot", symbol: "BTCUSDT", interval: "1m" };
const realtimeBars = new Map<number, any>();

ws.onmessage = (event) => {
  const message = JSON.parse(event.data);

  if (message.type === "ping") {
    ws.send(JSON.stringify({ action: "pong", timestamp: message.timestamp }));
    return;
  }

  if (message.request_id && message.request_id !== currentRequestId) {
    return;
  }

  if (message.type === "snapshot" && message.data) {
    realtimeBars.set(message.data.time, message.data);
  }

  if (message.type === "kline") {
    realtimeBars.set(message.data.time, message.data);
  }
};

async function selectStream(next: Stream) {
  const previous = currentStream;
  currentStream = next;
  currentRequestId = crypto.randomUUID();

  ws.send(JSON.stringify({
    action: "switch",
    request_id: currentRequestId,
    unsubscribe: [previous],
    subscribe: [next],
  }));

  const params = new URLSearchParams(next);
  params.set("limit", "500");
  const history = await fetch(`/api/klines?${params}`).then((response) => response.json());

  const merged = new Map<number, any>();
  for (const bar of history.bars) merged.set(bar.time, bar);
  for (const [time, bar] of realtimeBars) merged.set(time, bar);
  return [...merged.values()].sort((a, b) => a.time - b.time);
}
```

## 10. Error Semantics

The service currently mixes framework-native validation responses with direct application exceptions.

Typical outcomes:

| Case | Typical status |
| --- | --- |
| Validation error on query/body | `422 Unprocessable Entity` |
| Missing tracked pair for pause/resume/delete | `404 Not Found` |
| Invalid Bybit or OKX symbol on `/api/klines` or `POST /internal/pairs` | `400 Bad Request` |
| Other invalid provider symbol or unsupported exchange/market | `400` or `500` depending on current exception path |

Because some provider errors are raised directly from service code, production deployments should consider adding a consistent exception mapping layer if you want a fully stable external contract.

## 11. Provider Configuration

### 11.1 General service configuration

Example core environment variables:

```env
POSTGRES_DB=marketdata
POSTGRES_USER=marketdata
POSTGRES_PASSWORD=...
REDIS_URL=redis://redis:6379/0
DATABASE_URL=postgresql+asyncpg://marketdata:...@postgres:5432/marketdata
APP_ENV=production
APP_NAME=market-data-worker
APP_HOST=0.0.0.0
APP_PORT=8000
COINMARKETCAP_API_KEY=...
ON_DEMAND_TRACKING_TTL_DAYS=2
ON_DEMAND_TRACKING_CLEANUP_INTERVAL_SEC=300
```

### 11.2 Bybit configuration

Optional overrides:

```env
BYBIT_REST_URL=https://api.bybit.com
BYBIT_WS_URL=wss://stream.bybit.com
BYBIT_INSTRUMENTS_CACHE_TTL_SEC=900
```

### 11.3 OKX configuration

Optional overrides:

```env
OKX_REST_URL=https://openapi.okx.com
OKX_WS_BUSINESS_URL=wss://ws.okx.com:8443/ws/v5/business
OKX_INSTRUMENTS_CACHE_TTL_SEC=900
```

OKX requires regional API domains for some accounts. US/AU registrations may need `https://us.okx.com` and EU registrations may need `https://eea.okx.com`.

### 11.4 OANDA configuration

Required for OANDA support:

```env
OANDA_API_TOKEN=...
OANDA_ACCOUNT_ID=...
```

Optional overrides:

```env
OANDA_REST_URL=https://api-fxtrade.oanda.com
OANDA_STREAM_URL=https://stream-fxtrade.oanda.com
OANDA_INSTRUMENTS_CACHE_TTL_SEC=900
OANDA_RECONCILE_INTERVAL_SEC=20
```

## 12. End-to-End Test Recipes

### 12.1 Bybit futures flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"bybit","market":"futures","symbol":"BTCUSDT","interval":"1h","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1h&limit=100"

curl http://127.0.0.1:8088/internal/health
```

### 12.2 Bybit spot flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"bybit","market":"spot","symbol":"BTCUSDT","interval":"1h","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=bybit&market=spot&symbol=BTCUSDT&interval=1h&limit=100"
```

### 12.3 OANDA forex flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"oanda","market":"forex","symbol":"EUR_USD","interval":"1m","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=oanda&market=forex&symbol=EUR_USD&interval=1h&limit=100"
```

### 12.4 OKX futures flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"okx","market":"futures","symbol":"BTC-USDT-SWAP","interval":"1h","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=okx&market=futures&symbol=BTC-USDT-SWAP&interval=1h&limit=100"
```

### 12.5 OKX spot flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"okx","market":"spot","symbol":"BTC-USDT","interval":"1h","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=okx&market=spot&symbol=BTC-USDT&interval=1h&limit=100"
```

### 12.6 OANDA metals flow

```bash
curl -X POST http://127.0.0.1:8088/internal/pairs \
  -H 'Content-Type: application/json' \
  -d '{"exchange":"oanda","market":"metals","symbol":"XAU_USD","interval":"1m","backfill_limit":300}'

curl "http://127.0.0.1:8088/api/klines?exchange=oanda&market=metals&symbol=XAU_USD&interval=1h&limit=100"
```

## 13. Implementation Notes

Important current implementation details:

- `PriceBasis` is a first-class identity (`trade`, `mark`, `mid`) and remains separate from ingestion `source` (`rest`, `ws`, `aggregation`, `reconciled`).
- Candle, tracked-pair, Redis, aggregation, in-memory subscription, and WebSocket channel identities all include `price_basis`.
- Startup verifies the required schema using PostgreSQL catalogs with short timeouts. Schema setup and historical maintenance are explicit commands; startup never classifies or deletes historical rows.
- Legacy Redis keys are read only for the resolved default basis and promoted to canonical basis-aware keys. TRADE never reads a legacy Bybit futures key; legacy aliases can be removed after their normal cache lifetime and a fully basis-aware deployment cycle.
- Tracked symbols are persisted in PostgreSQL.
- Closed candles are persisted in PostgreSQL and cached in Redis.
- Open candles are cached in Redis.
- Stream workers are reloaded after pair create, resume, pause, and delete operations.
- Public `/api/klines` requests auto-start temporary `source=on_demand` tracked pairs when the requested pair is not currently active.
- On-demand tracked pairs are paused after their `auto_stop_at` time; candles already written to storage are retained.
- OANDA reconciliation runs periodically to correct recent candles.

Operational side-by-side verification is available with `backend/validate_bybit_price_bases.py`; it reports MARK/TRADE row counts, timestamp overlap, and OHLC-different overlap bars without assuming the two series should match.

CryptoBot remains unchanged. Its legacy omitted-basis Bybit futures requests therefore continue to resolve to MARK. Before Hamster opts into TRADE, CryptoBot replay and local candle-cache identities must be extended to include the response `price_basis`; candle access must remain through KlineHub.
- Binance streams native exchange kline events directly.
- Bybit spot streams native exchange kline events directly.
- Bybit futures history uses mark-price REST candles; futures WebSocket kline events are currently skipped.
- Bybit instrument metadata is cached in memory for `BYBIT_INSTRUMENTS_CACHE_TTL_SEC`.

## 14. Changelog Guidance

When you add or change routes, update this README in the same change set so the documented contract always matches the deployed API.


## Price-basis maintenance

For a fresh database, initialize the schema before starting the API:

```sh
docker compose run --rm price-basis-worker python -m app.price_basis_migration schema
```

On an already migrated database this command verifies the schema and creates only
`price_basis_maintenance`, a small checkpoint table. Existing indexes, constraints,
column defaults, and historical rows are preserved. Incomplete existing schemas
fail with a description of missing requirements and need operator review. This
command deliberately does not guess legacy semantics or build large indexes.
If a new production unique index is required, an operator must use `CREATE UNIQUE
INDEX CONCURRENTLY` outside a transaction (SQLAlchemy connection isolation level
`AUTOCOMMIT`), verify `pg_index.indisvalid`, and review obsolete unique constraints
before removing them. Never run the former startup migration.

Retire the unsafe legacy migration once, without scanning candles:

```sh
docker compose run --rm price-basis-worker python -m app.price_basis_migration migrate
```

The `legacy-v2-preserve-labels` checkpoint records completion. There is no reliable
original-price provenance in stored rows: ingestion `source` is not a price type.
No historical correction is authorized from exchange defaults alone. Both Bybit
futures MARK and TRADE are valid. OANDA TRADE or unknown exchange/basis combinations
are reported as unverified, not corrected; valid labels cannot prove historical
OHLC semantics. Audit does not detect duplicates or claim to validate OHLC provenance.

Start and stop an independent, throttled audit:

```sh
docker compose --profile maintenance up -d price-basis-worker
docker compose stop price-basis-worker
```

It is opt-in, has no API dependency, and exits after its saved horizon is audited.
It scans at most 1000 IDs per batch, commits checkpoints per batch, waits 2 seconds
between batches, and waits 15 seconds when at least four other client queries are
active or an active query waits on a lock. Lock/query timeouts are 500ms/3s;
timeouts roll back the batch and postpone work. SIGTERM interrupts pauses and
finishes only the current bounded transaction. A session advisory lock prevents
concurrent audit/migration workers. Read-only audit refers to application data:
only checkpoint metadata is written. Unsupported or missing labels are counted,
with up to five row IDs/reasons logged per affected batch.

```sh
docker compose run --rm price-basis-worker python -m app.price_basis_migration audit --batch-size 1000 --delay 2 --busy-delay 15 --max-active 4
```

Progress is available without counting the candle table:

```sql
SELECT * FROM price_basis_maintenance ORDER BY task;
```

`audit-v1:tracked_pairs` and `audit-v1:candles` keep separate last/upper IDs,
inspected/issue totals, completion flags, and update timestamps. Restarts resume
from committed IDs and completed tasks exit without re-reading historical rows.
For an incremental audit of newly ingested rows, after the worker has stopped,
explicitly extend each completed task's horizon (keep `last_id` and totals):

```sql
UPDATE price_basis_maintenance
SET upper_id = COALESCE((SELECT id FROM candles ORDER BY id DESC LIMIT 1), 0),
    completed = false, updated_at = now()
WHERE task = 'audit-v1:candles' AND completed;
UPDATE price_basis_maintenance
SET upper_id = COALESCE((SELECT id FROM tracked_pairs ORDER BY id DESC LIMIT 1), 0),
    completed = false, updated_at = now()
WHERE task = 'audit-v1:tracked_pairs' AND completed;
```

Before deployment stop any old API instance still running the former migration
and confirm its transaction has ended. Take a backup and inspect schema readiness;
startup intentionally refuses missing/nullable basis columns, missing unique/check
constraints, or obsolete unique keys that prevent parallel bases. No automatic
repair can restore provenance or candles already deleted by older migrations.
The load heuristic sees query activity, not disk pressure: tune delays conservatively
and stop the worker if production latency rises.

## OKX SWAP volume repair

Builds before the base-coin volume fix stored OKX SWAP `volume` as a contract
count. After deploying the fix, rewrite stored history from OKX REST and drop
the OKX futures open/last/recent/rest-open Redis keys (pattern delete, never a
flush):

```sh
docker compose run --rm price-basis-worker python -m app.okx_swap_volume_repair plan
docker compose run --rm price-basis-worker python -m app.okx_swap_volume_repair repair --dry-run --symbol BTC-USDT-SWAP --interval 1h
docker compose run --rm price-basis-worker python -m app.okx_swap_volume_repair repair
docker compose run --rm price-basis-worker python -m app.okx_swap_volume_repair redis-only
```

Only the `volume` column of existing rows is changed. The repair is
idempotent (values always come from OKX, never from multiplying stored values),
can be limited with `--symbol` / `--interval`, and can be stopped and re-run.
Rows OKX no longer returns are left unchanged.

## Klines lookup caches and performance verification

`GET /api/klines` uses two small Redis caches. Defaults:

```env
AVAILABLE_INTERVALS_CACHE_TTL_SEC=60
BYBIT_MARK_OPEN_CACHE_TTL_SEC=2
KLINES_PROFILING_ENABLED=true
```

Set either cache TTL to `0` to disable it for comparison. Recreate the API
container after changing environment settings (`docker compose up -d --build api`).
No schema migration, new index, worker, or writer change is required.

| Cache | Key | Expiry |
| --- | --- | --- |
| Closed candle intervals | `md:kline:intervals:v1:{exchange}:{market}:{SYMBOL}:{price_basis}` | 60 seconds; empty results at most 5 seconds |
| Bybit futures MARK REST open | `md:kline:rest-open:v1:{exchange}:{market}:{SYMBOL}:{interval}:{price_basis}` | 2 seconds from REST request start, capped at candle interval end |

Interval misses use one VALUES + EXISTS query over the authoritative supported
interval list, preserving filtering and sorting. Each candidate probes the
existing composite index by exchange, market, symbol, interval, and price basis,
with the closed-candle filter. Unsupported legacy spellings remain excluded.
Discovery
uses TTL refresh, with no per-candle invalidation overhead. WebSocket ingestion
and REST backfill commit via CandleService; on-demand tracking starts those paths.
Aggregation reads candles and does not persist a new interval. The standalone
bootstrap writes directly to PostgreSQL. All these paths are covered by bounded
staleness, without treating tracked_pairs as the candle inventory. A new interval
may remain undiscovered for one cache TTL; an empty inventory refreshes sooner.

MARK REST cache hits require a matching candle timestamp, unexpired absolute
deadline, and finite valid OHLCV. Hits do not extend expiry. Empty/malformed
responses and REST failures are not cached. TRADE continues using its existing
stream cache; OANDA is unchanged. Read transactions are released before interval
cache writes and before the endpoint's MARK open-cache/REST wait.

Per-key asyncio locks double-check Redis after waiting, so concurrent successful
fills within one API process share a single database/REST call. Weak references
remove inactive locks; there is no retained in-memory result cache. Multiple API
processes share Redis results but may each perform a cold fill. On errors, callers
retry the original operation, rather than caching a failure. Redis operations are
bounded to 100ms and log a warning on failure before DB/REST fallback. Other
pre-existing endpoint/collector Redis dependencies remain unchanged.

For reproducible **A–D** comparisons, use a pair with at least 1000 existing
closed candles, enable profiling, and run the same URL against the same deployment.
First measure with both TTLs at `0`, then repeat with defaults. To make the caches
cold, remove only these two example keys (never flush Redis):

```sh
docker compose exec redis redis-cli DEL md:kline:intervals:v1:bybit:futures:BTCUSDT:mark md:kline:rest-open:v1:bybit:futures:BTCUSDT:1h:mark
```

This standard-library script measures one cold request, immediate warm requests,
and concurrent identical requests. Response body reading is included in client
latency; use the existing `klines_timing` JSON logs for individual stage durations.
Repeat the key deletion before running the concurrent phase alone to measure a
cold stampede. Keep tests away from interval rollover for comparable results.

```sh
python3 - <<'PY'
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter, sleep
from urllib.request import urlopen
url = 'http://127.0.0.1:8088/api/klines?exchange=bybit&market=futures&symbol=BTCUSDT&interval=1h&price_basis=mark&limit=1000'
def request(_=None):
    start = perf_counter()
    with urlopen(url, timeout=60) as response:
        response.read()
    return round((perf_counter() - start) * 1000, 3)
print('cold_ms', request())
print('warm_ms', [request() for _ in range(5)])
with ThreadPoolExecutor(max_workers=8) as pool:
    print('concurrent_ms', list(pool.map(request, range(8))))
sleep(2.1)
print('open_expired_ms', request())
sleep(60.1)
print('both_expired_ms', request())
PY
```

For **E**, in staging, use normal tracking/backfill to populate a previously absent
provider-native interval; verify discovery after at most 60 seconds (5 seconds if
inventory was empty). For **F–G**, use focused fault-injection tests so production
Redis and exchange access remain available:

```sh
cd backend
PYTHONDONTWRITEBYTECODE=1 ../venv/bin/python -m pytest -q tests/test_klines_caching.py tests/test_http_price_basis.py tests/test_aggregation_price_basis.py tests/test_bybit_price_basis.py tests/test_redis_price_basis.py
```

These cover expiry/new-interval discovery, concurrent fills, Redis read/write
failure, malformed data, MARK/TRADE separation, rollover, REST failure, and response
compatibility. The original profiling JSON format is unchanged. Compare warm
stage durations against the provided baseline (interval lookup 350–430ms; open
retrieval 190–235ms) and the targets (<10ms each, ideally <100ms total). No production
latency improvement has been measured in this workspace. After diagnosis, disable
`KLINES_PROFILING_ENABLED`; retain or tune the cache TTLs as appropriate.

## On-demand activation and backfill profiling

On-demand tracking still waits for the tracked-pair database commit. New or
reactivated pairs request a managed background stream reload, so HTTP and chart
requests no longer wait for stream shutdown/reconnection. Requests arriving while
a reload is running coalesce into one pending pass; failures are logged and
retried using the existing reconnect delay. Service shutdown cancels and awaits
its reload and activation tasks. A disconnected HTTP waiter does not cancel an
activation shared with other requests. Active manual pairs and on-demand expiry
extension retain their existing behavior.

Stream shutdown cancels the supervisor immediately, interrupting idle or reconnect
sleeps. Normal `reload()` now reconciles subscriptions incrementally, as described
below; global stop/start is available only through `reload(force=True)`.

Enable diagnosis with:

```env
KLINES_PROFILING_ENABLED=true
BACKFILL_PROFILING_ENABLED=true
```

Recreate the API after updating `.env`:

```sh
docker compose up -d --build api
```

The existing `klines_timing` JSON remains unchanged. Additional optional events:

- `on_demand_tracking_timing`: activation lookup, commit, total, outcome, and
  whether a reload was required; shared activations produce one summary.
- `stream_reload_timing`: stop, start, and total for an explicit global fallback. Start means
  supervisor task creation, not completed upstream connection establishment.
- `backfill_timing`: operation, outcome, total, stage durations and call counts.
  It covers range normalization, missing-range SQL, timestamp materialization,
  gap computation, connection release, chunk planning, REST, database upsert/commit,
  Redis writes, and cursor advancement. Recent backfill, tail repair, reconciliation,
  and repair-all also emit operation summaries. Stages aggregate across pages;
  summaries for parent operations include nested work and must not be added together.

New profiling records contain operation names, timings, counts, and exception
class names, without credential values or exception messages. Profiling defaults
to disabled. Backfill query/order/limits, pagination, Redis writes, exceptions,
concurrency, and return values are unchanged. Missing history is still loaded
synchronously for HTTP; an actual slow backfill can therefore still delay the response.
The optimization removes waiting for reload, not waiting for required history.

## Incremental collector subscriptions

Previously, every stream reload stopped all workers, backfill and reconciliation.
Now each worker has a stable ID, a desired subscription set, and an upstream
confirmed set. A serialized diff of active tracked pairs preserves existing worker
assignments, fills available slots, and creates another bounded worker when needed.
An unchanged set sends no subscription commands and restarts no workers.

| Provider | Addition/removal | Reconnect |
| --- | --- | --- |
| Binance spot/futures | `SUBSCRIBE`/`UNSUBSCRIBE`, correlated numeric ACK | Combined URL rebuilt from latest desired set |
| Bybit spot/futures TRADE | `subscribe`/`unsubscribe`, correlated ACK; spot batches of at most 10 topics | Latest desired topics subscribed and acknowledged |
| OKX spot/futures | `subscribe`/`unsubscribe`, ACK required for every argument | Latest desired topics subscribed and acknowledged |
| OANDA MID | Restart only that market/basis HTTP worker because instruments are part of its URL | Latest instrument list; existing open-candle accumulator retained |
| Bybit futures MARK | No WebSocket subscription; existing REST path and history repair | Existing REST implementation unchanged |

Protocol references: [Binance](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Live-Subscribing-Unsubscribing-to-streams),
[Bybit](https://bybit-exchange.github.io/docs/v5/ws/connect),
[OKX](https://app.okx.com/docs-v5/en/),
[OANDA](https://developer.oanda.com/rest-live-v20/pricing-ep/).

Routing removes subscriptions before awaiting unsubscribe ACKs, so late frames
cannot update removed pairs. Subscription changes during connection establishment
are reconciled after the initial connection is ready. Rejected or missing ACKs
trigger only that worker's reconnect with its latest desired set. Independent
workers continue collecting. New tracked pairs (including MARK) and reconnects
request history repair through one coalescing background loop, using the existing
repair-all implementation. Regular subscription changes do not cancel that loop
or OANDA reconciliation. Failed repair requests are retried.

Settings (defaults):

```env
WS_STREAMS_PER_CONNECTION=200
WS_SUBSCRIPTION_ACK_TIMEOUT_SEC=5
STREAM_RECONCILE_INTERVAL_SEC=5
KLINES_PROFILING_ENABLED=false
```

The supervisor also checks tracked pairs every five seconds to recover missed
notifications or cancelled reconciliation. Database sessions close before network
commands. Subscription control messages and connection attempts are throttled
within the collector process. OKX's 480 control requests/hour/connection budget
is retained; exhausting it requests a local reconnect rather than a long wait.
Do not start multiple collector-owning API processes without accounting for shared
IP connection limits: these throttles are process-local. Existing deployments
already run one API process per Compose service.

With `KLINES_PROFILING_ENABLED=true`, `subscription_reconcile_timing` records
`subscription_diff_ms`, `affected_workers`, `added_subscriptions`,
`removed_subscriptions`, `worker_restart_ms`, `websocket_close_ms`,
`dynamic_subscribe_ms`, outcome and total. Restart timing covers stopping and
launching the task, not completion of the new network handshake.
`websocket_close_timing` records the worker ID and actual close duration on every
socket cleanup. The existing `close_timeout=10` remains: a failed worker or final
shutdown may still spend seconds closing, but normal dynamic changes avoid that
handshake entirely. API `klines_timing` and detailed backfill profiling are retained.

Verification after deployment:

```sh
docker compose up -d --build api
docker compose exec -T api python -m pytest -q tests/test_stream_subscriptions.py tests/test_stream_price_basis.py tests/test_on_demand_price_basis.py
docker compose logs --since=10m api | rg 'subscription_reconcile_timing|websocket_close_timing|Worker .*failed'
docker compose exec -T api python -c 'import json, urllib.request; d=json.load(urllib.request.urlopen("http://127.0.0.1:8000/internal/ops")); print(json.dumps(d["stream_workers"], indent=2))'
```

Enable profiling for a controlled canary, record worker IDs, activate one new pair
through the existing client, and verify its candle updates. Confirm one affected
worker, one added subscription, no close event for unaffected workers, and fresh
updates from pre-existing pairs. Pause/expire a test pair and verify removals;
reactivate it and repeat. Check MARK produces history repair without a new public
kline subscription. Disable profiling after diagnosis. OANDA changes necessarily
interrupt the affected market's HTTP connection briefly, and reconnect history
repair preserves the existing REST reconciliation behavior. Empty workers are
removed, but partly filled workers are not globally compacted to avoid interrupting
collection. Production exchange/network timings have not been benchmarked by the
mocked regression suite. No database migration or index change is needed.

### Public instrument catalogue: `GET /api/instruments`

Returns the current provider instrument catalogue for all supported exchange and market combinations. Optional `exchange` and `market` query parameters filter the results; an unsupported exchange or combination returns HTTP 400. For example:

```bash
curl "http://127.0.0.1:8088/api/instruments?exchange=okx&market=futures"
```

The response is `{"items": [...], "count": 1}`. Each item has `exchange`, `market`, the provider's native `symbol`, `base_asset`, `quote_asset`, and boolean `available`. Unavailable instruments are included; assets may be `null` when the provider does not supply them. For OANDA, the asset fields come from the underscore-separated instrument name and its catalogue depends on the configured account. Binance metals are limited to supported index instruments. The existing provider caches determine freshness. An upstream failure returns 502; missing OANDA configuration returns 503, including on an unfiltered request. Filter by another exchange when OANDA is not configured.
