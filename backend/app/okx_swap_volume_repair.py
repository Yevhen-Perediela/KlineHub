"""Repair stored OKX SWAP candle volume from contracts to base coin.

Older KlineHub builds stored OKX ``vol`` (contract count) for ``*-SWAP``
instruments instead of ``volCcy`` (base coin). This tool re-reads the same
candles from OKX REST (which now parses ``volCcy``) and rewrites only the
``volume`` column of rows that already exist. OHLC, ``source`` and
``trades_count`` are left untouched. Re-running it is safe: values come from
OKX every time, never from multiplying stored values.

Run it only after the volume fix is deployed, otherwise live ingestion keeps
writing contract volume. Afterwards (or with ``redis-only``) it deletes the
OKX futures open/last/recent/rest-open Redis keys by pattern; it never
flushes Redis.

    python -m app.okx_swap_volume_repair plan
    python -m app.okx_swap_volume_repair repair [--symbol BTC-USDT-SWAP] [--interval 1h]
    python -m app.okx_swap_volume_repair redis-only
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
from decimal import Decimal

from sqlalchemy import and_, bindparam, func, select, update

import httpx

from .config import settings
from .db import SessionLocal, engine
from .exchanges.okx import OkxAdapter, OkxRateLimitError
from .models import Candle
from .redis_client import close_redis, get_redis, init_redis
from .utils.intervals import next_interval_open

log = logging.getLogger(__name__)

EXCHANGE = "okx"
MARKET = "futures"
REDIS_PATTERNS = (
    "md:kline:open:okx:futures:*",
    "md:kline:last:okx:futures:*",
    "md:kline:recent:okx:futures:*",
    "md:kline:rest-open:v1:okx:futures:*",
)


async def load_series(symbol: str | None, interval: str | None) -> list[tuple]:
    conditions = [Candle.exchange == EXCHANGE, Candle.market == MARKET, Candle.symbol.like("%-SWAP")]
    if symbol:
        conditions.append(Candle.symbol == symbol.upper())
    if interval:
        conditions.append(Candle.interval == interval)
    stmt = (
        select(
            Candle.symbol,
            Candle.interval,
            Candle.price_basis,
            func.min(Candle.open_time),
            func.max(Candle.open_time),
            func.count(),
        )
        .where(and_(*conditions))
        .group_by(Candle.symbol, Candle.interval, Candle.price_basis)
        .order_by(Candle.symbol, Candle.interval, Candle.price_basis)
    )
    async with SessionLocal() as db:
        return list((await db.execute(stmt)).all())


async def load_linear_unit_contracts() -> set[str]:
    """instIds of linear SWAPs with ctVal == 1: there ``vol`` already equals ``volCcy``,
    so stored volume is correct and the series can be skipped."""
    async with httpx.AsyncClient(timeout=30.0) as client:
        response = await client.get(
            f"{settings.okx_rest_url}/api/v5/public/instruments", params={"instType": "SWAP"}
        )
        response.raise_for_status()
        rows = response.json().get("data") or []
    return {
        str(row["instId"]).upper()
        for row in rows
        if row.get("ctType") == "linear" and row.get("ctVal") and Decimal(str(row["ctVal"])) == 1
    }


async def fetch_window(adapter: OkxAdapter, *, symbol: str, interval: str, basis: str,
                       start: int, end: int, limit: int) -> list[dict]:
    for attempt in range(6):
        try:
            return await adapter.fetch_klines(
                market=MARKET, symbol=symbol, interval=interval, price_basis=basis,
                start_time=start, end_time=end, limit=limit,
            )
        except OkxRateLimitError:
            delay = 2 ** attempt
            log.warning("OKX rate limit for %s %s, retrying in %ss", symbol, interval, delay)
            await asyncio.sleep(delay)
    raise RuntimeError(f"OKX rate limit persisted for {symbol} {interval}")


async def repair_series(adapter: OkxAdapter, stop: asyncio.Event, *, symbol: str, interval: str,
                        basis: str, first_open: int, last_open: int, window: int,
                        dry_run: bool) -> tuple[int, int]:
    updated = 0
    cursor = first_open
    table = Candle.__table__
    series_filter = and_(
        table.c.exchange == EXCHANGE,
        table.c.market == MARKET,
        table.c.symbol == symbol,
        table.c.interval == interval,
        table.c.price_basis == basis,
    )
    stmt = (
        update(table)
        .where(series_filter, table.c.open_time == bindparam("b_open_time"))
        .values(volume=bindparam("b_volume"), updated_at=func.now())
    )
    while cursor <= last_open and not stop.is_set():
        window_end = cursor
        for _ in range(window - 1):
            nxt = next_interval_open(window_end, interval)
            if nxt > last_open:
                break
            window_end = nxt
        events = await fetch_window(
            adapter, symbol=symbol, interval=interval, basis=basis,
            start=cursor, end=next_interval_open(window_end, interval) - 1, limit=window,
        )
        fetched = {
            int(e["open_time"]): Decimal(str(e["volume"]))
            for e in events
            if e.get("is_closed") and cursor <= int(e["open_time"]) <= window_end
        }
        if fetched:
            async with SessionLocal() as db:
                stored = dict((await db.execute(
                    select(table.c.open_time, table.c.volume).where(
                        series_filter, table.c.open_time.in_(list(fetched))
                    )
                )).all())
                params = [
                    {"b_open_time": ot, "b_volume": vol}
                    for ot, vol in fetched.items()
                    if ot in stored and Decimal(stored[ot]) != vol
                ]
                if params and not dry_run:
                    await db.execute(stmt, params)
                    await db.commit()
                updated += len(params)
        cursor = next_interval_open(window_end, interval)
    return updated, cursor


async def clear_redis() -> int:
    await init_redis()
    redis = get_redis()
    deleted = 0
    try:
        for pattern in REDIS_PATTERNS:
            batch: list[str] = []
            async for key in redis.scan_iter(match=pattern, count=500):
                batch.append(key)
                if len(batch) >= 500:
                    deleted += await redis.delete(*batch)
                    batch.clear()
            if batch:
                deleted += await redis.delete(*batch)
    finally:
        await close_redis()
    log.info("Deleted %s OKX futures Redis kline keys", deleted)
    return deleted


async def run(args: argparse.Namespace, stop: asyncio.Event) -> None:
    if args.mode == "redis-only":
        await clear_redis()
        return

    series = await load_series(args.symbol, args.interval)
    total_rows = sum(int(row[5]) for row in series)
    log.info("%s OKX SWAP series, %s stored candles", len(series), total_rows)
    for symbol, interval, basis, first_open, last_open, count in series:
        log.info("  %s %s %s: %s rows, open_time %s..%s", symbol, interval, basis, count, first_open, last_open)
    if args.mode == "plan":
        return

    adapter = OkxAdapter()
    unit_contracts = set() if args.no_skip_unit else await load_linear_unit_contracts()
    for symbol, interval, basis, first_open, last_open, count in series:
        if stop.is_set():
            break
        if symbol.upper() in unit_contracts:
            log.info("Skipping %s %s %s: linear ctVal=1, stored volume already in base coin",
                     symbol, interval, basis)
            continue
        if interval not in OkxAdapter.INTERVAL_MAP:
            log.warning("Skipping %s %s: interval not native on OKX", symbol, interval)
            continue
        updated, _ = await repair_series(
            adapter, stop, symbol=symbol, interval=interval, basis=basis,
            first_open=int(first_open), last_open=int(last_open),
            window=args.window, dry_run=args.dry_run,
        )
        log.info("%s %s %s: %s%s of %s rows changed", symbol, interval, basis,
                 "would update " if args.dry_run else "", updated, count)

    if stop.is_set():
        log.warning("Stopped early; re-run to finish (the repair is idempotent)")
    elif not args.dry_run and not args.keep_redis:
        await clear_redis()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=("plan", "repair", "redis-only"))
    parser.add_argument("--symbol", help="Limit to one OKX SWAP instId, e.g. BTC-USDT-SWAP")
    parser.add_argument("--interval", help="Limit to one stored interval, e.g. 1h")
    parser.add_argument("--window", type=int, default=300, help="Bars per REST window (1..1000)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch from OKX but do not write")
    parser.add_argument("--no-skip-unit", action="store_true",
                        help="Also re-check linear SWAPs with ctVal=1 (normally skipped)")
    parser.add_argument("--keep-redis", action="store_true", help="Do not delete Redis keys afterwards")
    args = parser.parse_args()
    if not 1 <= args.window <= 1000:
        parser.error("--window must be 1..1000")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    try:
        await run(args, stop)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
