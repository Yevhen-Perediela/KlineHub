import json

import pytest

from app.config import settings
from app.services.popular_pairs_service import (
    CoinMarketCapUnavailableError,
    PopularPairsService,
)


def _service() -> PopularPairsService:
    return PopularPairsService(session_factory=None, backfill_service=None, stream_manager=None)


@pytest.fixture
def cache_path(tmp_path, monkeypatch):
    path = tmp_path / "data" / "cmc.json"
    monkeypatch.setattr(settings, "coinmarketcap_cache_path", str(path))
    return path


def _counting_fetch(service, result):
    calls = {"n": 0}

    async def fetch():
        calls["n"] += 1
        if isinstance(result, Exception):
            raise result
        return list(result)

    service._fetch_coinmarketcap_top_bases = fetch
    return calls


async def test_first_call_fetches_and_stores(cache_path):
    service = _service()
    calls = _counting_fetch(service, ["BTC", "ETH"])

    assert await service._get_top_bases() == ["BTC", "ETH"]
    assert await service._get_top_bases() == ["BTC", "ETH"]
    assert calls["n"] == 1
    assert json.loads(cache_path.read_text())["bases"] == ["BTC", "ETH"]


async def test_stored_ranking_is_used_without_calling_cmc(cache_path):
    cache_path.parent.mkdir(parents=True)
    cache_path.write_text(json.dumps({"bases": ["btc", "sol"]}))
    service = _service()
    calls = _counting_fetch(service, ["ETH"])

    assert await service._get_top_bases() == ["BTC", "SOL"]
    assert calls["n"] == 0


async def test_failed_explicit_refresh_keeps_stored_ranking(cache_path):
    cache_path.parent.mkdir(parents=True)
    cache_path.write_text(json.dumps({"bases": ["BTC"]}))
    service = _service()
    calls = _counting_fetch(service, RuntimeError("429 Too Many Requests"))

    assert await service._get_top_bases(refresh=True) == ["BTC"]
    assert calls["n"] == 1
    assert json.loads(cache_path.read_text())["bases"] == ["BTC"]


async def test_explicit_refresh_replaces_stored_ranking(cache_path):
    cache_path.parent.mkdir(parents=True)
    cache_path.write_text(json.dumps({"bases": ["BTC"]}))
    service = _service()
    _counting_fetch(service, ["ETH", "BTC"])

    assert await service._get_top_bases(refresh=True) == ["ETH", "BTC"]
    assert json.loads(cache_path.read_text())["bases"] == ["ETH", "BTC"]


async def test_no_stored_ranking_and_cmc_down_raises(cache_path):
    service = _service()
    _counting_fetch(service, RuntimeError("429 Too Many Requests"))

    with pytest.raises(CoinMarketCapUnavailableError):
        await service._get_top_bases()


async def test_concurrent_callers_share_one_fetch(cache_path):
    import asyncio

    service = _service()
    calls = _counting_fetch(service, ["BTC"])

    results = await asyncio.gather(*(service._get_top_bases() for _ in range(6)))
    assert all(item == ["BTC"] for item in results)
    assert calls["n"] == 1
