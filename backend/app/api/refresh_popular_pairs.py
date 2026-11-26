from fastapi import APIRouter, HTTPException, Request

from ..schemas import RefreshPopularPairsRequest, RefreshPopularPairsResponse
from ..services.popular_pairs_service import CoinMarketCapUnavailableError

router = APIRouter(prefix="/internal", tags=["internal"])


@router.post("/refresh-popular-pairs", response_model=RefreshPopularPairsResponse)
async def refresh_popular_pairs(
    payload: RefreshPopularPairsRequest,
    request: Request,
) -> RefreshPopularPairsResponse:
    try:
        return await request.app.state.popular_pairs_service.refresh_popular_pairs(payload=payload)
    except CoinMarketCapUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
