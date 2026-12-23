from __future__ import annotations

from fastapi import APIRouter

from meko_tx import __version__
from meko_tx.config import settings
from meko_tx.models.schemas import HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="ok", version=__version__, meko_mode=settings.MEKO_MODE)
