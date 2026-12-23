"""FastAPI entrypoint for Meko-Tx."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from meko_tx.api.routes.commits import router as commits_router
from meko_tx.api.routes.health import router as health_router
from meko_tx.api.routes.invalidations import router as invalidations_router
from meko_tx.api.routes.reports import router as reports_router
from meko_tx.api.routes.runs import router as runs_router
from meko_tx.api.routes.search import router as search_router
from meko_tx.config import settings
from meko_tx.db.engine import db
from meko_tx.logging import configure_logging, get_logger
from meko_tx.meko.client import build_meko_client

log = get_logger(__name__)

TIMELINE_DIR = Path(__file__).resolve().parent / "timeline"


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    await db.open()
    meko = build_meko_client()
    app.state.db = db
    app.state.meko = meko
    log.info("app.started", meko_mode=settings.MEKO_MODE)
    try:
        yield
    finally:
        await meko.close()
        await db.close()
        log.info("app.stopped")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Meko-Tx",
        version="0.1.0",
        description=(
            "Transactional shared-context governance for multi-agent coding workflows. "
            "Records reads, rejects stale commits, quarantines impacted work, and publishes corrective lessons to Meko."
        ),
        lifespan=lifespan,
    )

    app.include_router(health_router)
    app.include_router(runs_router)
    app.include_router(search_router)
    app.include_router(commits_router)
    app.include_router(invalidations_router)
    app.include_router(reports_router)

    # Minimal timeline UI (static).
    if TIMELINE_DIR.exists():
        app.mount("/timeline/static", StaticFiles(directory=str(TIMELINE_DIR)), name="timeline-static")

        @app.get("/timeline", include_in_schema=False)
        async def timeline_page() -> FileResponse:
            return FileResponse(TIMELINE_DIR / "index.html")

    return app


def run() -> None:
    uvicorn.run(
        "meko_tx.main:create_app",
        factory=True,
        host=settings.APP_HOST,
        port=settings.APP_PORT,
        log_level=settings.LOG_LEVEL.lower(),
        reload=settings.APP_ENV == "development",
    )


if __name__ == "__main__":
    run()
