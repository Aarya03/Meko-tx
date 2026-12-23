"""FastAPI dependencies."""

from __future__ import annotations

from meko_tx.db.engine import Database, db
from meko_tx.meko.client import MekoClient


def get_db() -> Database:
    return db


# Meko client is attached to app.state in main.py lifespan.
def get_meko(request) -> MekoClient:  # type: ignore[no-untyped-def]
    return request.app.state.meko
