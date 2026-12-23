"""Application configuration (typed, env-driven)."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    APP_ENV: str = "development"
    APP_HOST: str = "0.0.0.0"
    APP_PORT: int = 8080
    LOG_LEVEL: str = "INFO"

    DATABASE_URL: str = "postgresql://yugabyte:yugabyte@localhost:5433/meko_tx"
    DB_POOL_MIN: int = 1
    DB_POOL_MAX: int = 10
    DB_CONNECT_TIMEOUT_SECONDS: int = 10

    MEKO_MODE: Literal["mock", "live"] = "mock"
    MEKO_BASE_URL: str = "https://api.meko.example"
    MEKO_API_KEY: str = ""
    MEKO_MCP_ENDPOINT: str = ""
    MEKO_DEFAULT_DATAPACK_ID: str = "payments-platform"

    OUTBOX_POLL_INTERVAL_SECONDS: float = 2.0
    OUTBOX_BATCH_SIZE: int = 20
    OUTBOX_MAX_ATTEMPTS: int = 8

    STRICT_SOURCE_MAPPING: bool = True

    @property
    def is_live_meko(self) -> bool:
        return self.MEKO_MODE == "live"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
