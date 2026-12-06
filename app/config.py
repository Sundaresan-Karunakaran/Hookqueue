from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

_ROOT_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"


class Settings(BaseSettings):
    """Application configuration loaded from environment variables and .env."""

    model_config = SettingsConfigDict(
        env_file=(_ROOT_ENV_FILE, ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str

    # Worker settings
    worker_id_prefix: str = "worker"
    worker_batch_size: int = 25
    worker_concurrency: int = 20
    worker_poll_interval_seconds: float = 0.5

    # TODO: Implment a heartbeat mechanism to increase lease timing dynamically
    worker_lease_seconds: int = 120
    reaper_interval_seconds: float = 15.0

    # Retry & delivery settings
    default_max_attempts: int = 5
    default_timeout_seconds: int = 10
    retry_base_delay_seconds: float = 5.0
    retry_max_delay_seconds: float = 3600.0
    max_response_body_chars: int = 4096
    inbound_signature_tolerance_seconds: int = 300


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
