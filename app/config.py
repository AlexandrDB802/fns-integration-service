from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Конфигурация сервиса.

    Реальные адреса SOAP-эмулятора и XSD-схемы в репозиторий не коммитятся —
    только через переменные окружения / локальный .env (требование ТЗ).
    """

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "fns-integration-service"
    database_url: str = "sqlite+aiosqlite:///./app.db"
    soap_url: str = ""
    soap_timeout_seconds: float = 15.0

    # Лимит 1 (ТЗ): GetMessageRequest + GetBindPartnerStatusRequest суммарно —
    # не чаще 1 запроса в 5 секунд (общий бакет поллинг-методов).
    poll_shared_interval_seconds: float = 5.0
    # Лимит 2 (ТЗ): не чаще 5 запросов в час по одной активной заявке
    # => минимальный интервал 720 секунд между запросами статуса по заявке.
    app_status_interval_seconds: float = 720.0

    scanner_tick_seconds: float = 2.0
    queue_workers: int = 1

    max_attempts: int = 10
    max_rate_limit_hits: int = Field(default=20, ge=1)
    retry_base_seconds: float = 15.0
    retry_max_seconds: float = 300.0


@lru_cache
def get_settings() -> Settings:
    return Settings()
