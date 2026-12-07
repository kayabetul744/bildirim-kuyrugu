import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv("DATABASE_URL", "postgresql://bildirim:bildirim@localhost:5432/bildirim")
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    stream: str = "events"
    dead_stream: str = "events:dead"
    group: str = "notifiers"
    max_attempts: int = 5
    # n. denemeden sonra bekleme: taban * 2^(n-1) → 1, 2, 4, 8 saniye
    retry_base_ms: int = 1000


settings = Settings()
