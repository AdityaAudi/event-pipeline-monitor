from functools import lru_cache
from typing import Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # aws
    aws_endpoint_url: Optional[str] = None
    aws_default_region: str = "us-east-1"
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"

    # alerts
    slack_webhook_url: Optional[str] = None

    # thresholds
    sqs_depth_threshold: int = 100
    dlq_depth_threshold: int = 1
    lambda_error_rate_threshold: float = 5.0
    lambda_duration_threshold_ms: int = 3000

    # behaviour
    poll_interval_seconds: int = 30
    app_name: str = "Event Pipeline Monitor"
    log_level: str = "INFO"

    # populated by bootstrap.py, can override manually
    monitored_queues: str = ""
    monitored_lambdas: str = ""

    @property
    def is_localstack(self) -> bool:
        return self.aws_endpoint_url is not None

    @property
    def queue_names(self) -> list[str]:
        if not self.monitored_queues:
            return []
        return [q.strip() for q in self.monitored_queues.split(",") if q.strip()]

    @property
    def lambda_names(self) -> list[str]:
        if not self.monitored_lambdas:
            return []
        return [fn.strip() for fn in self.monitored_lambdas.split(",") if fn.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
