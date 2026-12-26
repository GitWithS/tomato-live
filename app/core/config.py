"""Application settings loaded from environment variables (12-factor)."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

INSECURE_DEV_SECRET = "dev-only-change-me"  # noqa: S105 - placeholder, rejected in production


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Tomato Live — Intelligent Delivery Orchestration Engine"
    app_version: str = "0.0.1"
    app_env: Literal["local", "test", "production"] = "local"
    log_level: str = "INFO"

    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato"
    db_pool_size: int = Field(default=10, ge=1, le=50)
    db_max_overflow: int = Field(default=5, ge=0, le=50)
    redis_url: str = "redis://localhost:6379/0"

    jwt_secret: str = INSECURE_DEV_SECRET
    jwt_issuer: str = "tomato-live"
    jwt_ttl_seconds: int = Field(default=7 * 24 * 3600, ge=60, le=30 * 24 * 3600)
    payment_webhook_secret: str = "whsec_aiopen_r2_test"  # noqa: S105 - value mandated by the brief
    webhook_tolerance_seconds: int = Field(default=300, ge=30, le=3600)
    auto_accept_on_payment: bool = False
    eval_enabled: bool = False

    health_check_timeout_seconds: float = Field(default=2.0, gt=0, le=10)

    # Background worker (app/jobs/worker.py)
    worker_concurrency: int = Field(default=4, ge=1, le=32)
    worker_poll_seconds: float = Field(default=0.5, gt=0, le=30)
    job_lease_seconds: float = Field(default=30.0, ge=5, le=600)
    presence_sweep_seconds: int = Field(default=10, ge=1, le=60)

    # Live order tracking over SSE (app/tracking, ADR-0011)
    tracking_listen_enabled: bool = True  # LISTEN for wake-ups; off = safety polling only
    tracking_max_streams: int = Field(default=500, ge=1, le=10_000)  # per API process
    tracking_max_stream_seconds: float = Field(default=1800.0, gt=0, le=24 * 3600)
    tracking_heartbeat_seconds: float = Field(default=15.0, gt=0, le=120)
    tracking_poll_seconds: float = Field(default=5.0, gt=0, le=120)  # ONE shared safety poll per process
    tracking_send_timeout_seconds: float = Field(default=30.0, gt=0, le=600)  # slow-client cut-off

    # ETA estimates (app/eta, ADR-0014): distance and an assumed speed; no traffic data.
    eta_rider_speed_kmh: float = Field(default=20.0, gt=0, le=120)
    eta_road_factor: float = Field(default=1.3, ge=1.0, le=3.0)  # straight line -> road; never shorter
    eta_position_max_age_seconds: float = Field(default=60.0, gt=0, le=600)  # 60 = the offline rule
    eta_prep_history_size: int = Field(default=20, ge=1, le=500)
    eta_prep_min_samples: int = Field(default=5, ge=1, le=500)
    eta_sse_min_change_seconds: float = Field(default=30.0, ge=0, le=3600)

    # Support answers via Gemini tool calling (app/support/llm.py, ADR-0013). No key = deterministic only.
    gemini_api_key: SecretStr | None = None
    support_llm_model: str = "gemini-3.5-flash-lite"  # explicit: the model list includes unusable models
    support_llm_base_url: str = "https://generativelanguage.googleapis.com/v1beta/openai"
    support_llm_timeout_seconds: float = Field(default=8.0, gt=0, le=30)  # whole Gemini conversation
    support_llm_calls_per_minute: int = Field(default=14, ge=1)  # per process, our own safeguard
    support_llm_calls_per_day: int = Field(default=450, ge=1)  # per process and app quota day (08:00 UTC)
    support_llm_quota_cooldown_seconds: float = Field(default=60.0, gt=0, le=900)  # first cooldown after 429

    @field_validator("database_url")
    @classmethod
    def normalise_database_url(cls, v: str) -> str:
        """Hosts hand out postgres:// or postgresql:// URLs; SQLAlchemy async needs +asyncpg."""
        for prefix in ("postgres://", "postgresql://"):
            if v.startswith(prefix):
                return "postgresql+asyncpg://" + v[len(prefix) :]
        return v

    @model_validator(mode="after")
    def refuse_insecure_production(self) -> "Settings":
        if self.app_env == "production" and (
            self.jwt_secret == INSECURE_DEV_SECRET or len(self.jwt_secret) < 32
        ):
            raise ValueError("JWT_SECRET must be a random value of at least 32 characters in production")
        return self

    @model_validator(mode="after")
    def check_eta_sample_sizes(self) -> "Settings":
        if self.eta_prep_min_samples > self.eta_prep_history_size:
            raise ValueError("ETA_PREP_MIN_SAMPLES must not exceed ETA_PREP_HISTORY_SIZE")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
