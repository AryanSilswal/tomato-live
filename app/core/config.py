from functools import lru_cache
from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and optional .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Tomato Live"
    app_env: str = "development"
    port: int = 8000
    log_level: str = "INFO"

    database_url: str = "postgresql://tomato:tomato_dev_password@localhost:5432/tomato_live"
    redis_url: str = "redis://localhost:6379/0"

    jwt_secret: str = "dev-only-jwt-secret-change-me-in-production-32bytes"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    enable_eval_hooks: bool = False
    payment_webhook_secret: str = ""

    offer_ttl_seconds: float = 30.0
    rider_offline_seconds: int = 60
    dispatch_reaper_interval_seconds: float = 1.0
    offline_reaper_interval_seconds: float = 5.0
    dispatch_batch_max_restaurant_km: float = 1.5
    dispatch_batch_max_detour_km: float = 2.5
    surge_max_multiplier: float = 2.5
    surge_zone_ttl_seconds: int = 300

    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.5-flash"

    rate_limit_enabled: bool = True
    rate_limit_customer_per_min: int = 600
    rate_limit_restaurant_per_min: int = 1200
    rate_limit_rider_per_min: int = 600
    rate_limit_admin_per_min: int = 2000
    rate_limit_auth_per_min: int = 60
    rate_limit_support_per_min: int = 20

    @field_validator("database_url")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        """Convert postgres:// scheme (Render/Heroku style) to postgresql:// for asyncpg."""
        if value.startswith("postgres://"):
            return "postgresql://" + value[len("postgres://") :]
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
