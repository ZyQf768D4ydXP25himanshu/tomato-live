from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    DATABASE_URL: str = "postgresql+asyncpg://tomato:tomato@db:5432/tomato_live"
    REDIS_URL: str = "redis://redis:6379/0"
    JWT_SECRET: str = "change-me-in-prod"
    WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    ENABLE_EVAL_HOOKS: bool = True
    OFFER_TTL_SECONDS: int = 30
    RIDER_OFFLINE_SECONDS: int = 60
    DISPATCH_RADIUS_KM: float = 5.0
    RATE_LIMIT_PER_MIN: int = 240

settings = Settings()
