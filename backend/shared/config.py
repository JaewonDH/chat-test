from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str = "redis://localhost:6379/0"

    openai_api_key: str = ""
    model_name: str = "gpt-4o-mini"

    job_stream: str = "chat:jobs"
    job_group: str = "agents"
    event_stream_prefix: str = "chat:events:"
    dlq_stream: str = "chat:jobs:dlq"

    max_retries: int = 3
    event_stream_ttl_seconds: int = 86400
    event_stream_maxlen: int = 10000
    autoclaim_idle_ms: int = 60000


settings = Settings()
