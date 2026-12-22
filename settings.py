from dataclasses import dataclass
from os import getenv


@dataclass
class Settings:
    database_url: str = getenv("DATABASE_URL", "postgresql://postgres:postgres@127.0.0.1:5435/hw")
    db_timeout: float = float(getenv("DB_TIMEOUT", "1"))
    db_pool_size: int = int(getenv("DB_POOL_SIZE", "12"))
    redis_url: str = getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    redis_timeout: float = float(getenv("REDIS_TIMEOUT", "0.08"))
    cache_ttl: int = int(getenv("CACHE_TTL", "120"))
    kafka_bootstrap_servers: str = getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    kafka_topic: str = getenv("KAFKA_TOPIC", "moderation.requests")
    kafka_dlq_topic: str = getenv("KAFKA_DLQ_TOPIC", "moderation.dlq")
    kafka_group_id: str = getenv("KAFKA_GROUP_ID", "moderation-workers")
    model_delay: float = float(getenv("MODEL_DELAY", "0.025"))
    model_error_rate: float = float(getenv("MODEL_ERROR_RATE", "0"))
    model_timeout: float = float(getenv("MODEL_TIMEOUT", "0.2"))
    model_concurrency: int = int(getenv("MODEL_CONCURRENCY", "8"))
    model_queue_timeout: float = float(getenv("MODEL_QUEUE_TIMEOUT", "0.02"))


settings = Settings()
