import socket
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    mongo_uri: str = "mongodb://mongo:27017/?replicaSet=rs0"
    mongo_db: str = "taskqueue"

    seed_key_acme: str
    seed_key_globex: str
    seed_key_initech: str

    worker_id: str = Field(default_factory=socket.gethostname)
    lease_seconds: float = Field(default=30.0, gt=0)
    backoff_base: float = Field(default=2.0, gt=0)
    backoff_cap: float = Field(default=300.0, gt=0)
    poll_min: float = Field(default=0.2, ge=0)
    poll_max: float = Field(default=1.0, gt=0)
    shutdown_grace: float = Field(default=20.0, ge=0)
    maintenance_interval: float = Field(default=1.0, gt=0)


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
