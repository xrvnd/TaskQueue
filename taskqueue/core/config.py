from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")

    mongo_uri: str = "mongodb://mongo:27017/?replicaSet=rs0"
    mongo_db: str = "taskqueue"

    seed_key_acme: str
    seed_key_globex: str
    seed_key_initech: str


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
