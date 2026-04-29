from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="", extra="ignore")

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_raw_topic: str = "claims_eligibility_raw"


settings = Settings()

