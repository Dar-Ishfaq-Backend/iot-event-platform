from functools import cached_property
from typing import List

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "iot-event-platform"
    app_env: str = Field(default="local", alias="APP_ENV")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    database_url: str = Field(
        default="postgresql+asyncpg://iotuser:iotpassword@localhost:5432/iotdb",
        alias="DATABASE_URL",
    )
    redis_url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")

    kafka_bootstrap_servers: str = Field(default="localhost:29092", alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_consumer_group_id: str = Field(default="iot-processors", alias="KAFKA_CONSUMER_GROUP_ID")
    kafka_auto_offset_reset: str = Field(default="earliest", alias="KAFKA_AUTO_OFFSET_RESET")
    kafka_topic_raw_events: str = Field(default="iot.raw.events", alias="KAFKA_TOPIC_RAW_EVENTS")
    kafka_topic_processed_events: str = Field(
        default="iot.processed.events",
        alias="KAFKA_TOPIC_PROCESSED_EVENTS",
    )
    kafka_topic_alerts: str = Field(default="iot.alerts", alias="KAFKA_TOPIC_ALERTS")

    num_devices: int = Field(default=20, alias="NUM_DEVICES")
    producer_interval_seconds: float = Field(default=2.0, alias="PRODUCER_INTERVAL_SECONDS")
    device_types: str = Field(default="temperature,humidity,pressure,gps,air_quality", alias="DEVICE_TYPES")

    temp_min: float = Field(default=-20.0, alias="TEMP_MIN")
    temp_max: float = Field(default=80.0, alias="TEMP_MAX")
    humidity_min: float = Field(default=10.0, alias="HUMIDITY_MIN")
    humidity_max: float = Field(default=90.0, alias="HUMIDITY_MAX")
    pressure_min: float = Field(default=900.0, alias="PRESSURE_MIN")
    pressure_max: float = Field(default=1100.0, alias="PRESSURE_MAX")
    air_quality_max: float = Field(default=150.0, alias="AIR_QUALITY_MAX")

    @property
    def is_production(self) -> bool:
        return self.app_env.lower() in {"prod", "production"}

    @cached_property
    def device_type_list(self) -> List[str]:
        return [item.strip() for item in self.device_types.split(",") if item.strip()]


settings = Settings()

