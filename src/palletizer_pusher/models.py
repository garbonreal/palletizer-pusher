"""Config.toml models for the palletizer pusher + monitor service."""

import enum
import lucid_logger

import pydantic


class PusherStatus(enum.StrEnum):
    """Status for Pusher"""

    IDLE = "IDLE"
    DETECTING = "DETECTING"
    REQUIRED = "REQUIRED"
    PUSHED = "PUSHED"
    STOPPED = "STOPPED"
    FIXED = "FIXED"
    ADJUSTING = "ADJUSTING"
    ERROR = "ERROR"
    OFFLINE = "OFFLINE"


class LoggingConfig(pydantic.BaseModel):
    """
    Logging configuration for lucid-logger
    """

    log_dir: str
    console_level: lucid_logger.Level
    file_level: lucid_logger.Level
    format_text: str = "%(asctime)s %(message)s"
    format_date: str = "%Y-%m-%d %H:%M:%S"
    file_prefix: str
    max_file_size_bytes: int = 20000000
    max_files: int = 100
    tags: dict[str, lucid_logger.LogConfigEntry]


class GpioOutputConfig(pydantic.BaseModel):
    name: str
    pin: int
    active_high: bool = True
    initial_state: bool = False

    @pydantic.field_validator("pin")
    @classmethod
    def validate_pin(cls, v: int) -> int:
        if not 0 <= v <= 27:
            raise ValueError(f"GPIO pin must be 0-27, got {v}")
        return v


class GpioInputConfig(pydantic.BaseModel):
    name: str
    pin: int
    pull_up: bool = True
    bounce_time_s: float = 0.05
    reverse: bool = False

    @pydantic.field_validator("pin")
    @classmethod
    def validate_pin(cls, v: int) -> int:
        if not 0 <= v <= 27:
            raise ValueError(f"GPIO pin must be 0-27, got {v}")
        return v

    @pydantic.field_validator("bounce_time_s")
    @classmethod
    def validate_bounce(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("bounce_time_s must be positive")
        return v


class GpioConfig(pydantic.BaseModel):
    """GPIO service configuration (ZMQ endpoints used by the pusher)."""

    output: list[GpioOutputConfig]
    input: list[GpioInputConfig]
    state_publish_interval_s: float = 0.1
    zmq_gpio_rep_host: str = "localhost"
    zmq_gpio_rep_port: int = 5559
    zmq_gpio_pub_host: str = "localhost"
    zmq_gpio_pub_port: int = 5560
    log_file_prefix: str
    mqtt_host: str
    mqtt_port: int
    mqtt_client: str
    mqtt_topic: str
    keepalive: int


class MongoDBConfig(pydantic.BaseModel):
    name: str
    host: str
    port: int
    username: str
    password: str
    database: str
    entities_collection: str
    product_history_collection: str = "product_history"


class PusherConfig(pydantic.BaseModel):
    log_file_prefix: str
    zmq_main_rep_host: str
    zmq_main_rep_port: int
    zmq_main_pub_host: str
    zmq_main_pub_port: int
    pusher_extend_time_s: float
    state_publish_interval_s: float
    detect_waiting_s: float
    push_waiting_s: float
    push_duration_s: float
    stop_duration_s: float
    long_belt_speed_hz: float
    short_belt_speed_hz: float
    debounce_delay_s: float
    mqtt_host: str
    mqtt_port: int
    mqtt_client: str
    rfid_topic: str
    keepalive: int
    status_publish_interval: float
    read_timeout: float
    history_poll_interval_s: float = 30.0
    history_window_minutes: float = 60.0
    palletizer_station_name: str = "Palletizer <#>"
    palletizer_station_ip: str = "192.168.20.xx"


class MonitorConfig(pydantic.BaseModel):
    """Integrated monitor web server configuration."""

    host: str = "0.0.0.0"
    port: int = 8000
    pusher_id: str = "0"
    rfid_ip: str = ""
    rfid_port: int = 8000
    websocket_update_interval_s: float = 1.0


class Config(pydantic.BaseModel):
    """Overall configuration for the pusher + monitor service."""

    logger: LoggingConfig
    gpio: GpioConfig
    mongodb: MongoDBConfig
    pusher: PusherConfig
    monitor: MonitorConfig = pydantic.Field(default_factory=MonitorConfig)
