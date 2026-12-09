from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Concert Seat Booking Service"
    app_env: str = "development"
    store_backend: str = "memory"  # "memory" or "redis"
    database_url: str = "sqlite+aiosqlite:///./concert_booking.db"
    redis_url: str = "redis://localhost:6379/0"

    default_show_id: str = "show-42"
    default_show_name: str = "World Tour 2026 - Opening Night"
    default_show_venue: str = "Grand Arena (50,000 Capacity)"
    default_show_rows: int = 500
    default_show_cols: int = 100  # 500 * 100 = 50,000 seats

    default_hold_ttl_seconds: int = 180
    payment_grace_ttl_seconds: int = 60
    max_seats_per_hold: int = 8

    # Virtual waiting room
    waiting_room_enabled: bool = True
    waiting_room_admission_rate_per_sec: int = 4000
    waiting_room_max_active: int = 5000

    # Seat map cache
    seat_map_cache_ttl_seconds: float = 1.0

    # Optional AI/ML modules behind feature flags
    ml_bot_detection_enabled: bool = True
    ml_seat_ranker_enabled: bool = True
    ml_adaptive_ttl_enabled: bool = False
    ml_forecast_enabled: bool = False


settings = Settings()
