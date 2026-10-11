from functools import lru_cache
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

VAD_MISSING_MESSAGE = "VAD_ENABLED=true requires INSTALL_VAD=true"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", frozen=True)

    SARVAM_API_KEY: SecretStr = SecretStr("")
    STT_MODEL: str = "saaras:v4"
    STT_MODE: str = "transcribe"
    TRANSLATE_MODEL: str = "sarvam-translate:v1"

    VAD_ENABLED: bool = False
    VAD_PAD_SECONDS: float = 0.3
    VAD_MIN_CUT_SECONDS: float = 2.0

    DATABASE_URL: str = "postgresql://app:app@localhost:5432/subtitles"
    RABBITMQ_URL: str = "amqp://app:app@localhost:5672/"
    MEDIA_DIR: Path = Path("./data")

    MAX_ATTEMPTS: int = 3
    JOB_LEASE_MINUTES: int = 45

    STT_INR_PER_HOUR: float = 30.0
    TRANSLATE_INR_PER_10K_CHARS: float = 20.0

    MAX_VIDEO_SECONDS: float = 7200.0
    STT_POLL_INTERVAL_SECONDS: int = 10
    STT_TIMEOUT_SECONDS: int = 3 * 3600
    TRANSLATE_CONCURRENCY: int = 4


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


def vad_available() -> bool:
    try:
        import silero_vad  # noqa: F401
    except ImportError:
        return False
    return True


def ensure_vad_ready(settings: Settings) -> None:
    """Fail fast at startup if VAD is switched on but its packages are not installed."""
    if settings.VAD_ENABLED and not vad_available():
        raise SystemExit(VAD_MISSING_MESSAGE)
