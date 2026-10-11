import os
import subprocess
from pathlib import Path

import pytest

from app.config import Settings

INTEGRATION_DB_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql://app:app@localhost:5432/subtitles"
)


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        _env_file=None,
        SARVAM_API_KEY="test-key",
        MEDIA_DIR=tmp_path / "media",
        DATABASE_URL=INTEGRATION_DB_URL,
        STT_INR_PER_HOUR=30,
        TRANSLATE_INR_PER_10K_CHARS=20,
        STT_POLL_INTERVAL_SECONDS=0,
    )


def make_media(path: Path, *, seconds: float, audio: bool = True, video: bool = True,
               silence: tuple[float, float] | None = None) -> Path:
    """Generate a small test file with ffmpeg (tone, optionally with a silent gap)."""
    cmd = ["ffmpeg", "-y", "-v", "error"]
    if video:
        cmd += ["-f", "lavfi", "-i", f"color=c=black:s=64x64:d={seconds}"]
    if audio:
        expr = "0.5*sin(2*PI*440*t)"
        if silence:
            a, b = silence
            expr = f"if(between(t,{a},{b}),0,{expr})"
        cmd += ["-f", "lavfi", "-i", f"aevalsrc='{expr}':s=16000:d={seconds}"]
    cmd += ["-shortest", str(path)] if video and audio else [str(path)]
    subprocess.run(cmd, check=True, capture_output=True)
    return path


@pytest.fixture
def media_factory(tmp_path):
    def _make(name: str = "clip.mp4", **kwargs) -> Path:
        return make_media(tmp_path / name, **kwargs)

    return _make


def _db_available() -> bool:
    try:
        import psycopg

        with psycopg.connect(INTEGRATION_DB_URL, connect_timeout=2):
            return True
    except Exception:
        return False


@pytest.fixture
def pool():
    if os.environ.get("RUN_INTEGRATION") != "1" or not _db_available():
        pytest.skip("set RUN_INTEGRATION=1 and start Postgres (docker compose up -d postgres)")
    from app.db import make_pool

    p = make_pool(INTEGRATION_DB_URL)
    with p.connection() as conn:
        started = conn.execute("SELECT now() AS t").fetchone()["t"]
    yield p
    # Remove this test's jobs so a running Docker worker's sweeper never picks them up.
    with p.connection() as conn:
        conn.execute("DELETE FROM jobs WHERE created_at >= %s", (started,))
    p.close()
