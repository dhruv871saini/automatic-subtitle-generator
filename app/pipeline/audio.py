"""ffmpeg / ffprobe helpers."""

import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path

from app.errors import PermanentError

FFMPEG_TIMEOUT_SECONDS = 1800


@dataclass(frozen=True)
class ProbeInfo:
    duration: float
    has_audio: bool


def probe(path: Path) -> ProbeInfo:
    proc = _run(
        [
            "ffprobe", "-v", "error",
            "-show_entries", "format=duration:stream=codec_type",
            "-of", "json", str(path),
        ]
    )
    if proc.returncode != 0:
        raise PermanentError(f"unreadable media file: {proc.stderr.strip()[:300]}")
    data = json.loads(proc.stdout or "{}")
    duration = float((data.get("format") or {}).get("duration") or 0.0)
    has_audio = any(s.get("codec_type") == "audio" for s in data.get("streams") or [])
    return ProbeInfo(duration=duration, has_audio=has_audio)


def validate_media(info: ProbeInfo, max_seconds: float) -> None:
    if not info.has_audio:
        raise PermanentError("file has no audio stream")
    if info.duration <= 0:
        raise PermanentError("could not determine media duration")
    if info.duration > max_seconds:
        raise PermanentError(
            f"media is {info.duration:.0f}s long; the limit is {max_seconds:.0f}s"
        )


def duration_of(path: Path) -> float:
    return probe(path).duration


def extract_audio(video: Path, out_mp3: Path, max_seconds: float) -> float:
    """Extract mono 16 kHz 64 kbps mp3. Returns the audio duration in seconds."""
    validate_media(probe(video), max_seconds)
    out_mp3.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_mp3.with_name(f".{out_mp3.stem}.tmp{out_mp3.suffix}")
    proc = _run(
        [
            "ffmpeg", "-y", "-v", "error", "-i", str(video),
            "-vn", "-ac", "1", "-ar", "16000", "-b:a", "64k", str(tmp),
        ]
    )
    if proc.returncode != 0:
        tmp.unlink(missing_ok=True)
        raise PermanentError(f"ffmpeg failed to extract audio: {proc.stderr.strip()[:300]}")
    os.replace(tmp, out_mp3)
    return duration_of(out_mp3)


def _run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd, capture_output=True, text=True, timeout=FFMPEG_TIMEOUT_SECONDS, check=False
    )
