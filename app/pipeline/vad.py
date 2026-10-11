"""Voice activity detection: find speech, cut long silences into a NEW trimmed.mp3 and
return the spans needed to map Sarvam timestamps back to real time.

torch / silero_vad are imported inside functions, so nothing VAD-related loads unless a
job has vad_enabled=true.
"""

import os
import subprocess
import wave
from collections.abc import Callable
from pathlib import Path

from app.config import Settings
from app.errors import PermanentError
from app.pipeline import audio
from app.pipeline.runner import StepResult

SAMPLE_RATE = 16_000
BYTES_PER_SAMPLE = 2  # s16le mono

Span = tuple[float, float]


def decode_pcm(path: Path) -> bytes:
    proc = subprocess.run(
        ["ffmpeg", "-v", "error", "-i", str(path), "-f", "s16le", "-ac", "1", "-ar", str(SAMPLE_RATE), "-"],
        capture_output=True, timeout=audio.FFMPEG_TIMEOUT_SECONDS, check=False,
    )
    if proc.returncode != 0:
        raise PermanentError(f"ffmpeg could not decode audio for VAD: {proc.stderr.decode()[:300]}")
    return proc.stdout


def detect_speech(pcm: bytes) -> list[Span]:
    import torch
    from silero_vad import get_speech_timestamps, load_silero_vad

    wav = torch.frombuffer(bytearray(pcm), dtype=torch.int16).to(torch.float32) / 32768.0
    model = load_silero_vad()
    stamps = get_speech_timestamps(wav, model, sampling_rate=SAMPLE_RATE, return_seconds=True)
    return [(float(s["start"]), float(s["end"])) for s in stamps]


def pad_and_merge(spans: list[Span], pad: float, min_cut: float, duration: float) -> list[Span]:
    """Pad every span, then merge spans whose gap is at most `min_cut` seconds, so only
    silences longer than `min_cut` are removed."""
    merged: list[Span] = []
    for start, end in sorted(spans):
        start, end = max(0.0, start - pad), min(duration, end + pad)
        if merged and start - merged[-1][1] <= min_cut:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def snap_to_samples(spans: list[Span], total_samples: int) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    for start, end in spans:
        a = max(0, min(total_samples, round(start * SAMPLE_RATE)))
        b = max(a, min(total_samples, round(end * SAMPLE_RATE)))
        if b > a:
            out.append((a, b))
    return out


def write_trimmed(pcm: bytes, sample_spans: list[tuple[int, int]], work: Path) -> Path:
    """Join the kept spans into trimmed.wav, then encode trimmed.mp3 (the file sent to Sarvam)."""
    wav_path, mp3_path = work / "trimmed.wav", work / "trimmed.mp3"
    with wave.open(str(wav_path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(BYTES_PER_SAMPLE)
        w.setframerate(SAMPLE_RATE)
        for a, b in sample_spans:
            w.writeframes(pcm[a * BYTES_PER_SAMPLE : b * BYTES_PER_SAMPLE])

    tmp = work / ".trimmed.tmp.mp3"
    proc = subprocess.run(
        ["ffmpeg", "-y", "-v", "error", "-i", str(wav_path), "-ac", "1", "-ar", str(SAMPLE_RATE), "-b:a", "64k", str(tmp)],
        capture_output=True, text=True, timeout=audio.FFMPEG_TIMEOUT_SECONDS, check=False,
    )
    if proc.returncode != 0:
        tmp.unlink(missing_ok=True)
        raise PermanentError(f"ffmpeg failed to encode trimmed audio: {proc.stderr[:300]}")
    os.replace(tmp, mp3_path)
    wav_path.unlink(missing_ok=True)
    return mp3_path


def step_vad(
    audio_mp3: Path,
    work: Path,
    settings: Settings,
    detect: Callable[[bytes], list[Span]] = detect_speech,
) -> StepResult:
    pcm = decode_pcm(audio_mp3)
    total_samples = len(pcm) // BYTES_PER_SAMPLE
    original = total_samples / SAMPLE_RATE

    raw = detect(pcm)
    if not raw:
        raise PermanentError("no speech detected in the audio")
    merged = pad_and_merge(raw, settings.VAD_PAD_SECONDS, settings.VAD_MIN_CUT_SECONDS, original)
    sample_spans = snap_to_samples(merged, total_samples)
    spans = [(a / SAMPLE_RATE, b / SAMPLE_RATE) for a, b in sample_spans]
    kept = sum(b - a for a, b in spans)

    trimmed = write_trimmed(pcm, sample_spans, work)
    return StepResult(
        output_path=str(trimmed),
        meta={
            "spans": [[a, b] for a, b in spans],
            "original_seconds": round(original, 3),
            "trimmed_seconds": round(kept, 3),
            "trimmed_file_seconds": round(audio.duration_of(trimmed), 3),
            "saved_ratio": round(1 - kept / original, 4) if original else 0.0,
        },
    )
