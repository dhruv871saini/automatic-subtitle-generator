import subprocess
import sys
from pathlib import Path

import pytest

from app.config import VAD_MISSING_MESSAGE, Settings, ensure_vad_ready, vad_available
from app.errors import PermanentError
from app.pipeline import audio, vad
from app.pipeline.vad import pad_and_merge, snap_to_samples, step_vad

ROOT = Path(__file__).resolve().parents[1]


def test_pad_and_merge_cuts_only_long_silences():
    spans = [(1.0, 2.0), (2.5, 3.0), (10.0, 11.0)]
    assert pad_and_merge(spans, pad=0.3, min_cut=2.0, duration=12.0) == [(0.7, 3.3), (9.7, 11.3)]


def test_pad_is_clamped_to_media_bounds():
    assert pad_and_merge([(0.1, 4.9)], pad=0.3, min_cut=2.0, duration=5.0) == [(0.0, 5.0)]


def test_gap_equal_to_min_cut_is_merged():
    assert pad_and_merge([(0, 1), (3, 4)], pad=0, min_cut=2.0, duration=5) == [(0, 4)]


def test_snap_to_samples():
    assert snap_to_samples([(0.0, 1.0), (2.0, 2.00001)], 16000 * 3) == [(0, 16000)]


def _vad_settings(settings: Settings, **kw) -> Settings:
    return settings.model_copy(update={"VAD_PAD_SECONDS": 0.0, "VAD_MIN_CUT_SECONDS": 1.0, **kw})


def test_step_vad_builds_new_trimmed_file(settings, media_factory, tmp_path):
    clip = media_factory("speech.wav", seconds=7, video=False, silence=(2, 4))
    work = tmp_path / "work"
    work.mkdir()
    result = step_vad(clip, work, _vad_settings(settings), detect=lambda pcm: [(0.0, 2.0), (4.0, 7.0)])

    trimmed = Path(result.output_path)
    assert trimmed.name == "trimmed.mp3" and trimmed.exists()
    assert not (work / "trimmed.wav").exists()
    assert audio.duration_of(trimmed) == pytest.approx(5.0, abs=0.1)
    meta = result.meta
    assert meta["spans"] == [[0.0, 2.0], [4.0, 7.0]]
    assert meta["original_seconds"] == pytest.approx(7.0, abs=0.01)
    assert meta["trimmed_seconds"] == pytest.approx(5.0, abs=0.01)
    assert meta["saved_ratio"] == pytest.approx(2 / 7, abs=0.01)


def test_step_vad_no_speech_is_permanent(settings, media_factory, tmp_path):
    clip = media_factory("quiet.wav", seconds=2, video=False)
    with pytest.raises(PermanentError, match="no speech"):
        step_vad(clip, tmp_path, _vad_settings(settings), detect=lambda pcm: [])


@pytest.mark.skipif(not vad_available(), reason="silero-vad not installed")
def test_real_silero_finds_no_speech_in_a_pure_tone(media_factory):
    clip = media_factory("tone.wav", seconds=3, video=False)
    assert vad.detect_speech(vad.decode_pcm(clip)) == []


def test_startup_check_fails_clearly_without_vad_packages(settings, monkeypatch):
    monkeypatch.setattr("app.config.vad_available", lambda: False)
    with pytest.raises(SystemExit, match=VAD_MISSING_MESSAGE):
        ensure_vad_ready(settings.model_copy(update={"VAD_ENABLED": True}))
    ensure_vad_ready(settings.model_copy(update={"VAD_ENABLED": False}))


@pytest.mark.parametrize(("raw", "expected"), [("true", True), ("1", True), ("false", False), ("0", False)])
def test_vad_enabled_parsing(monkeypatch, raw, expected):
    monkeypatch.setenv("VAD_ENABLED", raw)
    assert Settings(_env_file=None).VAD_ENABLED is expected


def test_vad_off_never_imports_torch():
    code = (
        "import sys\n"
        "from app.pipeline.runner import default_deps\n"
        "import app.pipeline.vad, app.api.main, app.mq.consumer\n"
        "assert 'torch' not in sys.modules and 'silero_vad' not in sys.modules\n"
    )
    subprocess.run([sys.executable, "-c", code], cwd=ROOT, check=True, env={"VAD_ENABLED": "false", "PATH": ""})
