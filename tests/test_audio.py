import pytest

from app.errors import PermanentError
from app.pipeline import audio


def test_extract_audio_mono_16k(media_factory, tmp_path):
    video = media_factory(seconds=3)
    out = tmp_path / "job" / "audio.mp3"
    duration = audio.extract_audio(video, out, max_seconds=7200)
    assert out.exists()
    assert duration == pytest.approx(3.0, abs=0.15)


def test_no_audio_stream_is_permanent(media_factory, tmp_path):
    video = media_factory("silent.mp4", seconds=2, audio=False)
    with pytest.raises(PermanentError, match="no audio"):
        audio.extract_audio(video, tmp_path / "a.mp3", max_seconds=7200)


def test_too_long_is_permanent(media_factory, tmp_path):
    video = media_factory(seconds=3)
    with pytest.raises(PermanentError, match="limit"):
        audio.extract_audio(video, tmp_path / "a.mp3", max_seconds=2)


def test_corrupt_file_is_permanent(tmp_path):
    bad = tmp_path / "bad.mp4"
    bad.write_bytes(b"not a video")
    with pytest.raises(PermanentError):
        audio.probe(bad)
