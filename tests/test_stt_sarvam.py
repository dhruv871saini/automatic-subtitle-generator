import httpx
import pytest
from sarvamai.errors import ForbiddenError, TooManyRequestsError

from app.errors import PermanentError, RetryableError
from app.pipeline.stt_sarvam import transcribe
from tests.fakes import FakeSarvam, stt_result


@pytest.fixture
def audio_file(tmp_path):
    p = tmp_path / "audio.mp3"
    p.write_bytes(b"fake")
    return p


def _run(client, settings, audio_file, tmp_path, existing=None, events=None):
    events = events if events is not None else []
    return transcribe(
        client, settings,
        audio_path=audio_file,
        language_code=None,
        out_dir=tmp_path / "stt",
        existing_job_id=existing,
        on_job_created=lambda pid: events.append(("created", pid, len(client.state.uploads))),
        on_job_abandoned=lambda: events.append(("abandoned",)),
    )


def test_creates_job_with_timestamps_and_persists_id_before_upload(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.result = stt_result([(0.0, 1.0, "नमस्ते")])
    events: list = []
    pid, result = _run(client, settings, audio_file, tmp_path, events=events)
    assert pid == "sarvam-1"
    assert result["language_code"] == "hi-IN"
    kwargs = client.state.create_kwargs[0]
    assert kwargs["with_timestamps"] is True
    assert kwargs["language_code"] == "unknown"
    assert kwargs["model"] == "saaras:v4"
    assert kwargs["mode"] == "transcribe"
    assert events[0] == ("created", "sarvam-1", 0)  # saved before any upload


def test_reattaches_instead_of_creating(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.result = stt_result([(0.0, 1.0, "x")])
    client.state.job_states["sarvam-7"] = "Running"
    pid, _ = _run(client, settings, audio_file, tmp_path, existing="sarvam-7")
    assert pid == "sarvam-7"
    assert client.state.created == []
    assert client.state.uploads == []
    assert client.state.attached == ["sarvam-7"]


def test_reattach_to_never_started_job_uploads_and_starts(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.result = stt_result([(0.0, 1.0, "x")])
    client.state.job_states["sarvam-7"] = "Accepted"
    _run(client, settings, audio_file, tmp_path, existing="sarvam-7")
    assert client.state.created == []
    assert len(client.state.uploads) == 1
    assert client.state.started == ["sarvam-7"]


def test_failed_sarvam_job_is_retryable_and_abandoned(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.final_state = "Failed"
    events: list = []
    with pytest.raises(RetryableError):
        _run(client, settings, audio_file, tmp_path, events=events)
    assert ("abandoned",) in events


def test_file_api_error_is_permanent(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.file_state = "API Error"
    client.state.file_error = "unsupported audio"
    with pytest.raises(PermanentError, match="unsupported audio"):
        _run(client, settings, audio_file, tmp_path)


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (ForbiddenError(body="invalid key"), PermanentError),
        (TooManyRequestsError(body="slow down"), RetryableError),
        (httpx.ConnectError("down"), RetryableError),
        (TimeoutError("too slow"), RetryableError),
    ],
)
def test_error_mapping(settings, audio_file, tmp_path, exc, expected):
    client = FakeSarvam()
    client.state.wait_raises = exc
    with pytest.raises(expected):
        _run(client, settings, audio_file, tmp_path)


def test_forbidden_message_mentions_api_key(settings, audio_file, tmp_path):
    client = FakeSarvam()
    client.state.wait_raises = ForbiddenError(body="nope")
    with pytest.raises(PermanentError, match="API key"):
        _run(client, settings, audio_file, tmp_path)
