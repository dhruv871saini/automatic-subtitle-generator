import threading
import time

import pytest
from sarvamai.errors import BadRequestError, TooManyRequestsError
from tenacity import wait_none

from app.errors import PermanentError, RetryableError
from app.models import Cue
from app.pipeline import translate
from app.pipeline.translate import characters_sent, translate_cues
from tests.fakes import FakeSarvam

CUES = [Cue(0.0, 1.0, "नमस्ते"), Cue(1.5, 3.0, "आप कैसे हैं?"), Cue(3.5, 5.0, "धन्यवाद")]


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(translate._translate_one.retry, "wait", wait_none())


def test_same_count_and_timestamps():
    client = FakeSarvam()
    out = translate_cues(client, CUES, src="hi-IN", tgt="ur-IN", model="sarvam-translate:v1")
    assert len(out) == len(CUES)
    assert [(c.start, c.end) for c in out] == [(c.start, c.end) for c in CUES]
    assert [c.text for c in out] == [f"[ur-IN] {c.text}" for c in CUES]
    call = client.state.translate_calls[0]
    assert call["src"] == "hi-IN" and call["tgt"] == "ur-IN" and call["model"] == "sarvam-translate:v1"


def test_one_cue_per_call():
    client = FakeSarvam()
    translate_cues(client, CUES, src="hi-IN", tgt="en-IN", model="sarvam-translate:v1")
    assert sorted(c["input"] for c in client.state.translate_calls) == sorted(c.text for c in CUES)


def test_at_most_four_parallel_calls():
    client = FakeSarvam()
    active, peak, lock = 0, 0, threading.Lock()

    def slow(text, tgt):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.02)
        with lock:
            active -= 1
        return text

    client.state.translate_fn = slow
    cues = [Cue(i, i + 0.5, f"c{i}") for i in range(20)]
    translate_cues(client, cues, src="hi-IN", tgt="en-IN", model="sarvam-translate:v1", concurrency=4)
    assert 1 < peak <= 4


def test_retries_429_then_succeeds():
    client = FakeSarvam()
    failures = {"left": 2}

    def flaky(text, tgt):
        if failures["left"]:
            failures["left"] -= 1
            raise TooManyRequestsError(body="slow down")
        return "ok"

    client.state.translate_fn = flaky
    out = translate_cues(client, CUES[:1], src="hi-IN", tgt="en-IN", model="sarvam-translate:v1")
    assert out[0].text == "ok"


def test_429_exhausted_becomes_retryable():
    client = FakeSarvam()

    def always_429(text, tgt):
        raise TooManyRequestsError(body="slow down")

    client.state.translate_fn = always_429
    with pytest.raises(RetryableError):
        translate_cues(client, CUES[:1], src="hi-IN", tgt="en-IN", model="sarvam-translate:v1")


def test_bad_request_is_permanent_without_retry():
    client = FakeSarvam()
    calls = {"n": 0}

    def bad(text, tgt):
        calls["n"] += 1
        raise BadRequestError(body="unsupported language")

    client.state.translate_fn = bad
    with pytest.raises(PermanentError):
        translate_cues(client, CUES[:1], src="hi-IN", tgt="xx-IN", model="sarvam-translate:v1")
    assert calls["n"] == 1


def test_empty_output_rejected():
    client = FakeSarvam()
    client.state.translate_fn = lambda text, tgt: "  "
    with pytest.raises(RetryableError, match="empty"):
        translate_cues(client, CUES, src="hi-IN", tgt="ur-IN", model="sarvam-translate:v1")


def test_characters_sent():
    assert characters_sent(CUES) == sum(len(c.text) for c in CUES)
