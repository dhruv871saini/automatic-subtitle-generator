import pytest

from app.mq.retry_policy import retry_tier, should_retry
from app.pipeline.cost import compute_cost, stt_usage, translate_usage


def test_compute_cost():
    assert compute_cost(3600, 30 / 3600) == pytest.approx(30.0)


def test_stt_usage_one_hour_is_30_inr(settings):
    u = stt_usage(settings, seconds_sent=3600, original_seconds=5400, vad_enabled=True)
    assert u.unit == "audio_second"
    assert u.cost == pytest.approx(30.0)
    assert u.meta == {"original_seconds": 5400, "trimmed_seconds": 3600, "vad_enabled": True}


def test_stt_usage_without_vad_has_equal_seconds(settings):
    u = stt_usage(settings, seconds_sent=120, original_seconds=120, vad_enabled=False)
    assert u.meta["original_seconds"] == u.meta["trimmed_seconds"] == 120


def test_translate_usage_10k_chars_is_20_inr(settings):
    u = translate_usage(settings, lang="ur-IN", characters=10_000)
    assert u.step == "translate:ur-IN"
    assert u.unit == "character"
    assert u.cost == pytest.approx(20.0)


@pytest.mark.parametrize(("attempt", "tier"), [(1, "30s"), (2, "2m"), (3, "10m"), (9, "10m"), (0, "30s")])
def test_retry_tier(attempt, tier):
    assert retry_tier(attempt) == tier


def test_should_retry():
    assert should_retry(1, 3)
    assert should_retry(2, 3)
    assert not should_retry(3, 3)
