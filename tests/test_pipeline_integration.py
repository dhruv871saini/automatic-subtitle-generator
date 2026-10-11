"""Pipeline against a real Postgres with Sarvam mocked. Run with RUN_INTEGRATION=1."""

from pathlib import Path

import pytest

from app import db
from app.errors import RetryableError
from app.pipeline.runner import Deps, run_job
from app.pipeline.srt_io import read_srt
from tests.fakes import FakeSarvam, stt_result

CHUNKS = [(0.2, 1.4, "नमस्ते दोस्तों।"), (1.6, 2.8, "आज हम सीखेंगे।")]


def _new_job(pool, video, settings, targets=("ur-IN",), vad=False):
    with pool.connection() as conn:
        job_id = db.insert_job(
            conn, video_path=str(video), source_lang=None, target_langs=list(targets),
            vad_enabled=vad, duration_seconds=None, max_attempts=3,
        )
        assert db.claim_job(conn, job_id, "test", 45) is not None
    return job_id


def _deps(pool, settings, client):
    return Deps(pool=pool, settings=settings, make_sarvam=lambda: client)


def test_end_to_end_with_translation(pool, settings, media_factory):
    video = media_factory(seconds=3)
    job_id = _new_job(pool, video, settings)
    client = FakeSarvam()
    client.state.result = stt_result(CHUNKS)

    result = run_job(job_id, "test", _deps(pool, settings, client))

    src = read_srt(Path(result["srt"]["hi-IN"]))
    tgt = read_srt(Path(result["srt"]["ur-IN"]))
    assert [c.text for c in src] == ["नमस्ते दोस्तों।", "आज हम सीखेंगे।"]
    assert [(c.start, c.end) for c in src] == [(c.start, c.end) for c in tgt]
    assert all(c.text.startswith("[ur-IN] ") for c in tgt)
    assert {c["src"] for c in client.state.translate_calls} == {"hi-IN"}

    with pool.connection() as conn:
        job = db.get_job(conn, job_id)
        assert job["status"] == "done"
        assert job["locked_until"] is None
        steps = {s["step"]: s for s in db.list_steps(conn, job_id)}
        assert set(steps) == {"extract_audio", "stt", "cues", "translate:ur-IN"}
        assert steps["stt"]["provider_job_id"] == "sarvam-1"
        assert "vad" not in steps
        usage = conn.execute(
            "SELECT step, unit, quantity, meta FROM usage_events WHERE job_id=%s ORDER BY id", (job_id,)
        ).fetchall()
        assert [u["step"] for u in usage] == ["stt", "translate:ur-IN"]
        assert usage[0]["meta"]["vad_enabled"] is False
        assert usage[0]["meta"]["original_seconds"] == usage[0]["meta"]["trimmed_seconds"]
        assert db.total_cost(conn, job_id) > 0


def test_crash_after_sarvam_job_created_does_not_create_second_job(pool, settings, media_factory):
    video = media_factory(seconds=3)
    job_id = _new_job(pool, video, settings, targets=())
    client = FakeSarvam()
    client.state.result = stt_result(CHUNKS)
    client.state.wait_raises = TimeoutError("worker died while polling")

    with pytest.raises(RetryableError):
        run_job(job_id, "test", _deps(pool, settings, client))
    assert client.state.created == ["sarvam-1"]

    client.state.wait_raises = None
    result = run_job(job_id, "test", _deps(pool, settings, client))
    assert client.state.created == ["sarvam-1"]
    assert client.state.attached == ["sarvam-1"]
    assert "hi-IN" in result["srt"]

    # A third run (redelivery after success) repeats nothing and pays nothing.
    run_job(job_id, "test", _deps(pool, settings, client))
    assert client.state.created == ["sarvam-1"]
    with pool.connection() as conn:
        n = conn.execute("SELECT count(*) AS n FROM usage_events WHERE job_id=%s", (job_id,)).fetchone()["n"]
        assert n == 1


def test_failed_second_language_does_not_redo_first(pool, settings, media_factory, monkeypatch):
    from sarvamai.errors import ServiceUnavailableError
    from tenacity import wait_none

    from app.pipeline import translate

    monkeypatch.setattr(translate._translate_one.retry, "wait", wait_none())
    video = media_factory(seconds=3)
    job_id = _new_job(pool, video, settings, targets=("ur-IN", "en-IN"))
    client = FakeSarvam()
    client.state.result = stt_result(CHUNKS)

    def en_down(text, tgt):
        if tgt == "en-IN":
            raise ServiceUnavailableError(body="down")
        return f"[{tgt}] {text}"

    client.state.translate_fn = en_down
    with pytest.raises(RetryableError):
        run_job(job_id, "test", _deps(pool, settings, client))
    ur_calls = sum(1 for c in client.state.translate_calls if c["tgt"] == "ur-IN")

    client.state.translate_fn = None
    result = run_job(job_id, "test", _deps(pool, settings, client))
    assert set(result["srt"]) == {"hi-IN", "ur-IN", "en-IN"}
    assert sum(1 for c in client.state.translate_calls if c["tgt"] == "ur-IN") == ur_calls
    with pool.connection() as conn:
        steps = [r["step"] for r in conn.execute(
            "SELECT step FROM usage_events WHERE job_id=%s ORDER BY id", (job_id,)
        ).fetchall()]
    assert steps == ["stt", "translate:ur-IN", "translate:en-IN"]


def test_vad_off_sends_audio_mp3_and_never_calls_vad(pool, settings, media_factory):
    video = media_factory(seconds=3)
    job_id = _new_job(pool, video, settings, targets=(), vad=False)
    client = FakeSarvam()
    client.state.result = stt_result(CHUNKS)
    vad_calls = []
    deps = Deps(pool=pool, settings=settings, make_sarvam=lambda: client,
                run_vad=lambda *a, **k: vad_calls.append(a))
    result = run_job(job_id, "test", deps)
    assert vad_calls == []
    assert Path(client.state.uploads[0][0]).name == "audio.mp3"
    cues = read_srt(Path(result["srt"]["hi-IN"]))
    assert (cues[0].start, cues[-1].end) == (0.2, 2.8)  # identity map: times unchanged


def test_vad_on_sends_trimmed_file_and_remaps(pool, settings, media_factory):
    from app.pipeline.vad import step_vad

    settings = settings.model_copy(update={"VAD_PAD_SECONDS": 0.0, "VAD_MIN_CUT_SECONDS": 1.0})
    video = media_factory(seconds=7, silence=(2, 4))
    job_id = _new_job(pool, video, settings, targets=(), vad=True)
    client = FakeSarvam()
    # Sarvam sees the 5 s trimmed file; this chunk crosses the seam at 2.0 s.
    client.state.result = stt_result([(1.0, 3.0, "x y z w")])

    def fake_vad(audio_mp3, work, cfg):
        return step_vad(audio_mp3, work, cfg, detect=lambda pcm: [(0.0, 2.0), (4.0, 7.0)])

    deps = Deps(pool=pool, settings=settings, make_sarvam=lambda: client, run_vad=fake_vad)
    result = run_job(job_id, "test", deps)

    assert Path(client.state.uploads[0][0]).name == "trimmed.mp3"
    cues = read_srt(Path(result["srt"]["hi-IN"]))
    assert [(c.text, c.start, c.end) for c in cues] == [("x y", 1.0, 2.0), ("z w", 4.0, 5.0)]

    with pool.connection() as conn:
        vad_step = db.get_step(conn, job_id, "vad")
        assert vad_step["meta"]["saved_ratio"] == pytest.approx(2 / 7, abs=0.01)
        usage = conn.execute(
            "SELECT quantity, meta FROM usage_events WHERE job_id=%s AND step='stt'", (job_id,)
        ).fetchone()
    assert usage["meta"]["vad_enabled"] is True
    # ffprobe durations of mp3 files include up to one frame of encoder padding.
    assert usage["meta"]["original_seconds"] == pytest.approx(7.0, abs=0.2)
    assert float(usage["quantity"]) == pytest.approx(5.0, abs=0.2)  # billed on the file sent


def test_vad_timestamp_beyond_trimmed_length_retries_once_then_fails(pool, settings, media_factory):
    from app.errors import PermanentError
    from app.pipeline.vad import step_vad

    settings = settings.model_copy(update={"VAD_PAD_SECONDS": 0.0, "VAD_MIN_CUT_SECONDS": 1.0})
    video = media_factory(seconds=7, silence=(2, 4))
    job_id = _new_job(pool, video, settings, targets=(), vad=True)
    client = FakeSarvam()
    client.state.result = stt_result([(1.0, 6.5, "beyond the trimmed end")])

    def fake_vad(audio_mp3, work, cfg):
        return step_vad(audio_mp3, work, cfg, detect=lambda pcm: [(0.0, 2.0), (4.0, 7.0)])

    deps = Deps(pool=pool, settings=settings, make_sarvam=lambda: client, run_vad=fake_vad)
    with pytest.raises(RetryableError):
        run_job(job_id, "test", deps)
    with pytest.raises(PermanentError):
        run_job(job_id, "test", deps)
    assert len(client.state.created) == 1


def test_target_same_as_source_is_skipped(pool, settings, media_factory):
    video = media_factory(seconds=3)
    job_id = _new_job(pool, video, settings, targets=("hi-IN",))
    client = FakeSarvam()
    client.state.result = stt_result(CHUNKS)
    result = run_job(job_id, "test", _deps(pool, settings, client))
    assert list(result["srt"]) == ["hi-IN"]
    assert client.state.translate_calls == []
