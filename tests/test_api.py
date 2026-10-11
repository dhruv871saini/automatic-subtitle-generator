"""API against real Postgres with a fake publisher. Run with RUN_INTEGRATION=1."""

import uuid

import pytest
from fastapi.testclient import TestClient

from app import db
from app.api.main import create_app


class FakePublisher:
    def __init__(self, fail: bool = False):
        self.published: list = []
        self.fail = fail

    async def publish_job(self, job_id, delay_tier=None):
        if self.fail:
            raise ConnectionError("broker down")
        self.published.append(job_id)

    def is_connected(self):
        return not self.fail

    async def close(self):
        pass


@pytest.fixture
def make_client(pool, settings):
    def _make(publisher: FakePublisher):
        async def factory(cfg, p):
            return publisher

        return TestClient(create_app(settings=settings, publisher_factory=factory))

    return _make


def _upload(client, path, targets="ur-IN", source=None):
    data = {"target_langs": targets}
    if source:
        data["source_lang"] = source
    with path.open("rb") as f:
        return client.post("/videos", files={"file": (path.name, f, "video/mp4")}, data=data)


def test_upload_creates_job_and_publishes(make_client, media_factory, pool):
    pub = FakePublisher()
    with make_client(pub) as client:
        res = _upload(client, media_factory(seconds=2), targets="ur-IN, en-IN", source="hi-IN")
        assert res.status_code == 202, res.text
        body = res.json()
        assert body["status"] == "queued"
        job_id = uuid.UUID(body["job_id"])
        assert pub.published == [job_id]

        status = client.get(f"/jobs/{job_id}").json()
        assert status["status"] == "queued"
        assert status["vad_enabled"] is False
        assert status["target_langs"] == ["ur-IN", "en-IN"]
        assert status["total_cost_inr"] == 0
        assert status["languages_available"] == []

    with pool.connection() as conn:
        job = db.get_job(conn, job_id)
        assert job["source_lang"] == "hi-IN"
        assert float(job["duration_seconds"]) == pytest.approx(2.0, abs=0.2)


def test_publish_failure_still_returns_202(make_client, media_factory, pool):
    with make_client(FakePublisher(fail=True)) as client:
        res = _upload(client, media_factory(seconds=1))
        assert res.status_code == 202
        with pool.connection() as conn:
            job = db.get_job(conn, res.json()["job_id"])
        assert job["status"] == "queued"
        assert job["last_published_at"] is None  # the sweeper will pick it up


def test_no_audio_is_422(make_client, media_factory):
    with make_client(FakePublisher()) as client:
        res = _upload(client, media_factory("mute.mp4", seconds=1, audio=False))
        assert res.status_code == 422
        assert "no audio" in res.json()["detail"]


def test_too_long_is_422(make_client, media_factory, settings):
    object.__setattr__(settings, "MAX_VIDEO_SECONDS", 1.0)
    with make_client(FakePublisher()) as client:
        res = _upload(client, media_factory(seconds=2))
        assert res.status_code == 422


def test_bad_language_is_422(make_client, media_factory):
    with make_client(FakePublisher()) as client:
        assert _upload(client, media_factory(seconds=1), targets="xx-YY").status_code == 422
        assert _upload(client, media_factory(seconds=1), source="klingon").status_code == 422


def test_unknown_job_404(make_client):
    with make_client(FakePublisher()) as client:
        assert client.get(f"/jobs/{uuid.uuid4()}").status_code == 404
        assert client.get(f"/jobs/{uuid.uuid4()}/subtitles/hi-IN").status_code == 404


def test_download_when_done(make_client, media_factory, pool, tmp_path):
    with make_client(FakePublisher()) as client:
        job_id = _upload(client, media_factory(seconds=1)).json()["job_id"]
        assert client.get(f"/jobs/{job_id}/subtitles/hi-IN").status_code == 404

        srt = tmp_path / "x.srt"
        srt.write_text("1\n00:00:00,000 --> 00:00:01,000\nनमस्ते\n\n", encoding="utf-8")
        with pool.connection() as conn:
            db.mark_done(conn, job_id, {"srt": {"hi-IN": str(srt)}, "source_lang": "hi-IN"})
            db.insert_usage(conn, job_id=job_id, step="stt", provider="sarvam", model="saaras:v4",
                            unit="audio_second", quantity=60, unit_price=30 / 3600, cost=0.5)

        res = client.get(f"/jobs/{job_id}/subtitles/hi-IN")
        assert res.status_code == 200
        assert "नमस्ते" in res.text
        assert client.get(f"/jobs/{job_id}/subtitles/ur-IN").status_code == 404
        status = client.get(f"/jobs/{job_id}").json()
        assert status["languages_available"] == ["hi-IN"]
        assert status["total_cost_inr"] == 0.5


def test_health(make_client):
    with make_client(FakePublisher()) as client:
        res = client.get("/health")
        assert res.status_code == 200
        assert res.json() == {"postgres": True, "rabbitmq": True}
    with make_client(FakePublisher(fail=True)) as client:
        assert client.get("/health").status_code == 503
