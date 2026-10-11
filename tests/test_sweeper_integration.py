"""Sweeper queries against real Postgres. Run with RUN_INTEGRATION=1."""

import asyncio

from app import db
from app.mq.sweeper import sweep_once


class RecordingPublisher:
    def __init__(self):
        self.published = []

    async def publish_job(self, job_id, delay_tier=None):
        self.published.append(job_id)


def _job(conn, **updates):
    job_id = db.insert_job(
        conn, video_path="/x.mp4", source_lang=None, target_langs=[],
        vad_enabled=False, duration_seconds=1, max_attempts=3,
    )
    sets = ", ".join(f"{k} = {v}" for k, v in updates.items())
    if sets:
        conn.execute(f"UPDATE jobs SET {sets} WHERE id = %s", (job_id,))
    return job_id


def test_sweeper_selection(pool):
    with pool.connection() as conn:
        never_published = _job(conn, created_at="now() - interval '3 minutes'")
        fresh = _job(conn)
        recently_published = _job(
            conn, created_at="now() - interval '3 minutes'", last_published_at="now() - interval '1 minute'"
        )
        expired_lease = _job(conn, status="'running'", attempts=1, locked_until="now() - interval '1 minute'")
        live_lease = _job(conn, status="'running'", attempts=1, locked_until="now() + interval '10 minutes'")
        exhausted = _job(conn, status="'running'", attempts=3, locked_until="now() - interval '1 minute'")
        done = _job(conn, status="'done'", created_at="now() - interval '1 hour'")

    mine = {never_published, fresh, recently_published, expired_lease, live_lease, exhausted, done}
    pub = RecordingPublisher()
    asyncio.run(sweep_once(pool, pub))
    assert set(pub.published) & mine == {never_published, expired_lease}

    # Second sweep right away republishes none of them: last_published_at was stamped.
    pub2 = RecordingPublisher()
    asyncio.run(sweep_once(pool, pub2))
    assert not set(pub2.published) & mine

    with pool.connection() as conn:
        assert db.get_job(conn, exhausted)["status"] == "failed"
        for jid in (fresh, recently_published, live_lease, done):
            assert jid not in pub.published
