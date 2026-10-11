"""Real RabbitMQ + Postgres, Sarvam mocked. Needs RUN_INTEGRATION=1 and no other worker
consuming `subtitle.jobs` (stop the Docker worker first). The retry test takes ~35 s."""

import asyncio
import json
import threading
import time

import aio_pika
import pytest

from app import db
from app.errors import RetryableError
from app.mq.consumer import PgJobStore, Worker
from app.mq.publisher import Publisher
from app.mq.topology import DEAD_QUEUE, JOBS_QUEUE, declare_topology
from app.pipeline.runner import Deps, run_job
from tests.fakes import FakeSarvam, stt_result

RABBIT_URL = "amqp://app:app@localhost:5672/"


async def _consumer(publisher: Publisher, worker: Worker):
    channel = await publisher.connection.channel()
    await channel.set_qos(prefetch_count=1)
    await declare_topology(channel)
    queue = await channel.get_queue(JOBS_QUEUE)
    tag = await queue.consume(worker.handle)
    return channel, queue, tag


def _insert(pool, video="/x.mp4", max_attempts=3, targets=()):
    with pool.connection() as conn:
        return db.insert_job(
            conn, video_path=str(video), source_lang=None, target_langs=list(targets),
            vad_enabled=False, duration_seconds=None, max_attempts=max_attempts,
        )


async def _wait_for(predicate, timeout: float, interval: float = 0.5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await asyncio.to_thread(predicate):
            return True
        await asyncio.sleep(interval)
    return False


@pytest.fixture
def rabbit(pool):
    async def check():
        conn = await aio_pika.connect_robust(RABBIT_URL, timeout=3)
        async with conn:
            ch = await conn.channel()
            await declare_topology(ch)
            q = await ch.declare_queue(JOBS_QUEUE, passive=True)
            if q.declaration_result.consumer_count:
                pytest.skip("another consumer is attached to subtitle.jobs")
            await q.purge()
            await (await ch.get_queue(DEAD_QUEUE)).purge()

    try:
        asyncio.run(check())
    except pytest.skip.Exception:
        raise
    except Exception as exc:
        pytest.skip(f"RabbitMQ not reachable: {exc}")
    return RABBIT_URL


def test_forced_failure_walks_retry_queue_then_dead_queue(pool, rabbit):
    job_id = _insert(pool, max_attempts=2)

    async def scenario():
        publisher = await Publisher.connect(rabbit, pool)
        worker = Worker(
            worker_id="it-retry",
            store=PgJobStore(pool, 45),
            publisher=publisher,
            run=lambda j, w: (_ for _ in ()).throw(RetryableError("forced 503")),
        )
        channel, queue, tag = await _consumer(publisher, worker)
        await publisher.publish_job(job_id)

        def status():
            with pool.connection() as conn:
                return db.get_job(conn, job_id)["status"]

        assert await _wait_for(lambda: status() == "retrying", 10)
        assert await _wait_for(lambda: status() == "failed", 50)
        await queue.cancel(tag)

        dead = await channel.get_queue(DEAD_QUEUE)
        msg = None
        for _ in range(20):
            msg = await dead.get(fail=False)
            if msg:
                break
            await asyncio.sleep(0.25)
        assert msg is not None
        await msg.ack()
        assert json.loads(msg.body)["job_id"] == str(job_id)
        await publisher.close()

    asyncio.run(scenario())
    with pool.connection() as conn:
        job = db.get_job(conn, job_id)
    assert job["attempts"] == 2
    assert "forced 503" in job["error"]


def test_worker_killed_mid_job_resumes_without_second_sarvam_job(pool, rabbit, settings, media_factory):
    video = media_factory(seconds=3)
    job_id = _insert(pool, video=video)
    client = FakeSarvam()
    client.state.result = stt_result([(0.2, 1.5, "नमस्ते।")])
    deps = Deps(pool=pool, settings=settings, make_sarvam=lambda: client)

    release = threading.Event()
    original_wait = type(client.speech_to_text_job.create_job()).wait_until_complete
    client.state.created.clear()

    class WorkerKilled(BaseException):
        """Escapes every `except Exception`, like a process that just vanishes."""

    def blocking_wait(self, poll_interval=5, timeout=600):
        release.wait(60)
        raise WorkerKilled()

    async def scenario():
        # Worker A: lease 0 minutes so a takeover is allowed as soon as A dies.
        pub_a = await Publisher.connect(rabbit, pool)
        worker_a = Worker(
            worker_id="worker-a", store=PgJobStore(pool, 0), publisher=pub_a,
            run=lambda j, w: run_job(j, w, deps),
        )
        from tests import fakes

        fakes.FakeJob.wait_until_complete = blocking_wait
        try:
            await _consumer(pub_a, worker_a)
            await pub_a.publish_job(job_id)

            def sarvam_job_created():
                with pool.connection() as conn:
                    step = db.get_step(conn, job_id, "stt")
                    return bool(step and step["provider_job_id"])

            assert await _wait_for(sarvam_job_created, 15, 0.1)
            await pub_a.connection.close()  # simulate kill -9: message is never acked
            fakes.FakeJob.wait_until_complete = original_wait

            # Worker B picks up the redelivered message.
            pub_b = await Publisher.connect(rabbit, pool)
            worker_b = Worker(
                worker_id="worker-b", store=PgJobStore(pool, 45), publisher=pub_b,
                run=lambda j, w: run_job(j, w, deps),
            )
            _, queue_b, tag_b = await _consumer(pub_b, worker_b)

            def done():
                with pool.connection() as conn:
                    return db.get_job(conn, job_id)["status"] == "done"

            assert await _wait_for(done, 30)
            await queue_b.cancel(tag_b)
            await pub_b.close()
        finally:
            fakes.FakeJob.wait_until_complete = original_wait
            release.set()

    asyncio.run(scenario())
    assert len(client.state.created) == 1
    assert client.state.attached == client.state.created
    with pool.connection() as conn:
        n = conn.execute(
            "SELECT count(*) AS n FROM usage_events WHERE job_id=%s AND step='stt'", (job_id,)
        ).fetchone()["n"]
    assert n == 1
