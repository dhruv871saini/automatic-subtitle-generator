import asyncio
import json
import uuid
from dataclasses import dataclass, field
from typing import Any

import pytest

from app.errors import PermanentError, RetryableError
from app.mq.consumer import Worker


@dataclass
class FakeMessage:
    body: bytes
    outcome: list[str] = field(default_factory=list)

    async def ack(self, multiple: bool = False) -> None:
        self.outcome.append("ack")

    async def reject(self, requeue: bool = False) -> None:
        self.outcome.append(f"reject(requeue={requeue})")

    async def nack(self, multiple: bool = False, requeue: bool = True) -> None:
        self.outcome.append(f"nack(requeue={requeue})")


@dataclass
class FakeStore:
    job: dict[str, Any] | None
    calls: list[tuple] = field(default_factory=list)

    def claim(self, job_id, worker_id):
        self.calls.append(("claim", job_id))
        return self.job

    def mark_retrying(self, job_id, error):
        self.calls.append(("retrying", job_id, error))

    def mark_failed(self, job_id, error):
        self.calls.append(("failed", job_id, error))


@dataclass
class FakePublisher:
    published: list[tuple] = field(default_factory=list)
    fail: bool = False

    async def publish_job(self, job_id, delay_tier=None):
        if self.fail:
            raise ConnectionError("broker down")
        self.published.append((job_id, delay_tier))


JOB_ID = uuid.uuid4()


def _msg(payload: Any = None) -> FakeMessage:
    body = payload if isinstance(payload, bytes) else json.dumps(payload or {"job_id": str(JOB_ID), "v": 1}).encode()
    return FakeMessage(body=body)


def _job(attempts: int = 1, max_attempts: int = 3) -> dict[str, Any]:
    return {"id": JOB_ID, "attempts": attempts, "max_attempts": max_attempts}


def _worker(store, publisher=None, run=None) -> Worker:
    return Worker(
        worker_id="w1",
        store=store,
        publisher=publisher or FakePublisher(),
        run=run or (lambda job_id, wid: {"srt": {}}),
    )


def _raise(exc):
    def run(job_id, wid):
        raise exc

    return run


def handle(worker: Worker, msg: FakeMessage) -> None:
    asyncio.run(worker.handle(msg))


def test_success_acks():
    store, msg = FakeStore(_job()), _msg()
    handle(_worker(store), msg)
    assert msg.outcome == ["ack"]
    assert store.calls == [("claim", JOB_ID)]


def test_retryable_with_attempts_left_schedules_retry_then_acks():
    store, pub, msg = FakeStore(_job(attempts=2)), FakePublisher(), _msg()
    handle(_worker(store, pub, _raise(RetryableError("429"))), msg)
    assert msg.outcome == ["ack"]
    assert pub.published == [(JOB_ID, "2m")]
    assert store.calls[-1][0] == "retrying"
    assert "429" in store.calls[-1][2]


def test_first_retry_uses_30s_tier():
    store, pub, msg = FakeStore(_job(attempts=1)), FakePublisher(), _msg()
    handle(_worker(store, pub, _raise(RetryableError("x"))), msg)
    assert pub.published == [(JOB_ID, "30s")]


def test_retryable_exhausted_fails_and_dead_letters():
    store, pub, msg = FakeStore(_job(attempts=3, max_attempts=3)), FakePublisher(), _msg()
    handle(_worker(store, pub, _raise(RetryableError("still 503"))), msg)
    assert msg.outcome == ["reject(requeue=False)"]
    assert pub.published == []
    assert store.calls[-1][0] == "failed"


def test_permanent_fails_and_dead_letters():
    store, pub, msg = FakeStore(_job()), FakePublisher(), _msg()
    handle(_worker(store, pub, _raise(PermanentError("no audio stream"))), msg)
    assert msg.outcome == ["reject(requeue=False)"]
    assert store.calls[-1] == ("failed", JOB_ID, "PermanentError: no audio stream")
    assert pub.published == []


def test_unexpected_exception_is_retryable():
    store, pub, msg = FakeStore(_job()), FakePublisher(), _msg()
    handle(_worker(store, pub, _raise(KeyError("bug"))), msg)
    assert msg.outcome == ["ack"]
    assert pub.published == [(JOB_ID, "30s")]


@pytest.mark.parametrize(
    "body",
    [b"not json", json.dumps({"v": 1}).encode(), json.dumps({"job_id": "nope"}).encode(),
     json.dumps({"job_id": str(JOB_ID), "v": 2}).encode()],
)
def test_malformed_message_rejected_without_requeue(body):
    store, msg = FakeStore(_job()), _msg(body)
    handle(_worker(store), msg)
    assert msg.outcome == ["reject(requeue=False)"]
    assert store.calls == []


def test_job_already_done_is_acked_without_running():
    ran = []
    store, msg = FakeStore(None), _msg()
    handle(_worker(store, run=lambda j, w: ran.append(j)), msg)
    assert msg.outcome == ["ack"]
    assert ran == []


def test_retry_publish_failure_requeues_original():
    store, pub, msg = FakeStore(_job()), FakePublisher(fail=True), _msg()
    handle(_worker(store, pub, _raise(RetryableError("x"))), msg)
    assert msg.outcome == ["nack(requeue=True)"]


def test_shutdown_waits_for_current_job_to_finish_and_ack():
    import time

    store, msg = FakeStore(_job()), _msg()
    worker = _worker(store, run=lambda j, w: time.sleep(0.3))

    async def scenario():
        task = asyncio.create_task(worker.handle(msg))
        await asyncio.sleep(0.05)
        assert msg.outcome == []  # job in progress
        finished = await worker.wait_idle(timeout=5)
        await task
        return finished

    assert asyncio.run(scenario()) is True
    assert msg.outcome == ["ack"]


def test_shutdown_grace_timeout_leaves_message_unacked():
    import threading

    gate = threading.Event()
    store, msg = FakeStore(_job()), _msg()
    worker = _worker(store, run=lambda j, w: gate.wait(5))

    async def scenario():
        task = asyncio.create_task(worker.handle(msg))
        await asyncio.sleep(0.05)
        finished = await worker.wait_idle(timeout=0.1)
        outcome_at_timeout = list(msg.outcome)
        gate.set()
        await task
        return finished, outcome_at_timeout

    finished, outcome_at_timeout = asyncio.run(scenario())
    assert finished is False
    assert outcome_at_timeout == []  # unacked: RabbitMQ redelivers it to another worker


def test_pipeline_runs_off_the_event_loop():
    """While the job runs, the event loop must stay free (heartbeats keep flowing)."""
    import threading
    import time

    store, msg = FakeStore(_job()), _msg()
    main_thread = threading.get_ident()
    seen: dict[str, Any] = {}

    def slow_run(job_id, wid):
        seen["thread"] = threading.get_ident()
        time.sleep(0.3)

    async def scenario():
        ticks = 0

        async def ticker():
            nonlocal ticks
            while True:
                await asyncio.sleep(0.02)
                ticks += 1

        t = asyncio.create_task(ticker())
        await _worker(store, run=slow_run).handle(msg)
        t.cancel()
        return ticks

    ticks = asyncio.run(scenario())
    assert seen["thread"] != main_thread
    assert ticks >= 5
    assert msg.outcome == ["ack"]
