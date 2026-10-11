"""Worker process: `python -m app.mq.consumer`.

Manual acks only. The pipeline runs in a thread so the event loop keeps sending
RabbitMQ heartbeats while a long job is in progress.
"""

import asyncio
import logging
import os
import signal
import socket
from collections.abc import Callable
from typing import Any, Protocol
from uuid import UUID

from aio_pika.abc import AbstractIncomingMessage
from psycopg_pool import ConnectionPool
from pydantic import ValidationError

from app import db
from app.config import Settings, ensure_vad_ready, get_settings
from app.errors import PermanentError, RetryableError
from app.log import job_logger, setup_logging
from app.models import JobMessage
from app.mq.publisher import Publisher
from app.mq.retry_policy import retry_tier, should_retry
from app.mq.sweeper import JobPublisher, run_sweeper
from app.mq.topology import JOBS_QUEUE, declare_topology
from app.pipeline.runner import default_deps, run_job

log = logging.getLogger(__name__)

SHUTDOWN_GRACE_SECONDS = 110  # docker-compose stop_grace_period is 120 s
MAX_ERROR_CHARS = 2000


class JobStore(Protocol):
    def claim(self, job_id: UUID, worker_id: str) -> dict[str, Any] | None: ...
    def mark_retrying(self, job_id: UUID, error: str) -> None: ...
    def mark_failed(self, job_id: UUID, error: str) -> None: ...


class PgJobStore:
    def __init__(self, pool: ConnectionPool, lease_minutes: int):
        self.pool = pool
        self.lease_minutes = lease_minutes

    def claim(self, job_id: UUID, worker_id: str) -> dict[str, Any] | None:
        with self.pool.connection() as conn:
            return db.claim_job(conn, job_id, worker_id, self.lease_minutes)

    def mark_retrying(self, job_id: UUID, error: str) -> None:
        with self.pool.connection() as conn:
            db.mark_retrying(conn, job_id, error)

    def mark_failed(self, job_id: UUID, error: str) -> None:
        with self.pool.connection() as conn:
            db.mark_failed(conn, job_id, error)


class Worker:
    def __init__(
        self,
        *,
        worker_id: str,
        store: JobStore,
        publisher: JobPublisher,
        run: Callable[[UUID, str], Any],
    ):
        self.worker_id = worker_id
        self.store = store
        self.publisher = publisher
        self.run = run
        self._idle = asyncio.Event()
        self._idle.set()

    async def handle(self, message: AbstractIncomingMessage) -> None:
        self._idle.clear()
        try:
            await self._handle(message)
        finally:
            self._idle.set()

    async def wait_idle(self, timeout: float) -> bool:
        try:
            await asyncio.wait_for(self._idle.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def _handle(self, message: AbstractIncomingMessage) -> None:
        try:
            payload = JobMessage.model_validate_json(message.body)
            if payload.v != 1:
                raise ValueError(f"unsupported message version {payload.v}")
        except (ValidationError, ValueError) as exc:
            log.error("malformed message rejected", extra={"worker_id": self.worker_id, "error": str(exc)[:300]})
            await message.reject(requeue=False)
            return

        job_id = payload.job_id
        job = await asyncio.to_thread(self.store.claim, job_id, self.worker_id)
        if job is None:
            log.info("job not claimable (done, failed or locked); ack", extra={"job_id": str(job_id), "worker_id": self.worker_id})
            await message.ack()
            return

        jlog = job_logger(__name__, job_id=str(job_id), worker_id=self.worker_id, attempt=job["attempts"])
        jlog.info("job claimed")
        try:
            await asyncio.to_thread(self.run, job_id, self.worker_id)
        except PermanentError as exc:
            jlog.error("permanent failure", extra={"error": str(exc)})
            await asyncio.to_thread(self.store.mark_failed, job_id, _short(exc))
            await message.reject(requeue=False)
            return
        except RetryableError as exc:
            jlog.warning("retryable failure", extra={"error": str(exc)})
            await self._retry_or_fail(message, job, exc, jlog)
            return
        except Exception as exc:
            jlog.exception("unexpected error; treating as retryable")
            await self._retry_or_fail(message, job, exc, jlog)
            return

        await message.ack()
        jlog.info("job acked")

    async def _retry_or_fail(
        self,
        message: AbstractIncomingMessage,
        job: dict[str, Any],
        exc: BaseException,
        jlog: logging.LoggerAdapter,
    ) -> None:
        job_id, attempts = job["id"], job["attempts"]
        error = _short(exc)
        if not should_retry(attempts, job["max_attempts"]):
            jlog.error("attempts exhausted; job failed")
            await asyncio.to_thread(self.store.mark_failed, job_id, error)
            await message.reject(requeue=False)
            return

        await asyncio.to_thread(self.store.mark_retrying, job_id, error)
        tier = retry_tier(attempts)
        try:
            await self.publisher.publish_job(job_id, delay_tier=tier)
        except Exception:
            jlog.exception("retry publish failed; requeueing original message")
            await message.nack(requeue=True)
            return
        jlog.info("scheduled retry", extra={"delay_tier": tier})
        await message.ack()


def _short(exc: BaseException) -> str:
    text = f"{type(exc).__name__}: {exc}"
    return text[:MAX_ERROR_CHARS]


def make_worker_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


async def serve(settings: Settings) -> None:
    worker_id = make_worker_id()
    pool = db.make_pool(settings.DATABASE_URL, min_size=1, max_size=3)
    publisher = await Publisher.connect(settings.RABBITMQ_URL, pool)
    deps = default_deps(pool, settings)
    worker = Worker(
        worker_id=worker_id,
        store=PgJobStore(pool, settings.JOB_LEASE_MINUTES),
        publisher=publisher,
        run=lambda job_id, wid: run_job(job_id, wid, deps),
    )

    channel = await publisher.connection.channel()
    await channel.set_qos(prefetch_count=1)
    await declare_topology(channel)
    queue = await channel.get_queue(JOBS_QUEUE)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    consumer_tag = await queue.consume(worker.handle, no_ack=False)
    sweeper = asyncio.create_task(run_sweeper(pool, publisher, stop))
    log.info("worker started", extra={"worker_id": worker_id, "vad_enabled": settings.VAD_ENABLED})

    await stop.wait()
    log.info("shutdown requested; finishing current job", extra={"worker_id": worker_id})
    await queue.cancel(consumer_tag)
    finished = await worker.wait_idle(SHUTDOWN_GRACE_SECONDS)
    if not finished:
        log.warning("grace period over; unacked job will be redelivered", extra={"worker_id": worker_id})
    await sweeper
    await publisher.close()
    pool.close()
    log.info("worker stopped", extra={"worker_id": worker_id})


def main() -> None:
    setup_logging()
    settings = get_settings()
    ensure_vad_ready(settings)
    asyncio.run(serve(settings))


if __name__ == "__main__":
    main()
