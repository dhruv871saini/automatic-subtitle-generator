"""Republish jobs whose message was lost: Postgres was written but the publish failed,
a worker died holding a lease, or a retry publish never happened."""

import asyncio
import logging
from typing import Protocol
from uuid import UUID

from psycopg_pool import ConnectionPool

from app import db

log = logging.getLogger(__name__)

SWEEP_INTERVAL_SECONDS = 60


class JobPublisher(Protocol):
    async def publish_job(self, job_id: UUID | str, delay_tier: str | None = None) -> None: ...


def find_stuck_jobs(pool: ConnectionPool) -> list[UUID]:
    with pool.connection() as conn:
        for job_id in db.fail_exhausted_jobs(conn):
            log.warning("job failed: lease expired on last attempt", extra={"job_id": str(job_id)})
        return db.jobs_to_republish(conn)


async def sweep_once(pool: ConnectionPool, publisher: JobPublisher) -> int:
    job_ids = await asyncio.to_thread(find_stuck_jobs, pool)
    for job_id in job_ids:
        await publisher.publish_job(job_id)
        log.info("sweeper republished job", extra={"job_id": str(job_id)})
    return len(job_ids)


async def run_sweeper(
    pool: ConnectionPool,
    publisher: JobPublisher,
    stop: asyncio.Event,
    interval: float = SWEEP_INTERVAL_SECONDS,
) -> None:
    while not stop.is_set():
        try:
            await sweep_once(pool, publisher)
        except Exception:
            log.exception("sweeper iteration failed")
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
