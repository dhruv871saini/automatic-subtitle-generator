"""One robust connection and confirm-mode channel per process."""

import asyncio
import json
import logging
from uuid import UUID

import aio_pika
from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractRobustChannel, AbstractRobustConnection
from psycopg_pool import ConnectionPool

from app import db
from app.mq.topology import JOB_ROUTING_KEY, RETRY_TIERS_MS, Topology, declare_topology

log = logging.getLogger(__name__)


def build_message(job_id: UUID | str) -> Message:
    return Message(
        json.dumps({"job_id": str(job_id), "v": 1}).encode(),
        content_type="application/json",
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=str(job_id),
    )


class Publisher:
    def __init__(
        self,
        connection: AbstractRobustConnection,
        channel: AbstractRobustChannel,
        topology: Topology,
        pool: ConnectionPool,
    ):
        self.connection = connection
        self.channel = channel
        self.topology = topology
        self.pool = pool

    @classmethod
    async def connect(cls, url: str, pool: ConnectionPool) -> "Publisher":
        connection = await aio_pika.connect_robust(url)
        channel = await connection.channel(publisher_confirms=True)
        topology = await declare_topology(channel)
        return cls(connection, channel, topology, pool)

    async def publish_job(self, job_id: UUID | str, delay_tier: str | None = None) -> None:
        """Publish and wait for the broker confirm, then stamp jobs.last_published_at."""
        message = build_message(job_id)
        if delay_tier is None:
            await self.topology.main.publish(message, routing_key=JOB_ROUTING_KEY)
        else:
            if delay_tier not in RETRY_TIERS_MS:
                raise ValueError(f"unknown retry tier {delay_tier!r}")
            await self.topology.retry.publish(message, routing_key=delay_tier)
        await asyncio.to_thread(self._mark_published, job_id)
        log.info("published", extra={"job_id": str(job_id), "delay_tier": delay_tier})

    def _mark_published(self, job_id: UUID | str) -> None:
        with self.pool.connection() as conn:
            db.mark_published(conn, job_id)

    def is_connected(self) -> bool:
        return not self.connection.is_closed and not self.channel.is_closed

    async def close(self) -> None:
        await self.connection.close()
