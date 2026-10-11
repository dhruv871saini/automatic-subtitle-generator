"""Exchanges and queues. Declarations are idempotent, so API and worker both call
`declare_topology()` at startup."""

from dataclasses import dataclass

from aio_pika import ExchangeType
from aio_pika.abc import AbstractChannel, AbstractExchange

MAIN_EXCHANGE = "subtitle"
RETRY_EXCHANGE = "subtitle.retry"
DLX_EXCHANGE = "subtitle.dlx"

JOBS_QUEUE = "subtitle.jobs"
DEAD_QUEUE = "subtitle.jobs.dead"

JOB_ROUTING_KEY = "job.created"
DEAD_ROUTING_KEY = "dead"

RETRY_TIERS_MS: dict[str, int] = {"30s": 30_000, "2m": 120_000, "10m": 600_000}


def retry_queue_name(tier: str) -> str:
    return f"{JOBS_QUEUE}.retry.{tier}"


@dataclass(frozen=True)
class Topology:
    main: AbstractExchange
    retry: AbstractExchange
    dlx: AbstractExchange


async def declare_topology(channel: AbstractChannel) -> Topology:
    main = await channel.declare_exchange(MAIN_EXCHANGE, ExchangeType.DIRECT, durable=True)
    retry = await channel.declare_exchange(RETRY_EXCHANGE, ExchangeType.DIRECT, durable=True)
    dlx = await channel.declare_exchange(DLX_EXCHANGE, ExchangeType.DIRECT, durable=True)

    jobs = await channel.declare_queue(
        JOBS_QUEUE,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": DLX_EXCHANGE,
            "x-dead-letter-routing-key": DEAD_ROUTING_KEY,
            "x-delivery-limit": 5,
        },
    )
    await jobs.bind(main, JOB_ROUTING_KEY)

    for tier, ttl_ms in RETRY_TIERS_MS.items():
        queue = await channel.declare_queue(
            retry_queue_name(tier),
            durable=True,
            arguments={
                "x-message-ttl": ttl_ms,
                "x-dead-letter-exchange": MAIN_EXCHANGE,
                "x-dead-letter-routing-key": JOB_ROUTING_KEY,
            },
        )
        await queue.bind(retry, tier)

    dead = await channel.declare_queue(
        DEAD_QUEUE, durable=True, arguments={"x-queue-type": "quorum"}
    )
    await dead.bind(dlx, DEAD_ROUTING_KEY)

    return Topology(main=main, retry=retry, dlx=dlx)
