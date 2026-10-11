"""Cost ledger. Unit prices are snapshotted into every usage row so later price
changes never rewrite history."""

from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from psycopg import Connection

from app import db
from app.config import Settings

PROVIDER = "sarvam"


@dataclass(frozen=True)
class Usage:
    step: str
    unit: str
    quantity: float
    unit_price: float
    model: str | None = None
    provider: str = PROVIDER
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def cost(self) -> float:
        return compute_cost(self.quantity, self.unit_price)


def compute_cost(quantity: float, unit_price: float) -> float:
    return round(quantity * unit_price, 6)


def stt_usage(
    settings: Settings,
    *,
    seconds_sent: float,
    original_seconds: float,
    vad_enabled: bool,
) -> Usage:
    return Usage(
        step="stt",
        unit="audio_second",
        quantity=round(seconds_sent, 3),
        unit_price=settings.STT_INR_PER_HOUR / 3600,
        model=settings.STT_MODEL,
        meta={
            "original_seconds": round(original_seconds, 3),
            "trimmed_seconds": round(seconds_sent, 3),
            "vad_enabled": vad_enabled,
        },
    )


def translate_usage(settings: Settings, *, lang: str, characters: int) -> Usage:
    return Usage(
        step=f"translate:{lang}",
        unit="character",
        quantity=characters,
        unit_price=settings.TRANSLATE_INR_PER_10K_CHARS / 10_000,
        model=settings.TRANSLATE_MODEL,
        meta={"target_lang": lang},
    )


def record_usage(conn: Connection, job_id: UUID | str, usage: Usage) -> None:
    db.insert_usage(
        conn,
        job_id=job_id,
        step=usage.step,
        provider=usage.provider,
        model=usage.model,
        unit=usage.unit,
        quantity=usage.quantity,
        unit_price=usage.unit_price,
        cost=usage.cost,
        meta=usage.meta,
    )
