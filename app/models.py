from dataclasses import dataclass
from typing import Any, TypedDict
from uuid import UUID

from pydantic import BaseModel


class Segment(TypedDict):
    start: float
    end: float
    text: str


@dataclass(frozen=True)
class Cue:
    start: float
    end: float
    text: str


class JobMessage(BaseModel):
    job_id: UUID
    v: int = 1


class JobCreated(BaseModel):
    job_id: UUID
    status: str


class JobStatus(BaseModel):
    job_id: UUID
    status: str
    attempts: int
    max_attempts: int
    error: str | None
    source_lang: str | None
    target_langs: list[str]
    languages_available: list[str]
    vad_enabled: bool
    duration_seconds: float | None
    total_cost_inr: float
    vad: dict[str, Any] | None
