"""Raw SQL access. Connections are autocommit; use `conn.transaction()` when several
statements must succeed or fail together."""

from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool

Row = dict[str, Any]


def make_pool(database_url: str, min_size: int = 1, max_size: int = 4) -> ConnectionPool:
    return ConnectionPool(
        database_url,
        min_size=min_size,
        max_size=max_size,
        kwargs={"autocommit": True, "row_factory": dict_row},
        open=True,
    )


def ping(conn: Connection) -> bool:
    return conn.execute("SELECT 1 AS ok").fetchone() is not None


# ---------------------------------------------------------------- jobs


def insert_job(
    conn: Connection,
    *,
    video_path: str,
    source_lang: str | None,
    target_langs: list[str],
    vad_enabled: bool,
    duration_seconds: float,
    max_attempts: int,
) -> UUID:
    row = conn.execute(
        """
        INSERT INTO jobs (video_path, source_lang, target_langs, vad_enabled,
                          duration_seconds, max_attempts)
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING id
        """,
        (video_path, source_lang, target_langs, vad_enabled, duration_seconds, max_attempts),
    ).fetchone()
    assert row is not None
    return row["id"]


def get_job(conn: Connection, job_id: UUID | str) -> Row | None:
    return conn.execute("SELECT * FROM jobs WHERE id = %s", (str(job_id),)).fetchone()


CLAIM_SQL = """
UPDATE jobs
SET status='running', locked_by=%(worker)s,
    locked_until = now() + make_interval(mins => %(lease)s),
    attempts = attempts + 1, updated_at = now()
WHERE id = %(id)s
  AND attempts < max_attempts
  AND (status IN ('queued','retrying') OR (status='running' AND locked_until < now()))
RETURNING *
"""


def claim_job(conn: Connection, job_id: UUID | str, worker: str, lease_minutes: int) -> Row | None:
    return conn.execute(
        CLAIM_SQL, {"id": str(job_id), "worker": worker, "lease": lease_minutes}
    ).fetchone()


def mark_published(conn: Connection, job_id: UUID | str) -> None:
    conn.execute(
        "UPDATE jobs SET last_published_at = now() WHERE id = %s", (str(job_id),)
    )


def mark_done(conn: Connection, job_id: UUID | str, result: dict[str, Any]) -> None:
    conn.execute(
        """
        UPDATE jobs SET status='done', result=%s, error=NULL,
               locked_by=NULL, locked_until=NULL, updated_at=now()
        WHERE id = %s
        """,
        (Jsonb(result), str(job_id)),
    )


def mark_retrying(conn: Connection, job_id: UUID | str, error: str) -> None:
    conn.execute(
        """
        UPDATE jobs SET status='retrying', error=%s,
               locked_by=NULL, locked_until=NULL, updated_at=now()
        WHERE id = %s
        """,
        (error, str(job_id)),
    )


def mark_failed(conn: Connection, job_id: UUID | str, error: str) -> None:
    conn.execute(
        """
        UPDATE jobs SET status='failed', error=%s,
               locked_by=NULL, locked_until=NULL, updated_at=now()
        WHERE id = %s
        """,
        (error, str(job_id)),
    )


def set_job_duration(conn: Connection, job_id: UUID | str, duration: float) -> None:
    conn.execute(
        "UPDATE jobs SET duration_seconds=%s, updated_at=now() WHERE id=%s",
        (duration, str(job_id)),
    )


SWEEP_SQL = """
UPDATE jobs SET last_published_at = now()
WHERE id IN (
  SELECT id FROM jobs
  WHERE (last_published_at IS NULL OR last_published_at < now() - interval '5 minutes')
    AND attempts < max_attempts
    AND (
          (status = 'queued'   AND created_at < now() - interval '2 minutes')
       OR (status = 'running'  AND locked_until < now())
       OR (status = 'retrying' AND updated_at < now() - interval '15 minutes')
    )
  ORDER BY created_at
  LIMIT %s
  FOR UPDATE SKIP LOCKED
)
RETURNING id
"""

FAIL_EXHAUSTED_SQL = """
UPDATE jobs SET status='failed',
       error = coalesce(error, '') || ' [lease expired after last attempt]',
       locked_by=NULL, locked_until=NULL, updated_at=now()
WHERE attempts >= max_attempts
  AND ((status = 'running' AND locked_until < now())
       OR (status = 'retrying' AND updated_at < now() - interval '15 minutes'))
RETURNING id
"""


def jobs_to_republish(conn: Connection, limit: int = 100) -> list[UUID]:
    """Pick stuck jobs and stamp last_published_at in one statement, so several
    workers sweeping at once do not all republish the same job."""
    return [r["id"] for r in conn.execute(SWEEP_SQL, (limit,)).fetchall()]


def fail_exhausted_jobs(conn: Connection) -> list[UUID]:
    return [r["id"] for r in conn.execute(FAIL_EXHAUSTED_SQL).fetchall()]


# ---------------------------------------------------------------- steps


def get_step(conn: Connection, job_id: UUID | str, step: str) -> Row | None:
    return conn.execute(
        "SELECT * FROM job_steps WHERE job_id=%s AND step=%s", (str(job_id), step)
    ).fetchone()


def upsert_step(
    conn: Connection,
    job_id: UUID | str,
    step: str,
    status: str,
    *,
    provider_job_id: str | None = None,
    output_path: str | None = None,
    meta: dict[str, Any] | None = None,
) -> None:
    """Insert or update a step. Fields passed as None keep their stored value."""
    conn.execute(
        """
        INSERT INTO job_steps (job_id, step, status, provider_job_id, output_path, meta)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (job_id, step) DO UPDATE SET
          status = EXCLUDED.status,
          provider_job_id = coalesce(EXCLUDED.provider_job_id, job_steps.provider_job_id),
          output_path = coalesce(EXCLUDED.output_path, job_steps.output_path),
          meta = coalesce(EXCLUDED.meta, job_steps.meta),
          updated_at = now()
        """,
        (
            str(job_id),
            step,
            status,
            provider_job_id,
            output_path,
            Jsonb(meta) if meta is not None else None,
        ),
    )


def clear_step_provider_job_id(conn: Connection, job_id: UUID | str, step: str) -> None:
    conn.execute(
        "UPDATE job_steps SET provider_job_id=NULL, updated_at=now() WHERE job_id=%s AND step=%s",
        (str(job_id), step),
    )


def list_steps(conn: Connection, job_id: UUID | str) -> list[Row]:
    return conn.execute(
        "SELECT * FROM job_steps WHERE job_id=%s ORDER BY updated_at", (str(job_id),)
    ).fetchall()


# ---------------------------------------------------------------- usage


def insert_usage(
    conn: Connection,
    *,
    job_id: UUID | str,
    step: str,
    provider: str,
    model: str | None,
    unit: str,
    quantity: float,
    unit_price: float,
    cost: float,
    meta: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO usage_events (job_id, step, provider, model, unit, quantity,
                                  unit_price, cost, meta)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            str(job_id),
            step,
            provider,
            model,
            unit,
            quantity,
            unit_price,
            cost,
            Jsonb(meta) if meta is not None else None,
        ),
    )


def total_cost(conn: Connection, job_id: UUID | str) -> float:
    row = conn.execute(
        "SELECT coalesce(sum(cost), 0) AS total FROM usage_events WHERE job_id=%s",
        (str(job_id),),
    ).fetchone()
    return float(row["total"]) if row else 0.0
