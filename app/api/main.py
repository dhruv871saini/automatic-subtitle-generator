"""HTTP API. Endpoints are plain `def` (run in a thread pool) because they do blocking
DB and file work; publishing hops back onto the event loop with anyio.from_thread."""

import asyncio
import logging
import shutil
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import UUID

import anyio.from_thread
from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile, status
from fastapi.responses import FileResponse, JSONResponse
from psycopg_pool import ConnectionPool

from app import db
from app.config import Settings, ensure_vad_ready, get_settings
from app.errors import PermanentError
from app.languages import STT_LANGUAGES, TRANSLATE_TARGETS
from app.log import setup_logging
from app.models import JobCreated, JobStatus
from app.mq.publisher import Publisher
from app.pipeline import audio

log = logging.getLogger(__name__)

PublisherFactory = Callable[[Settings, ConnectionPool], Awaitable[Any]]
UPLOAD_CHUNK_BYTES = 1024 * 1024


async def _connect_publisher(settings: Settings, pool: ConnectionPool) -> Publisher:
    return await Publisher.connect(settings.RABBITMQ_URL, pool)


class PublisherHolder:
    """Keeps the process-wide publisher; reconnects lazily if startup could not connect."""

    def __init__(self, settings: Settings, pool: ConnectionPool, factory: PublisherFactory):
        self.settings = settings
        self.pool = pool
        self.factory = factory
        self.publisher: Any | None = None
        self._lock = asyncio.Lock()

    async def get(self) -> Any:
        async with self._lock:
            if self.publisher is None:
                self.publisher = await self.factory(self.settings, self.pool)
            return self.publisher

    async def publish_job(self, job_id: UUID) -> None:
        await (await self.get()).publish_job(job_id)

    def is_connected(self) -> bool:
        return self.publisher is not None and self.publisher.is_connected()

    async def close(self) -> None:
        if self.publisher is not None:
            await self.publisher.close()


def create_app(
    settings: Settings | None = None,
    publisher_factory: PublisherFactory = _connect_publisher,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        cfg = settings or get_settings()
        ensure_vad_ready(cfg)
        (cfg.MEDIA_DIR / "uploads").mkdir(parents=True, exist_ok=True)
        pool = db.make_pool(cfg.DATABASE_URL)
        holder = PublisherHolder(cfg, pool, publisher_factory)
        try:
            await holder.get()
        except Exception:
            log.exception("RabbitMQ unavailable at startup; jobs will be published by the sweeper")
        app.state.settings, app.state.pool, app.state.publisher = cfg, pool, holder
        try:
            yield
        finally:
            await holder.close()
            pool.close()

    app = FastAPI(title="Auto-Subtitle Service", lifespan=lifespan)

    @app.post("/videos", status_code=status.HTTP_202_ACCEPTED, response_model=JobCreated)
    def create_video(
        request: Request,
        file: UploadFile = File(...),
        target_langs: str = Form(""),
        source_lang: str | None = Form(None),
    ) -> JobCreated:
        cfg: Settings = request.app.state.settings
        targets = _parse_targets(target_langs)
        source = (source_lang or "").strip() or None
        if source is not None and source not in STT_LANGUAGES:
            raise HTTPException(422, f"unsupported source_lang {source!r}")

        suffix = Path(file.filename or "").suffix.lower()[:10] or ".bin"
        dest = cfg.MEDIA_DIR / "uploads" / f"{uuid.uuid4()}{suffix}"
        with dest.open("wb") as out:
            shutil.copyfileobj(file.file, out, UPLOAD_CHUNK_BYTES)

        try:
            info = audio.probe(dest)
            audio.validate_media(info, cfg.MAX_VIDEO_SECONDS)
        except PermanentError as exc:
            dest.unlink(missing_ok=True)
            raise HTTPException(422, str(exc)) from exc

        with request.app.state.pool.connection() as conn:
            job_id = db.insert_job(
                conn,
                video_path=str(dest),
                source_lang=source,
                target_langs=targets,
                vad_enabled=cfg.VAD_ENABLED,
                duration_seconds=info.duration,
                max_attempts=cfg.MAX_ATTEMPTS,
            )

        try:
            anyio.from_thread.run(request.app.state.publisher.publish_job, job_id)
        except Exception:
            log.exception("publish failed; sweeper will republish", extra={"job_id": str(job_id)})
        log.info("job created", extra={"job_id": str(job_id), "targets": targets, "vad_enabled": cfg.VAD_ENABLED})
        return JobCreated(job_id=job_id, status="queued")

    @app.get("/jobs/{job_id}", response_model=JobStatus)
    def get_job(job_id: UUID, request: Request) -> JobStatus:
        with request.app.state.pool.connection() as conn:
            job = db.get_job(conn, job_id)
            if job is None:
                raise HTTPException(404, "job not found")
            cost = db.total_cost(conn, job_id)
            vad_step = db.get_step(conn, job_id, "vad")
        srt = ((job["result"] or {}).get("srt") or {}) if job["status"] == "done" else {}
        return JobStatus(
            job_id=job["id"],
            status=job["status"],
            attempts=job["attempts"],
            max_attempts=job["max_attempts"],
            error=job["error"],
            source_lang=(job["result"] or {}).get("source_lang") or job["source_lang"],
            target_langs=job["target_langs"],
            languages_available=sorted(srt),
            vad_enabled=job["vad_enabled"],
            duration_seconds=float(job["duration_seconds"]) if job["duration_seconds"] is not None else None,
            total_cost_inr=round(cost, 4),
            vad=_vad_stats(vad_step),
        )

    @app.get("/jobs/{job_id}/subtitles/{lang}")
    def get_subtitles(job_id: UUID, lang: str, request: Request) -> FileResponse:
        with request.app.state.pool.connection() as conn:
            job = db.get_job(conn, job_id)
        if job is None or job["status"] != "done":
            raise HTTPException(404, "subtitles not ready")
        path = ((job["result"] or {}).get("srt") or {}).get(lang)
        if not path or not Path(path).is_file():
            raise HTTPException(404, f"no subtitles for {lang!r}")
        return FileResponse(path, media_type="application/x-subrip", filename=f"{job_id}.{lang}.srt")

    @app.get("/health")
    def health(request: Request) -> JSONResponse:
        try:
            with request.app.state.pool.connection(timeout=3) as conn:
                pg_ok = db.ping(conn)
        except Exception:
            pg_ok = False
        mq_ok = request.app.state.publisher.is_connected()
        body = {"postgres": pg_ok, "rabbitmq": mq_ok}
        return JSONResponse(body, status_code=200 if pg_ok and mq_ok else 503)

    return app


def _parse_targets(raw: str) -> list[str]:
    targets = list(dict.fromkeys(t.strip() for t in raw.split(",") if t.strip()))
    bad = [t for t in targets if t not in TRANSLATE_TARGETS]
    if bad:
        raise HTTPException(422, f"unsupported target_langs: {bad}")
    return targets


def _vad_stats(step: dict[str, Any] | None) -> dict[str, Any] | None:
    if not step or not step.get("meta"):
        return None
    meta = step["meta"]
    return {k: meta.get(k) for k in ("original_seconds", "trimmed_seconds", "saved_ratio")}


app = create_app()
