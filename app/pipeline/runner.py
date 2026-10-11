"""Job pipeline. Each stage is a separate function that reads and writes only through
`job_steps` and files under MEDIA_DIR/<job_id>/, so finished stages are skipped on retry
and the pipeline can later be split into stage queues."""

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

from psycopg import Connection
from psycopg_pool import ConnectionPool
from sarvamai import SarvamAI

from app import db
from app.config import Settings
from app.errors import PermanentError, RetryableError
from app.log import job_logger
from app.pipeline import audio, cues as cue_lib, srt_io, stt_sarvam, translate
from app.pipeline.cost import Usage, record_usage, stt_usage, translate_usage
from app.pipeline.timemap import TimeMap, remap_segment

TIMESTAMP_TOLERANCE_SECONDS = 0.5


@dataclass(frozen=True)
class StepResult:
    output_path: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)
    usage: tuple[Usage, ...] = ()


@dataclass(frozen=True)
class Deps:
    pool: ConnectionPool
    settings: Settings
    make_sarvam: Callable[[], SarvamAI]
    run_vad: Callable[..., StepResult] | None = None


def default_deps(pool: ConnectionPool, settings: Settings) -> Deps:
    from app.pipeline.vad import step_vad  # torch itself is only imported when a VAD job runs

    return Deps(
        pool=pool,
        settings=settings,
        make_sarvam=lambda: stt_sarvam.make_client(settings),
        run_vad=step_vad,
    )


def run_step(
    conn: Connection,
    job_id: UUID | str,
    step: str,
    fn: Callable[[], StepResult],
    log: logging.LoggerAdapter,
) -> StepResult:
    """If job_steps shows 'done', return its stored output and skip fn()."""
    row = db.get_step(conn, job_id, step)
    if row and row["status"] == "done":
        log.info("step already done, skipping", extra={"step": step})
        return StepResult(output_path=row["output_path"], meta=row["meta"] or {})

    db.upsert_step(conn, job_id, step, "running")
    started = time.monotonic()
    log.info("step started", extra={"step": step})
    try:
        result = fn()
    except Exception as exc:
        db.upsert_step(conn, job_id, step, "failed")
        log.warning(
            "step failed",
            extra={"step": step, "error": str(exc), "duration_s": round(time.monotonic() - started, 2)},
        )
        raise

    with conn.transaction():
        for usage in result.usage:
            record_usage(conn, job_id, usage)
        db.upsert_step(
            conn, job_id, step, "done", output_path=result.output_path, meta=result.meta
        )
    log.info("step done", extra={"step": step, "duration_s": round(time.monotonic() - started, 2)})
    return result


def run_job(job_id: UUID | str, worker_id: str, deps: Deps) -> dict[str, Any]:
    settings = deps.settings
    with deps.pool.connection() as conn:
        job = db.get_job(conn, job_id)
        if job is None:
            raise PermanentError(f"job {job_id} not found")
        log = job_logger(
            "app.pipeline", job_id=str(job_id), worker_id=worker_id, attempt=job["attempts"]
        )
        work = settings.MEDIA_DIR / str(job_id)
        work.mkdir(parents=True, exist_ok=True)

        extracted = run_step(
            conn, job_id, "extract_audio",
            lambda: step_extract_audio(Path(job["video_path"]), work, settings), log,
        )
        duration = float(extracted.meta["duration_seconds"])
        if job["duration_seconds"] is None:
            db.set_job_duration(conn, job_id, duration)

        if job["vad_enabled"]:
            if deps.run_vad is None:
                raise PermanentError("job has vad_enabled=true but VAD is not available")
            vad = run_step(
                conn, job_id, "vad",
                lambda: deps.run_vad(Path(extracted.output_path), work, settings), log,
            )
            audio_to_send = Path(vad.output_path)
            tm = TimeMap([tuple(s) for s in vad.meta["spans"]])
        else:
            audio_to_send = Path(extracted.output_path)
            tm = TimeMap([(0.0, duration)])

        client = deps.make_sarvam()
        stt = run_step(
            conn, job_id, "stt",
            lambda: step_stt(
                conn, job_id, client, settings,
                audio_to_send=audio_to_send, work=work, tm=tm,
                source_lang=job["source_lang"], original_seconds=duration,
                vad_enabled=job["vad_enabled"], log=log,
            ),
            log,
        )
        src_lang = stt.meta.get("language_code") or job["source_lang"] or "unknown"

        source = run_step(
            conn, job_id, "cues",
            lambda: step_cues(Path(stt.output_path), tm, work, str(job_id), src_lang, log), log,
        )
        srt_paths: dict[str, str] = {src_lang: source.output_path}

        for tgt in job["target_langs"]:
            if tgt == src_lang:
                continue
            translated = run_step(
                conn, job_id, f"translate:{tgt}",
                lambda tgt=tgt: step_translate(
                    client, settings, Path(source.output_path), work, str(job_id),
                    src=src_lang, tgt=tgt, log=log,
                ),
                log,
            )
            srt_paths[tgt] = translated.output_path

        result = {"srt": srt_paths, "source_lang": src_lang}
        db.mark_done(conn, job_id, result)
        log.info("job done", extra={"languages": list(srt_paths)})
        return result


# ---------------------------------------------------------------- stages


def step_extract_audio(video: Path, work: Path, settings: Settings) -> StepResult:
    out = work / "audio.mp3"
    duration = audio.extract_audio(video, out, settings.MAX_VIDEO_SECONDS)
    return StepResult(output_path=str(out), meta={"duration_seconds": duration})


def step_stt(
    conn: Connection,
    job_id: UUID | str,
    client: SarvamAI,
    settings: Settings,
    *,
    audio_to_send: Path,
    work: Path,
    tm: TimeMap,
    source_lang: str | None,
    original_seconds: float,
    vad_enabled: bool,
    log: logging.LoggerAdapter,
) -> StepResult:
    row = db.get_step(conn, job_id, "stt") or {}
    existing = row.get("provider_job_id")
    prior_meta = row.get("meta") or {}
    if existing:
        log.info("re-attaching to existing Sarvam job", extra={"step": "stt", "provider_job_id": existing})

    provider_job_id, result = stt_sarvam.transcribe(
        client, settings,
        audio_path=audio_to_send,
        language_code=source_lang,
        out_dir=work / "stt",
        existing_job_id=existing,
        on_job_created=lambda pid: db.upsert_step(conn, job_id, "stt", "running", provider_job_id=pid),
        on_job_abandoned=lambda: db.clear_step_provider_job_id(conn, job_id, "stt"),
    )

    latest = stt_sarvam.max_timestamp(result)
    if latest > tm.total + TIMESTAMP_TOLERANCE_SECONDS:
        message = f"Sarvam timestamp {latest:.2f}s is beyond the audio length {tm.total:.2f}s"
        if prior_meta.get("timestamp_check_failed"):
            raise PermanentError(message)
        db.upsert_step(conn, job_id, "stt", "failed", meta={**prior_meta, "timestamp_check_failed": True})
        raise RetryableError(message)

    seconds_sent = audio.duration_of(audio_to_send)
    output = work / "stt" / f"{audio_to_send.name}.json"
    return StepResult(
        output_path=str(output),
        meta={
            "provider_job_id": provider_job_id,
            "language_code": result.get("language_code"),
            "seconds_sent": seconds_sent,
        },
        usage=(
            stt_usage(
                settings,
                seconds_sent=seconds_sent,
                original_seconds=original_seconds if vad_enabled else seconds_sent,
                vad_enabled=vad_enabled,
            ),
        ),
    )


def step_cues(
    stt_json: Path,
    tm: TimeMap,
    work: Path,
    job_id: str,
    src_lang: str,
    log: logging.LoggerAdapter,
) -> StepResult:
    result = json.loads(stt_json.read_text(encoding="utf-8"))
    segments = cue_lib.to_segments(result)
    if not segments:
        raise PermanentError("no speech found in the transcript")
    remapped = [r for s in segments for r in remap_segment(s, tm)]
    cues = cue_lib.build_cues(remapped)
    _log_warnings(cues, log, "cues")
    path = srt_io.write_srt(cues, work / f"{job_id}.{src_lang}.srt")
    return StepResult(output_path=str(path), meta={"cue_count": len(cues), "lang": src_lang})


def step_translate(
    client: SarvamAI,
    settings: Settings,
    source_srt: Path,
    work: Path,
    job_id: str,
    *,
    src: str,
    tgt: str,
    log: logging.LoggerAdapter,
) -> StepResult:
    step = f"translate:{tgt}"
    source_cues = srt_io.read_srt(source_srt)
    translated = translate.translate_cues(
        client, source_cues,
        src=src, tgt=tgt,
        model=settings.TRANSLATE_MODEL,
        concurrency=settings.TRANSLATE_CONCURRENCY,
    )
    _log_warnings(translated, log, step)
    path = srt_io.write_srt(translated, work / f"{job_id}.{tgt}.srt")
    chars = translate.characters_sent(source_cues)
    return StepResult(
        output_path=str(path),
        meta={"cue_count": len(translated), "characters": chars, "lang": tgt},
        usage=(translate_usage(settings, lang=tgt, characters=chars),),
    )


def _log_warnings(cues: list, log: logging.LoggerAdapter, step: str) -> None:
    warnings = cue_lib.reading_speed_warnings(cues)
    if warnings:
        log.warning(
            "subtitle readability warnings",
            extra={"step": step, "count": len(warnings), "examples": warnings[:5]},
        )
