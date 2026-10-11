"""Sarvam batch speech-to-text.

The batch job API is used because the REST sync endpoint accepts only 30 s of audio
and WebSocket streaming is meant for live audio.
"""

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

from sarvamai import SarvamAI

from app.config import Settings
from app.errors import PermanentError, RetryableError
from app.pipeline.sarvam_errors import sarvam_errors

UPLOAD_TIMEOUT_SECONDS = 900.0
RETRYABLE_FILE_STATES = {"Internal Server Error"}


def make_client(settings: Settings) -> SarvamAI:
    return SarvamAI(api_subscription_key=settings.SARVAM_API_KEY.get_secret_value(), timeout=120)


def transcribe(
    client: SarvamAI,
    settings: Settings,
    *,
    audio_path: Path,
    language_code: str | None,
    out_dir: Path,
    existing_job_id: str | None,
    on_job_created: Callable[[str], None],
    on_job_abandoned: Callable[[], None],
) -> tuple[str, dict[str, Any]]:
    """Run (or re-attach to) a Sarvam batch job and return (provider_job_id, result JSON).

    `on_job_created` must persist the Sarvam job id before anything is uploaded, so a
    crash after this point re-attaches instead of paying for a second job.
    `on_job_abandoned` is called when Sarvam reports the job itself failed; the next
    attempt then starts a fresh job.
    """
    jobs = client.speech_to_text_job
    with sarvam_errors("sarvam stt"):
        if existing_job_id:
            job = jobs.get_job(existing_job_id)
            if job.get_status().job_state == "Accepted":
                # Created but never started: the upload may not have finished.
                job.upload_files(file_paths=[str(audio_path)], timeout=UPLOAD_TIMEOUT_SECONDS)
                job.start()
        else:
            job = jobs.create_job(
                model=settings.STT_MODEL,
                mode=settings.STT_MODE,
                language_code=language_code or "unknown",
                with_timestamps=True,
                with_diarization=False,
            )
            on_job_created(job.job_id)
            job.upload_files(file_paths=[str(audio_path)], timeout=UPLOAD_TIMEOUT_SECONDS)
            job.start()

        status = job.wait_until_complete(
            poll_interval=settings.STT_POLL_INTERVAL_SECONDS,
            timeout=settings.STT_TIMEOUT_SECONDS,
        )
        if str(status.job_state).lower() == "failed":
            on_job_abandoned()
            raise RetryableError(f"sarvam job {job.job_id} failed: {status.error_message}")

        results = job.get_file_results()
        if not results["successful"]:
            failed = results["failed"]
            message = "; ".join(f"{f['status']}: {f['error_message']}" for f in failed)
            if any(f["status"] in RETRYABLE_FILE_STATES for f in failed):
                on_job_abandoned()
                raise RetryableError(f"sarvam job {job.job_id}: {message}")
            raise PermanentError(f"sarvam could not transcribe the audio: {message or 'no output'}")

        job.download_outputs(output_dir=str(out_dir))

    output_file = out_dir / f"{audio_path.name}.json"
    if not output_file.exists():
        raise RetryableError(f"sarvam output missing: {output_file.name}")
    return job.job_id, json.loads(output_file.read_text(encoding="utf-8"))


def max_timestamp(result: dict[str, Any]) -> float:
    ends = (result.get("timestamps") or {}).get("end_time_seconds") or []
    return max((float(e) for e in ends), default=0.0)
