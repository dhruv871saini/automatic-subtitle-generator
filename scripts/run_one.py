"""Run the whole pipeline for one video in this process (no RabbitMQ).

    python scripts/run_one.py video.mp4 --targets ur-IN [--source-lang hi-IN]
    python scripts/run_one.py --job-id <uuid>        # resume an existing job

Needs Postgres (docker compose up -d postgres) and SARVAM_API_KEY in .env.
"""

import argparse
import json
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import db  # noqa: E402
from app.config import ensure_vad_ready, get_settings  # noqa: E402
from app.errors import PermanentError, PipelineError  # noqa: E402
from app.log import setup_logging  # noqa: E402
from app.pipeline import audio  # noqa: E402
from app.pipeline.runner import default_deps, run_job  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("video", nargs="?", type=Path)
    parser.add_argument("--targets", default="", help="comma-separated, e.g. ur-IN,en-IN")
    parser.add_argument("--source-lang", default=None)
    parser.add_argument("--job-id", default=None, help="resume an existing job")
    args = parser.parse_args()

    setup_logging()
    settings = get_settings()
    ensure_vad_ready(settings)
    worker_id = f"run_one@{socket.gethostname()}"
    pool = db.make_pool(settings.DATABASE_URL)
    try:
        with pool.connection() as conn:
            if args.job_id:
                job_id = args.job_id
            else:
                if not args.video:
                    parser.error("video is required unless --job-id is given")
                video = args.video.resolve()
                info = audio.probe(video)
                audio.validate_media(info, settings.MAX_VIDEO_SECONDS)
                job_id = db.insert_job(
                    conn,
                    video_path=str(video),
                    source_lang=args.source_lang,
                    target_langs=[t.strip() for t in args.targets.split(",") if t.strip()],
                    vad_enabled=settings.VAD_ENABLED,
                    duration_seconds=info.duration,
                    max_attempts=settings.MAX_ATTEMPTS,
                )
                print(f"created job {job_id}")
            if db.claim_job(conn, job_id, worker_id, settings.JOB_LEASE_MINUTES) is None:
                print("job is not claimable (done, failed, locked, or out of attempts)")
                return 1

        try:
            result = run_job(job_id, worker_id, default_deps(pool, settings))
        except PipelineError as exc:
            with pool.connection() as conn:
                if isinstance(exc, PermanentError):
                    db.mark_failed(conn, job_id, str(exc))
                else:
                    db.mark_retrying(conn, job_id, str(exc))
            print(f"job {job_id} {type(exc).__name__}: {exc}")
            if not isinstance(exc, PermanentError):
                print(f"resume with: python scripts/run_one.py --job-id {job_id}")
            return 2
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    finally:
        pool.close()


if __name__ == "__main__":
    raise SystemExit(main())
