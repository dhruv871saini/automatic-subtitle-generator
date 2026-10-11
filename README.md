# Auto-Subtitle Service

Upload a video and get back a source-language `.srt`, one translated `.srt` per target
language, and a cost record for that video. Built with FastAPI, RabbitMQ, Postgres and
Sarvam AI (batch speech-to-text and Sarvam Translate).

```
Client -> FastAPI -> Postgres (insert job) -> RabbitMQ (publish {job_id})
                                                   |
                                       Worker consumes message
  ffmpeg extract audio.mp3
        |
        +-- VAD_ENABLED=false --> audio.mp3 goes straight to Sarvam (identity time map)
        |
        +-- VAD_ENABLED=true  --> Silero VAD -> NEW trimmed.mp3 + time map
                                  -> trimmed.mp3 to Sarvam -> remap timestamps
  -> cue builder -> source SRT -> Sarvam Translate -> target SRTs -> job done -> ack
```

- **RabbitMQ is only the transport.** A message is `{"job_id": "<uuid>", "v": 1}`.
- **Postgres is the single source of truth**: job status, steps, retries, time map, costs.
- Delivery is at-least-once, so every step is idempotent. `job_steps` records finished
  steps and the Sarvam job id, so a redelivered message never pays for a second Sarvam job.

## Run with Docker

```
cp .env.example .env              # then set SARVAM_API_KEY
docker compose up -d --build      # starts postgres, rabbitmq, api, worker
docker compose logs -f worker
docker compose up -d --scale worker=3     # more workers = more parallel jobs
docker compose down               # stop (data kept)
docker compose down -v            # stop and DELETE database, queue and media volumes
```

- API: http://localhost:8000 (interactive docs at http://localhost:8000/docs)
- RabbitMQ management UI: http://localhost:15672 (user `app`, password `app`). It shows
  queue depth, the retry queues and the dead queue `subtitle.jobs.dead`.

### VAD switch

To use VAD in containers: set `INSTALL_VAD=true` and `VAD_ENABLED=true` in `.env`, then run
`docker compose up -d --build`. To go back to no VAD: set `VAD_ENABLED=false` and restart
(`docker compose up -d`).

- `VAD_ENABLED` is read once when a job is created and stored in `jobs.vad_enabled`. The
  worker always uses the stored value, so a retry after the switch is flipped never mixes
  the two behaviours within one job.
- `VAD_ENABLED=true` on an image built without `INSTALL_VAD=true` stops both the API and the
  worker at startup with `VAD_ENABLED=true requires INSTALL_VAD=true`.
- With VAD on, speech spans are padded by `VAD_PAD_SECONDS` and only silences longer than
  `VAD_MIN_CUT_SECONDS` are cut. The VAD stats (`original_seconds`, `trimmed_seconds`,
  `saved_ratio`, `spans`) are stored in `job_steps.meta` and in the STT row of `usage_events.meta`.

## API

```
# upload (target_langs is comma-separated; source_lang is optional, Sarvam auto-detects)
curl -F "file=@video.mp4" -F "target_langs=ur-IN,en-IN" -F "source_lang=hi-IN" \
     http://localhost:8000/videos
# -> 202 {"job_id": "...", "status": "queued"}

curl http://localhost:8000/jobs/<job_id>                     # status, cost, VAD stats
curl -OJ http://localhost:8000/jobs/<job_id>/subtitles/hi-IN # download an SRT
curl http://localhost:8000/health                            # postgres + rabbitmq
```

`POST /videos` returns 422 when the file has no audio, is longer than 2 hours, or uses an
unsupported language code. If RabbitMQ is down when you upload, the API still returns 202:
the job is safe in Postgres, and the worker's sweeper publishes it later.

## Local development (without Docker for the app)

```
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
docker compose up -d postgres rabbitmq
cp .env.example .env               # set SARVAM_API_KEY
.venv/bin/python scripts/run_one.py video.mp4 --targets ur-IN    # whole pipeline, no queue
.venv/bin/python scripts/run_one.py --job-id <uuid>              # resume a job
.venv/bin/uvicorn app.api.main:app --reload
.venv/bin/python -m app.mq.consumer
.venv/bin/python scripts/cost_report.py                          # per-job cost and VAD savings
```

For VAD locally: `.venv/bin/pip install torch --index-url https://download.pytorch.org/whl/cpu`
then `.venv/bin/pip install -r requirements-vad.txt`.

## Tests

```
.venv/bin/python -m pytest -q                       # unit tests (Sarvam and RabbitMQ mocked)
RUN_INTEGRATION=1 .venv/bin/python -m pytest -q     # + Postgres/RabbitMQ integration tests
```

Integration tests need `docker compose up -d postgres rabbitmq`. Before running them, stop
the Docker worker (`docker compose stop worker`): the RabbitMQ tests consume from
`subtitle.jobs` and skip themselves if another consumer is attached. The forced-failure test
waits for the real 30 s retry queue, so it takes about 35 s.

## How failures are handled

| Situation | What happens |
|---|---|
| 429, 5xx, network error or timeout | Job set to `retrying`, republished to `subtitle.retry` with a 30 s, 2 m or 10 m delay, original message acked |
| Retryable error on the last attempt | Job set to `failed`, message rejected into `subtitle.jobs.dead` |
| Permanent error (bad file, over 2 h, no speech, invalid key, unsupported language) | Job set to `failed` with the error, message rejected into the dead queue |
| Malformed message | Rejected into the dead queue without touching the database |
| Redelivery of a job that is done, failed, or locked by a live worker | Acked and ignored (claim query returns no row) |
| Worker killed mid-job | The unacked message is redelivered. Another worker takes the job over once `locked_until` has passed (`JOB_LEASE_MINUTES`); until then the sweeper republishes it. Finished steps are skipped and the stored Sarvam job id is re-attached |
| Postgres written but publish failed | The sweeper (every 60 s inside each worker) republishes jobs `queued` for more than 2 minutes |
| SIGTERM / `docker compose stop` | Worker stops consuming, finishes the current job (110 s grace, within compose's 120 s), acks and exits. If time runs out, the job stays unacked and is redelivered |

## Notes from checking the installed SDKs

These details came from reading the installed packages' source, not from guessing:

- `sarvamai` 0.1.35: `speech_to_text_job.create_job(...)` defaults to `with_timestamps=False`,
  so the service passes `with_timestamps=True`. Without it Sarvam returns no timings.
- `speech_to_text_job.get_job(job_id)` returns a handle to an existing job. This is how a
  retry re-attaches instead of paying again. If the job is still `Accepted` (created but
  never started), the file is uploaded again and the job started. Re-uploading costs nothing.
- If Sarvam reports the batch job itself as `Failed`, or a file as `Internal Server Error`,
  the stored job id is cleared and the attempt is retried with a new Sarvam job, since
  nothing billable was produced. A file-level `API Error` is treated as permanent.
- The SDK's `TimestampsModel` names the chunk texts `words`, while the batch output JSON is
  documented as `chunks`. The parser accepts either.
- When `source_lang` is omitted, `language_code="unknown"` is sent, the SDK's documented
  value for auto-detection.
- Sarvam returns 403 (not 401) for an invalid API key. 403 and other 4xx errors are permanent;
  408, 409, 429 and 5xx are retryable.
- `silero_vad.read_audio` needs `torchaudio` or `torchcodec`. To avoid that dependency, the
  service decodes 16 kHz PCM with ffmpeg and builds the tensor with `torch.frombuffer`. The
  same PCM is cut into `trimmed.wav`, so the time map matches the trimmed audio exactly.

## Troubleshooting

- **`schema.sql` changes do nothing.** It runs only when the Postgres volume is first
  created. Later changes need a migration, or `docker compose down -v` (deletes all data).
- **Worker logs "file not found" for uploaded videos.** The API and worker must share the
  `media` volume (mounted at `/data`). Keep the `volumes` entry in the `x-app` block.
- **API or worker fail on first start.** RabbitMQ needs about a minute to become healthy
  the first time; compose waits on its healthcheck, and `restart: unless-stopped` handles the rest.
- **`VAD_ENABLED=true requires INSTALL_VAD=true`.** Set `INSTALL_VAD=true` in `.env` and
  rebuild with `docker compose up -d --build`. To check what a container actually has:
  `docker compose exec worker python -c "from app.config import vad_available; print(vad_available())"`.
  If an old image is still in use, run `docker compose build api worker && docker compose up -d`.
- **`Sarvam rejected the API key (HTTP 403)`.** Check `SARVAM_API_KEY` in `.env`, then
  `docker compose up -d` so the containers pick it up.
- **Job stuck in `running` after a crash.** It is retaken once `locked_until` passes
  (`JOB_LEASE_MINUTES`, default 45). Lower the lease if your jobs are short.
- **Prices.** `STT_INR_PER_HOUR` and `TRANSLATE_INR_PER_10K_CHARS` are snapshotted into
  every `usage_events` row. Check them against Sarvam's pricing page.

## Layout

```
app/
  config.py db.py models.py errors.py log.py languages.py
  api/main.py                      HTTP endpoints
  mq/topology.py publisher.py consumer.py sweeper.py retry_policy.py
  pipeline/audio.py vad.py timemap.py stt_sarvam.py sarvam_errors.py
           cues.py srt_io.py translate.py runner.py cost.py
sql/schema.sql   rabbitmq/rabbitmq.conf
scripts/run_one.py scripts/cost_report.py
tests/
```
