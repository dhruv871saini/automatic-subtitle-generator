CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE jobs (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  status text NOT NULL DEFAULT 'queued',   -- queued|running|retrying|done|failed
  video_path text NOT NULL,
  source_lang text,
  target_langs text[] NOT NULL DEFAULT '{}',
  vad_enabled boolean NOT NULL DEFAULT false,   -- snapshot of VAD_ENABLED at creation
  duration_seconds numeric,
  attempts int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL DEFAULT 3,
  locked_by text,
  locked_until timestamptz,
  last_published_at timestamptz,
  error text,
  result jsonb,                             -- {"srt": {"hi-IN": "path", "ur-IN": "path"}}
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE job_steps (                    -- makes retries safe and cheap
  job_id uuid REFERENCES jobs(id) ON DELETE CASCADE,
  step text NOT NULL,                       -- extract_audio|vad|stt|cues|translate:<lang>
  status text NOT NULL,                     -- running|done|failed
  provider_job_id text,                     -- Sarvam batch job id
  output_path text,
  meta jsonb,                               -- vad: spans, original_s, trimmed_s
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, step)
);

CREATE TABLE usage_events (                 -- cost ledger
  id bigserial PRIMARY KEY,
  job_id uuid NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  step text NOT NULL,
  provider text NOT NULL,
  model text,
  unit text NOT NULL,                       -- audio_second|character
  quantity numeric NOT NULL,
  unit_price numeric NOT NULL,              -- snapshot
  cost numeric NOT NULL,
  currency text NOT NULL DEFAULT 'INR',
  meta jsonb,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX jobs_status_created ON jobs (status, created_at);
