"""In-memory stand-ins for the Sarvam SDK, matching the real method names."""

import json
import os
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any


@dataclass
class FakeSarvamState:
    created: list[str] = field(default_factory=list)
    attached: list[str] = field(default_factory=list)
    uploads: list[list[str]] = field(default_factory=list)
    started: list[str] = field(default_factory=list)
    create_kwargs: list[dict[str, Any]] = field(default_factory=list)
    translate_calls: list[dict[str, Any]] = field(default_factory=list)
    job_states: dict[str, str] = field(default_factory=dict)
    result: dict[str, Any] = field(default_factory=dict)
    final_state: str = "Completed"
    file_state: str = "Success"
    file_error: str | None = None
    wait_raises: BaseException | None = None
    translate_fn: Any = None


class FakeJob:
    def __init__(self, job_id: str, state: FakeSarvamState):
        self._job_id = job_id
        self._s = state

    @property
    def job_id(self) -> str:
        return self._job_id

    def get_status(self):
        return SimpleNamespace(job_state=self._s.job_states.get(self._job_id, "Accepted"), error_message=None)

    def upload_files(self, file_paths, timeout=60.0):
        for p in file_paths:
            assert os.path.exists(p), p
        self._s.uploads.append(list(file_paths))
        self._last_file = os.path.basename(file_paths[0])
        return True

    def start(self):
        self._s.started.append(self._job_id)
        self._s.job_states[self._job_id] = "Running"

    def wait_until_complete(self, poll_interval=5, timeout=600):
        if self._s.wait_raises is not None:
            raise self._s.wait_raises
        self._s.job_states[self._job_id] = self._s.final_state
        return SimpleNamespace(job_state=self._s.final_state, error_message="boom")

    def get_file_results(self):
        info = {
            "file_name": self._file_name(),
            "status": self._s.file_state,
            "error_message": self._s.file_error,
            "output_file": "0.json",
        }
        ok = self._s.file_state == "Success"
        return {"successful": [info] if ok else [], "failed": [] if ok else [info]}

    def download_outputs(self, output_dir):
        os.makedirs(output_dir, exist_ok=True)
        path = os.path.join(output_dir, f"{self._file_name()}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self._s.result, f, ensure_ascii=False)
        return True

    def _file_name(self) -> str:
        if self._s.uploads:
            return os.path.basename(self._s.uploads[-1][0])
        return getattr(self, "_last_file", "audio.mp3")


class FakeSttJobs:
    def __init__(self, state: FakeSarvamState):
        self._s = state

    def create_job(self, **kwargs):
        job_id = f"sarvam-{len(self._s.created) + 1}"
        self._s.created.append(job_id)
        self._s.create_kwargs.append(kwargs)
        self._s.job_states[job_id] = "Accepted"
        return FakeJob(job_id, self._s)

    def get_job(self, job_id):
        self._s.attached.append(job_id)
        return FakeJob(job_id, self._s)


class FakeText:
    def __init__(self, state: FakeSarvamState):
        self._s = state

    def translate(self, *, input, source_language_code, target_language_code, model=None, **_):
        self._s.translate_calls.append(
            {"input": input, "src": source_language_code, "tgt": target_language_code, "model": model}
        )
        fn = self._s.translate_fn or (lambda text, tgt: f"[{tgt}] {text}")
        return SimpleNamespace(translated_text=fn(input, target_language_code))


class FakeSarvam:
    def __init__(self, state: FakeSarvamState | None = None):
        self.state = state or FakeSarvamState()
        self.speech_to_text_job = FakeSttJobs(self.state)
        self.text = FakeText(self.state)


def stt_result(chunks: list[tuple[float, float, str]], language_code: str = "hi-IN") -> dict[str, Any]:
    return {
        "transcript": " ".join(t for _, _, t in chunks),
        "language_code": language_code,
        "timestamps": {
            "chunks": [t for _, _, t in chunks],
            "start_time_seconds": [s for s, _, _ in chunks],
            "end_time_seconds": [e for _, e, _ in chunks],
        },
    }
