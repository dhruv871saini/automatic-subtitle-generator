import os
from datetime import timedelta
from pathlib import Path

import srt

from app.models import Cue
from app.pipeline.cues import wrap2


def compose_srt(cues: list[Cue]) -> str:
    subtitles = [
        srt.Subtitle(
            index=i,
            start=timedelta(seconds=round(cue.start, 3)),
            end=timedelta(seconds=round(cue.end, 3)),
            content=wrap2(cue.text),
        )
        for i, cue in enumerate(cues, start=1)
    ]
    return srt.compose(subtitles, reindex=False)


def write_srt(cues: list[Cue], path: Path) -> Path:
    """Write atomically (temp file + rename) so a crash never leaves half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(compose_srt(cues), encoding="utf-8")
    os.replace(tmp, path)
    return path


def read_srt(path: Path) -> list[Cue]:
    """Read cues back; wrapped lines are joined with a space."""
    return [
        Cue(
            start=sub.start.total_seconds(),
            end=sub.end.total_seconds(),
            text=" ".join(sub.content.split()),
        )
        for sub in srt.parse(path.read_text(encoding="utf-8"))
    ]
