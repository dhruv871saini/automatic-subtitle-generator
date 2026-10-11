"""Turn Sarvam chunk timestamps into readable subtitle cues."""

import math
import re
import textwrap
from collections.abc import Iterable, Mapping
from typing import Any

from app.models import Cue, Segment

MAX_CUE_CHARS = 80
LINE_WIDTH = 42
MIN_CUE_SECONDS = 0.2
CUE_GAP_SECONDS = 0.04
MAX_CHARS_PER_SECOND = 20.0

_SENTENCE_END = re.compile(r"(?<=[.?!।])\s+")


def to_segments(result: Mapping[str, Any]) -> list[Segment]:
    """Zip Sarvam chunk texts with their start/end times, dropping empty text.
    The batch JSON names the text list `chunks`; the SDK's TimestampsModel calls it
    `words`. Both are accepted."""
    ts = result.get("timestamps") or {}
    texts = ts.get("chunks") or ts.get("words") or []
    starts = ts.get("start_time_seconds") or []
    ends = ts.get("end_time_seconds") or []
    segments: list[Segment] = []
    for text, start, end in zip(texts, starts, ends):
        text = (text or "").strip()
        if text:
            segments.append(Segment(start=float(start), end=float(end), text=text))
    return segments


def build_cues(segments: Iterable[Segment], max_chars: int = MAX_CUE_CHARS) -> list[Cue]:
    cues: list[Cue] = []
    for seg in segments:
        pieces = split_text(seg["text"], max_chars)
        cues.extend(_share_time(seg["start"], seg["end"], pieces))
    cues.sort(key=lambda c: c.start)
    return _remove_overlaps(cues)


def split_text(text: str, max_chars: int = MAX_CUE_CHARS) -> list[str]:
    """Split at sentence-ending punctuation, then split anything still longer than
    `max_chars` into balanced parts."""
    pieces: list[str] = []
    for sentence in _SENTENCE_END.split(text.strip()):
        sentence = " ".join(sentence.split())
        if not sentence:
            continue
        if len(sentence) <= max_chars:
            pieces.append(sentence)
        else:
            pieces.extend(_split_long(sentence, max_chars))
    return pieces


def _split_long(text: str, max_chars: int) -> list[str]:
    words = text.split()
    if len(words) == 1:
        return [text[i : i + max_chars] for i in range(0, len(text), max_chars)]
    n = min(math.ceil(len(text) / max_chars), len(words))
    while True:
        parts = _balanced(words, n)
        if all(len(p) <= max_chars for p in parts) or n >= len(words):
            return parts
        n += 1


def _balanced(words: list[str], n: int) -> list[str]:
    """Cut `words` into n parts whose character lengths are as equal as possible."""
    positions = [0]
    for w in words:
        positions.append(positions[-1] + len(w) + (1 if positions[-1] else 0))
    total = positions[-1]
    cuts = [0]
    for k in range(1, n):
        target = k * total / n
        lo = cuts[-1] + 1
        hi = len(words) - (n - k)
        best = min(range(lo, hi + 1), key=lambda i: abs(positions[i] - target))
        cuts.append(best)
    cuts.append(len(words))
    return [" ".join(words[a:b]) for a, b in zip(cuts, cuts[1:]) if b > a]


def _share_time(start: float, end: float, pieces: list[str]) -> list[Cue]:
    total_chars = sum(len(p) for p in pieces)
    if not pieces or total_chars == 0:
        return []
    duration = max(0.0, end - start)
    cues: list[Cue] = []
    t = start
    for i, piece in enumerate(pieces):
        piece_end = end if i == len(pieces) - 1 else t + duration * len(piece) / total_chars
        cues.append(Cue(start=t, end=piece_end, text=piece))
        t = piece_end
    return cues


def _remove_overlaps(cues: list[Cue]) -> list[Cue]:
    out: list[Cue] = []
    for i, cue in enumerate(cues):
        end = cue.end
        if i + 1 < len(cues):
            end = min(end, cues[i + 1].start - CUE_GAP_SECONDS)
        end = max(end, cue.start + MIN_CUE_SECONDS)
        out.append(Cue(start=cue.start, end=end, text=cue.text))
    return out


def wrap2(text: str, width: int = LINE_WIDTH) -> str:
    """At most 2 lines of about `width` characters."""
    lines = textwrap.wrap(text, width)
    if len(lines) <= 2:
        return "\n".join(lines)
    words = text.split()
    if len(words) < 2:
        return text
    first, second = _balanced(words, 2)
    return f"{first}\n{second}"


def reading_speed_warnings(cues: Iterable[Cue]) -> list[str]:
    warnings: list[str] = []
    for i, cue in enumerate(cues, start=1):
        duration = max(cue.end - cue.start, 1e-6)
        cps = len(cue.text) / duration
        if cps > MAX_CHARS_PER_SECOND:
            warnings.append(f"cue {i}: {cps:.1f} chars/s")
        if wrap2(cue.text).count("\n") + 1 > 2:
            warnings.append(f"cue {i}: more than 2 lines")
    return warnings
