"""Map times on the trimmed (silence-removed) audio back to real video time.

`spans` are the kept regions in real time. Span i starts at `offsets[i]` on the
trimmed timeline; `total` is the trimmed length.
"""

from bisect import bisect_left, bisect_right
from collections.abc import Sequence

from app.models import Segment


class TimeMap:
    def __init__(self, spans: Sequence[tuple[float, float]]):
        if not spans:
            raise ValueError("TimeMap needs at least one span")
        self.spans: list[tuple[float, float]] = [(float(a), float(b)) for a, b in spans]
        self.offsets: list[float] = []
        acc = 0.0
        for start, end in self.spans:
            if end < start:
                raise ValueError(f"span end before start: {(start, end)}")
            self.offsets.append(acc)
            acc += end - start
        self.total: float = acc

    def _i(self, t: float, is_end: bool) -> int:
        """Span index for trimmed time t. A start on a seam belongs to the next span,
        an end on a seam belongs to the earlier span."""
        i = (bisect_left(self.offsets, t) if is_end else bisect_right(self.offsets, t)) - 1
        return max(0, min(i, len(self.spans) - 1))

    def to_original(self, t: float, is_end: bool = False) -> float:
        i = self._i(t, is_end)
        start, end = self.spans[i]
        return max(start, min(end, start + (t - self.offsets[i])))

    def span_trimmed_range(self, i: int) -> tuple[float, float]:
        start, end = self.spans[i]
        return self.offsets[i], self.offsets[i] + (end - start)


def remap_segment(seg: Segment, tm: TimeMap) -> list[Segment]:
    """Remap a segment to real time, splitting it at every seam it crosses.
    Words are shared between the pieces in proportion to each piece's duration."""
    start, end = float(seg["start"]), float(seg["end"])
    first, last = tm._i(start, is_end=False), tm._i(end, is_end=True)
    if first >= last:
        return [
            Segment(
                start=tm.to_original(start),
                end=tm.to_original(end, is_end=True),
                text=seg["text"],
            )
        ]

    pieces: list[tuple[float, float]] = []
    for i in range(first, last + 1):
        lo, hi = tm.span_trimmed_range(i)
        p_start, p_end = max(start, lo), min(end, hi)
        if p_end > p_start:
            pieces.append((p_start, p_end))

    texts = _share_words(seg["text"], [b - a for a, b in pieces])
    return [
        Segment(
            start=tm.to_original(a),
            end=tm.to_original(b, is_end=True),
            text=text,
        )
        for (a, b), text in zip(pieces, texts)
        if text
    ]


def _share_words(text: str, durations: list[float]) -> list[str]:
    words = text.split()
    total = sum(durations)
    if total <= 0:
        return [" ".join(words)] + [""] * (len(durations) - 1)
    out: list[str] = []
    taken = 0
    cum = 0.0
    for k, dur in enumerate(durations):
        cum += dur
        upto = len(words) if k == len(durations) - 1 else round(len(words) * cum / total)
        out.append(" ".join(words[taken:upto]))
        taken = max(taken, upto)
    return out
