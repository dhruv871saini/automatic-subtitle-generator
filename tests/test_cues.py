import pytest

from app.models import Cue
from app.pipeline.cues import (
    build_cues,
    reading_speed_warnings,
    split_text,
    to_segments,
    wrap2,
)

HALF = "abcde " * 12 + "abc"  # 75 characters


def test_to_segments_zips_and_drops_empty():
    result = {
        "timestamps": {
            "chunks": ["hello", "  ", "world"],
            "start_time_seconds": [0.0, 1.0, 2.0],
            "end_time_seconds": [1.0, 2.0, 3.0],
        }
    }
    assert to_segments(result) == [
        {"start": 0.0, "end": 1.0, "text": "hello"},
        {"start": 2.0, "end": 3.0, "text": "world"},
    ]


def test_to_segments_accepts_sdk_words_key():
    result = {"timestamps": {"words": ["a"], "start_time_seconds": [0], "end_time_seconds": [1]}}
    assert to_segments(result) == [{"start": 0.0, "end": 1.0, "text": "a"}]


def test_to_segments_without_timestamps():
    assert to_segments({"transcript": "x"}) == []


def test_long_chunk_split_into_two_equal_cues():
    # 150 characters of text (two 75-character halves plus the joining space).
    assert len(HALF) == 75
    cues = build_cues([{"start": 0.0, "end": 12.0, "text": f"{HALF} {HALF}"}])
    assert len(cues) == 2
    assert [len(c.text) for c in cues] == [75, 75]
    assert cues[0].start == 0.0
    assert cues[1].start == pytest.approx(6.0)
    assert cues[1].end == pytest.approx(12.0)
    # Each cue was given 6 s; the first loses the 0.04 s gap before the next cue.
    assert 75 / (cues[1].start - cues[0].start) == pytest.approx(12.5)
    assert 75 / (cues[1].end - cues[1].start) == pytest.approx(12.5)
    assert cues[0].end == pytest.approx(6.0 - 0.04)


def test_split_on_sentence_punctuation_including_danda():
    assert split_text("नमस्ते दोस्तों। आप कैसे हैं? Fine. ok") == [
        "नमस्ते दोस्तों।",
        "आप कैसे हैं?",
        "Fine.",
        "ok",
    ]


def test_split_never_exceeds_max_chars():
    text = " ".join(["word"] * 100)
    assert all(len(p) <= 80 for p in split_text(text))


def test_time_shared_by_character_count():
    cues = build_cues([{"start": 10.0, "end": 13.0, "text": "aa. bbbb."}])
    assert [c.text for c in cues] == ["aa.", "bbbb."]
    assert cues[0].start == 10.0
    assert cues[1].start == pytest.approx(10.0 + 3 * 3 / 8)
    assert cues[1].end == 13.0


def test_overlaps_removed_with_gap():
    cues = build_cues(
        [
            {"start": 0.0, "end": 2.5, "text": "first"},
            {"start": 2.0, "end": 4.0, "text": "second"},
        ]
    )
    assert cues[0].end == pytest.approx(2.0 - 0.04)


def test_minimum_duration_kept():
    cues = build_cues(
        [
            {"start": 0.0, "end": 1.0, "text": "first"},
            {"start": 0.1, "end": 1.0, "text": "second"},
        ]
    )
    assert cues[0].end - cues[0].start == pytest.approx(0.2)


def test_wrap2_short_text_single_line():
    assert wrap2("hello world") == "hello world"


def test_wrap2_two_lines():
    out = wrap2("a" * 30 + " " + "b" * 30)
    assert out.split("\n") == ["a" * 30, "b" * 30]


def test_wrap2_falls_back_to_balanced_split_when_three_lines():
    text = " ".join(["abcdefghij"] * 9)  # 98 chars -> 3 lines at width 42
    out = wrap2(text)
    lines = out.split("\n")
    assert len(lines) == 2
    assert " ".join(lines) == text
    assert abs(len(lines[0]) - len(lines[1])) <= 11


def test_reading_speed_warnings():
    fast = Cue(start=0.0, end=1.0, text="x" * 30)
    ok = Cue(start=0.0, end=3.0, text="x" * 30)
    assert reading_speed_warnings([ok]) == []
    assert "chars/s" in reading_speed_warnings([fast])[0]
