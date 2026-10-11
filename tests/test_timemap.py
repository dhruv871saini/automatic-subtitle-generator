import pytest

from app.pipeline.timemap import TimeMap, remap_segment


@pytest.fixture
def tm() -> TimeMap:
    # 7-second video, silence between 2s and 4s removed.
    return TimeMap([(0, 2), (4, 7)])


def test_offsets_and_total(tm):
    assert tm.offsets == [0, 2]
    assert tm.total == 5


@pytest.mark.parametrize(
    ("t", "is_end", "expected"),
    [
        (0.4, False, 0.4),
        (1.8, True, 1.8),
        (2.0, False, 4.0),  # start on a seam belongs to the next span
        (2.5, False, 4.5),
        (5.0, True, 7.0),
        (2.0, True, 2.0),  # end on a seam belongs to the earlier span
    ],
)
def test_seven_second_example(tm, t, is_end, expected):
    assert tm.to_original(t, is_end=is_end) == pytest.approx(expected)


def test_segment_crossing_seam_is_split(tm):
    out = remap_segment({"start": 1.0, "end": 3.0, "text": "x y z w"}, tm)
    assert out == [
        {"start": pytest.approx(1.0), "end": pytest.approx(2.0), "text": "x y"},
        {"start": pytest.approx(4.0), "end": pytest.approx(5.0), "text": "z w"},
    ]


def test_segment_ending_on_seam_stays_in_earlier_span(tm):
    out = remap_segment({"start": 1.0, "end": 2.0, "text": "a b"}, tm)
    assert out == [{"start": pytest.approx(1.0), "end": pytest.approx(2.0), "text": "a b"}]


def test_segment_starting_on_seam_goes_to_next_span(tm):
    out = remap_segment({"start": 2.0, "end": 3.0, "text": "a b"}, tm)
    assert out == [{"start": pytest.approx(4.0), "end": pytest.approx(5.0), "text": "a b"}]


def test_segment_crossing_two_seams():
    tm = TimeMap([(0, 1), (3, 4), (10, 11)])
    out = remap_segment({"start": 0.5, "end": 2.5, "text": "a b c d"}, tm)
    assert [(s["start"], s["end"]) for s in out] == [(0.5, 1.0), (3.0, 4.0), (10.0, 10.5)]
    assert " ".join(s["text"] for s in out) == "a b c d"
    assert all(s["text"] for s in out)


def test_identity_map_changes_nothing():
    tm = TimeMap([(0, 42.0)])
    out = remap_segment({"start": 3.2, "end": 7.9, "text": "hello world"}, tm)
    assert out == [{"start": 3.2, "end": 7.9, "text": "hello world"}]


def test_times_are_clamped_inside_spans(tm):
    assert tm.to_original(-1.0) == 0.0
    assert tm.to_original(99.0, is_end=True) == 7.0


def test_empty_spans_rejected():
    with pytest.raises(ValueError):
        TimeMap([])
