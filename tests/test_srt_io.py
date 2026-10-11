from app.models import Cue
from app.pipeline.srt_io import compose_srt, read_srt, write_srt


def test_compose_srt_format():
    out = compose_srt([Cue(0.0, 1.5, "hello"), Cue(61.25, 63.0, "नमस्ते दुनिया")])
    assert out == (
        "1\n00:00:00,000 --> 00:00:01,500\nhello\n\n"
        "2\n00:01:01,250 --> 00:01:03,000\nनमस्ते दुनिया\n\n"
    )


def test_write_and_read_roundtrip(tmp_path):
    long_text = " ".join(["subtitle"] * 9)  # wraps to two lines
    cues = [Cue(0.0, 2.0, long_text), Cue(2.5, 4.0, "दूसरा")]
    path = write_srt(cues, tmp_path / "out" / "job.hi-IN.srt")
    raw = path.read_text(encoding="utf-8")
    assert raw.count("-->") == 2
    first_block = raw.split("\n\n")[0].split("\n")
    assert len(first_block) == 4  # index, timing, two text lines
    assert not (tmp_path / "out" / "job.hi-IN.srt.tmp").exists()
    assert read_srt(path) == cues
