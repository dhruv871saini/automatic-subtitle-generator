"""Translate cue text (never the SRT file) with Sarvam Translate, one cue per call."""

from concurrent.futures import ThreadPoolExecutor

from sarvamai import SarvamAI
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from app.errors import RetryableError
from app.models import Cue
from app.pipeline.sarvam_errors import is_retryable_api_error, sarvam_errors

MAX_INPUT_CHARS = {"sarvam-translate:v1": 2000, "mayura:v1": 1000}


@retry(
    retry=retry_if_exception(is_retryable_api_error),
    wait=wait_exponential(multiplier=1, min=1, max=30),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _translate_one(client: SarvamAI, text: str, src: str, tgt: str, model: str) -> str:
    response = client.text.translate(
        input=text,
        source_language_code=src,
        target_language_code=tgt,
        model=model,
    )
    return response.translated_text


def translate_cues(
    client: SarvamAI,
    cues: list[Cue],
    *,
    src: str,
    tgt: str,
    model: str,
    concurrency: int = 4,
) -> list[Cue]:
    """Same cue count and timestamps as the input; only the text changes."""
    limit = MAX_INPUT_CHARS.get(model, 1000)
    too_long = [i for i, c in enumerate(cues, start=1) if len(c.text) > limit]
    if too_long:
        raise ValueError(f"cues {too_long} exceed the {limit}-char limit of {model}")

    with sarvam_errors(f"sarvam translate {src}->{tgt}"):
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            texts = list(
                pool.map(lambda c: _translate_one(client, c.text, src, tgt, model), cues)
            )

    translated = [Cue(start=c.start, end=c.end, text=(t or "").strip()) for c, t in zip(cues, texts)]
    validate_translation(cues, translated)
    return translated


def validate_translation(source: list[Cue], translated: list[Cue]) -> None:
    if len(source) != len(translated):
        raise RetryableError(f"cue count changed: {len(source)} -> {len(translated)}")
    empty = [i for i, c in enumerate(translated, start=1) if not c.text]
    if empty:
        raise RetryableError(f"empty translation for cues {empty[:10]}")
    for a, b in zip(source, translated):
        if (a.start, a.end) != (b.start, b.end):
            raise RetryableError("translated cue timestamps differ from source")


def characters_sent(cues: list[Cue]) -> int:
    return sum(len(c.text) for c in cues)
