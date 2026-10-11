"""Language codes accepted by Sarvam, read from the installed SDK's type definitions."""

from typing import Literal, get_args, get_origin

from sarvamai.types import SpeechToTextLanguage, TranslateTargetLanguage


def _literal_values(alias: object) -> frozenset[str]:
    values: set[str] = set()
    for arg in get_args(alias):
        if get_origin(arg) is Literal:
            values.update(get_args(arg))
    return frozenset(values)


STT_LANGUAGES = _literal_values(SpeechToTextLanguage) - {"unknown"}
TRANSLATE_TARGETS = _literal_values(TranslateTargetLanguage)
