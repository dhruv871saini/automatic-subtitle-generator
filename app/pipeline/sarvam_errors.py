"""Map Sarvam SDK / network failures onto RetryableError and PermanentError."""

from collections.abc import Iterator
from contextlib import contextmanager

import httpx
from sarvamai.core.api_error import ApiError

from app.errors import PermanentError, PipelineError, RetryableError

RETRYABLE_STATUS = {408, 409, 429}


def classify_status(status: int | None) -> type[PipelineError]:
    if status is None or status >= 500 or status in RETRYABLE_STATUS:
        return RetryableError
    return PermanentError


def describe(exc: ApiError) -> str:
    if exc.status_code in (401, 403):
        return f"Sarvam rejected the API key (HTTP {exc.status_code})"
    return f"Sarvam HTTP {exc.status_code}: {str(exc.body)[:300]}"


def is_retryable_api_error(exc: BaseException) -> bool:
    if isinstance(exc, ApiError):
        return classify_status(exc.status_code) is RetryableError
    return isinstance(exc, (httpx.TransportError, httpx.TimeoutException))


@contextmanager
def sarvam_errors(what: str) -> Iterator[None]:
    try:
        yield
    except PipelineError:
        raise
    except ApiError as exc:
        raise classify_status(exc.status_code)(f"{what}: {describe(exc)}") from exc
    except (httpx.TransportError, httpx.TimeoutException) as exc:
        raise RetryableError(f"{what}: network error: {exc!r}") from exc
    except TimeoutError as exc:
        raise RetryableError(f"{what}: timed out: {exc}") from exc
    except RuntimeError as exc:
        # The SDK raises RuntimeError when a blob upload/download returns non-2xx.
        raise RetryableError(f"{what}: {exc}") from exc
