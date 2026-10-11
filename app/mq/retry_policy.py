from app.mq.topology import RETRY_TIERS_MS

_TIERS = list(RETRY_TIERS_MS)


def retry_tier(attempt: int) -> str:
    """Delay tier for the retry after `attempt` (1-based): 30s, then 2m, then 10m."""
    return _TIERS[max(0, min(attempt - 1, len(_TIERS) - 1))]


def should_retry(attempts: int, max_attempts: int) -> bool:
    return attempts < max_attempts
