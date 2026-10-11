class PipelineError(Exception):
    """Base class for errors raised while processing a job."""


class RetryableError(PipelineError):
    """Transient failure (429, 5xx, network, timeout). The job is retried later."""


class PermanentError(PipelineError):
    """Failure that will not go away on retry (bad file, no speech, invalid key)."""
