"""Error classes the consumers use to decide what to do with a failed message."""


class ProcessingError(Exception):
    """Base class for failures raised while applying a message."""

    kind = "error"


class TransientError(ProcessingError):
    """Likely to succeed on retry (a 503, a timeout)."""

    kind = "transient"


class DependencyError(ProcessingError):
    """Blocked on something that must be fixed elsewhere (a ward not mapped yet)."""

    kind = "dependency"


class PoisonError(ProcessingError):
    """Will never succeed (a message that cannot be parsed)."""

    kind = "poison"


class ServiceUnavailable(TransientError):
    """The bed service answered 503."""


class RequestTimeout(TransientError):
    """The bed service did not answer in time; the request may or may not have been applied."""


class WardNotMapped(DependencyError):
    """The bed service has no mapping for the ward in the message."""
