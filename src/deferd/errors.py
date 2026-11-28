"""Every error deferd raises. All of them subclass DeferdError."""


class DeferdError(Exception):
    pass


class ConfigurationError(DeferdError):
    """Bad settings or a bad handler definition. Raised at startup or registration."""


class UnknownHandler(DeferdError):
    """schedule() named a handler that isn't registered."""


class PayloadNotSerializable(DeferdError):
    """The payload isn't plain JSON. Raised by schedule(), not when the job runs."""


class PayloadTooLarge(PayloadNotSerializable):
    """The payload is bigger than max_payload_bytes. Pass an id or a storage key instead."""


class CapacityExceeded(DeferdError):
    """This pod already holds as many jobs (or bytes) as its limits allow."""


class DurabilityNotSatisfied(DeferdError):
    """The job needs a backup copy and no other pod could take it. Never downgraded silently."""


class SchedulerShuttingDown(DeferdError):
    """This pod is shutting down and doesn't accept new jobs."""


class SchedulerUnavailable(DeferdError):
    """A web worker couldn't reach the scheduler process. Nothing was queued."""


class PermanentError(DeferdError):
    """Raise it from a handler to stop retrying."""
