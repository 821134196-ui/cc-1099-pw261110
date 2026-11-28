"""Exception hierarchy for the exchange engine."""


class QueryError(Exception):
    """Base class for every error raised by this package."""


class ExchangeError(QueryError):
    """Something went wrong inside an exchange operator."""


class PartitionMismatchError(ExchangeError):
    """An operation needs a partitioning layout that is not available.

    Raised, for example, when a terminal asks for a layout built on a
    different partitioning key than the one the exchange materialised.
    """


class BudgetExceededError(QueryError):
    """The configured memory budget cannot be honoured and spilling failed."""
