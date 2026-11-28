"""A small query-execution graph with a *shared* partitioned exchange.

The package models the scheduler-facing parts of a parallel query engine:

* one :class:`SharedExchange` can feed several :class:`TerminalConsumer`
  leaves, each with a different filter,
* after the query has started, a restriction may be appended to any terminal
  that has not yet returned rows,
* the scheduler keeps the existing exchange result when the partitioning is
  still satisfiable, and repartitions only the affected terminal otherwise,
* :func:`layout_compatibility` states, in words, whether the existing hash
  layout can still be used after a change of partition keys,
* network bytes are metered per terminal and compared against running each
  terminal independently,
* under a low memory budget the materialised exchange spills to disk with
  reference-counted buckets, so one terminal releasing its reference never
  deletes a file another terminal still needs.
"""

from .errors import (
    BudgetExceededError,
    ExchangeError,
    PartitionMismatchError,
    QueryError,
)
from .filter import ByteOp, Restriction, apply_filter
from .metrics import QueryMetrics
from .operators import (
    ExecutionResult,
    IndependentResult,
    RestrictionTooLateError,
    Scheduler,
    SchedulerPolicy,
    SharedExchange,
    TerminalConsumer,
    TerminalSpec,
    build_terminals,
    compare_shared_vs_independent,
    run_independently,
)
from .partitioning import (
    LayoutCompatibility,
    PartitionLayout,
    PartitioningSpec,
    layout_compatibility,
    plan_layout,
    row_size_bytes,
)
from .spill import BucketStore, SpillReadHandle

__all__ = [
    "BudgetExceededError",
    "BucketStore",
    "ByteOp",
    "ExecutionResult",
    "ExchangeError",
    "IndependentResult",
    "LayoutCompatibility",
    "PartitionLayout",
    "PartitionMismatchError",
    "PartitioningSpec",
    "QueryError",
    "QueryMetrics",
    "Restriction",
    "RestrictionTooLateError",
    "Scheduler",
    "SchedulerPolicy",
    "SharedExchange",
    "SpillReadHandle",
    "TerminalConsumer",
    "TerminalSpec",
    "apply_filter",
    "build_terminals",
    "compare_shared_vs_independent",
    "layout_compatibility",
    "plan_layout",
    "row_size_bytes",
    "run_independently",
]
