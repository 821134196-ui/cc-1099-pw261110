"""Shared exchange operator, terminal consumers and the scheduler.

Semantics in one paragraph
--------------------------
A :class:`SharedExchange` scans its input rows once and materialises a base
partition layout with :attr:`SharedExchange.base_spec`.  Several
:class:`TerminalConsumer` objects read from it, each with its own filter.  A
scheduler can start the query, let some terminals return, and then append a
further restriction to any terminal that has *not produced output yet*.
Appending a filter alone never changes the partitioning requirement; a
terminal only repartitions when its declared requirement (its
``required_spec``) stops being satisfiable by the exchange's base layout.
:func:`~exchange_graph.partitioning.layout_compatibility` decides that, with
a human-readable reason.  When the requirement is still satisfiable the
materialised result is reused and the terminal's rows are not moved again;
otherwise only that terminal's surviving rows are repartitioned.

Only rows that cross into the exchange are metered as network bytes.  A
filter applied after a reused exchange does not reduce bytes already moved;
an independent execution can push its filter below its own exchange and thus
move only matching rows.  That asymmetry is what the comparison exposes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterable, Iterator, Mapping, Sequence

from .errors import BudgetExceededError, ExchangeError, QueryError
from .filter import Restriction
from .metrics import QueryMetrics
from .partitioning import (
    LayoutCompatibility,
    PartitionLayout,
    PartitioningSpec,
    Row,
    layout_compatibility,
    partition_index,
    plan_layout,
    row_size_bytes,
    validate_spec,
)
from .spill import BucketStore


class RestrictionTooLateError(QueryError):
    """A restriction was appended to a terminal that already produced output."""


class SchedulerPolicy(str, Enum):
    """How the scheduler treats a materialised layout that can still serve."""

    REUSE = "reuse"  # keep the exchange's layout when compatible (cheapest)
    ALWAYS_RESHUFFLE = "always_reshuffle"  # ignore reuse; repartition every terminal


@dataclass(frozen=True)
class TerminalSpec:
    """Static definition of one terminal: its filter and partition requirement."""

    name: str
    restrictions: tuple[Restriction, ...]
    required_spec: PartitioningSpec

    def __init__(
        self,
        name: str,
        restrictions: Sequence[Restriction] = (),
        required_spec: PartitioningSpec | None = None,
    ) -> None:
        if required_spec is None:
            raise QueryError(
                f"TerminalSpec {name!r} needs a required_spec; pass the "
                "exchange's base_spec when the terminal does not repartition"
            )
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "restrictions", tuple(restrictions))
        object.__setattr__(self, "required_spec", required_spec)


@dataclass
class ServeResult:
    rows: list[Row]
    source: str  # "reused" | "reshuffled"
    reason: str
    bytes_moved: int
    required_spec: PartitioningSpec


@dataclass
class ExecutionResult:
    name: str
    rows: list[Row]
    source: str
    reason: str
    bytes_moved: int
    required_spec: PartitioningSpec
    metrics: QueryMetrics


@dataclass
class _Materialised:
    """A materialised result: one partition list in memory, or bucket files.

    ``spec`` records how it was laid out; the scheduler compares the
    *exchange's* base spec against each terminal's requirement, so this copy is
    for diagnostics only.
    """

    spec: PartitioningSpec
    nbytes: int
    layout: PartitionLayout | None = None
    buckets: dict[int, str] = field(default_factory=dict)
    spilled: bool = False
    temporary: bool = False


def _rows_of(
    materialised: _Materialised,
    store: BucketStore | None,
    reader_owner: str,
) -> Iterator[Row]:
    """Yield rows from an in-memory layout or a spilled one.

    Spilled temporary buckets (owned solely by one terminal) are released as
    soon as the generator is exhausted or closed.  Shared buckets owned by the
    exchange keep their ``exchange`` reference, so a finished reader can
    release its own reference without unlinking them.
    """
    if materialised.layout is not None:
        yield from materialised.layout.iter_rows()
        return
    assert store is not None
    for partition in sorted(materialised.buckets):
        name = materialised.buckets[partition]
        handle = store.open(name, reader_owner)
        try:
            yield from handle
        finally:
            handle.close()


def _materialise(
    rows: Sequence[Row],
    spec: PartitioningSpec,
    schema: Sequence[str],
    *,
    budget: int | None,
    store: BucketStore | None,
    bucket_prefix: str,
    owner: str,
    temporary: bool,
) -> _Materialised:
    """Build a layout in memory, or spill it to ``store`` when over budget.

    The budget applies to the exchange's *materialised result*.  When it is
    exceeded, rows are streamed straight to per-partition bucket files, one
    partition at a time, so the engine never holds a second full copy of the
    partitioned data in memory.
    """
    validate_spec(spec, schema)
    if not isinstance(rows, list):
        rows = list(rows)
    nbytes = sum(row_size_bytes(row) for row in rows)
    if budget is None or nbytes <= budget or not rows:
        layout = plan_layout(rows, spec, schema)
        return _Materialised(spec=spec, nbytes=nbytes, layout=layout)
    if store is None:
        raise BudgetExceededError(
            f"{nbytes} bytes exceed the {budget}-byte memory budget and no "
            "spill store is configured"
        )
    schema_index = {name: i for i, name in enumerate(schema)}
    buckets: dict[int, str] = {}
    for partition in range(spec.num_partitions):
        name = f"{bucket_prefix}-{partition:04d}"
        store.create(
            name,
            (
                row
                for row in rows
                if partition_index(row, spec, schema_index) == partition
            ),
            owner=owner,
        )
        buckets[partition] = name
    materialised = _Materialised(
        spec=spec,
        nbytes=nbytes,
        buckets=buckets,
        spilled=True,
        temporary=temporary,
    )
    # An empty bucket has no rows and will never be opened, so nothing would
    # ever release the creator's reference.  Drop it now; deleting a file with
    # no rows cannot hurt any other consumer.
    for partition, name in sorted(buckets.items()):
        if store.size_of(name) == 0:
            store.release(name, owner)
            del buckets[partition]
    return materialised


class SharedExchange:
    """Scans rows once and materialises a reusable partitioned result."""

    def __init__(
        self,
        rows: Sequence[Row],
        schema: Sequence[str],
        base_spec: PartitioningSpec,
        *,
        memory_budget_bytes: int | None = None,
        spill_dir: str | None = None,
        store: BucketStore | None = None,
    ) -> None:
        if store is not None and spill_dir is not None:
            raise QueryError("pass either spill_dir or an existing store, not both")
        validate_spec(base_spec, schema)
        self.rows: list[Row] = list(rows)
        self.schema: list[str] = list(schema)
        self.base_spec = base_spec
        self.memory_budget_bytes = memory_budget_bytes
        self.store = store if store is not None else (
            BucketStore(spill_dir) if spill_dir is not None else None
        )
        self.metrics = QueryMetrics()
        self.metrics.rows_scanned = len(self.rows)
        self._base: _Materialised | None = None
        self._started = False
        self._served: set[str] = set()
        self._terminal_bytes: dict[str, int] = {}
        self._tmp_seq = 0

    # -- startup -----------------------------------------------------------
    @property
    def started(self) -> bool:
        return self._started

    @property
    def base(self) -> "PartitionLayout":
        """The in-memory base layout; use :meth:`base_materialised` when spilled."""
        materialised = self.base_materialised
        if materialised.layout is None:
            raise ExchangeError(
                "the base layout is spilled to disk; it has no in-memory form"
            )
        return materialised.layout

    @property
    def base_materialised(self) -> _Materialised:
        if self._base is None:
            raise ExchangeError("exchange has not been materialised; call start()")
        return self._base

    def start(self) -> None:
        """Materialise the base layout once (one initial partition shuffle)."""
        if self._started:
            raise ExchangeError("start() called twice")
        self._started = True
        base = _materialise(
            self.rows,
            self.base_spec,
            self.schema,
            budget=self.memory_budget_bytes,
            store=self.store,
            bucket_prefix=f"exchange-{self.base_spec.num_partitions}",
            owner="exchange",
            temporary=False,
        )
        self._base = base
        self.metrics.exchange_bytes_initial += base.nbytes
        self._count_spill(base)

    def _count_spill(self, materialised: _Materialised) -> None:
        if materialised.spilled:
            for name in materialised.buckets.values():
                self.metrics.spills += 1
                self.metrics.spill_bytes += (
                    self.store.size_of(name) if self.store else 0
                )

    # -- serving -----------------------------------------------------------
    def serve(
        self,
        terminal: TerminalConsumer,
        *,
        allow_reuse: bool = True,
        pushdown: bool = True,
    ) -> ServeResult:
        """Produce one terminal's filtered rows from the shared exchange.

        Raises if the terminal already produced output (give it a new
        restriction before running it, not after).
        """
        if not self._started:
            raise ExchangeError("serve() before start()")
        if terminal.name in self._served:
            raise ExchangeError(f"terminal {terminal.name!r} already produced output")
        required = terminal.required_spec
        compat: LayoutCompatibility = layout_compatibility(self.base_spec, required)
        reuse = allow_reuse and compat.usable
        index = {name: i for i, name in enumerate(self.schema)}
        if reuse:
            data = self.base_materialised
            reader = f"read:{terminal.name}"
            source = "reused"
            reason = compat.reason
            moved = 0
            rows = [
                row
                for row in _rows_of(data, self.store, reader)
                if _passes(row, terminal.restrictions, index)
            ]
        else:
            source = "reshuffled"
            reason = (
                compat.reason
                if not compat.usable
                else "scheduler policy forced a reshuffle although the layout was reusable"
            )
            # An independent execution can push the filter below its exchange,
            # so only matching rows move.  Do the same here; the temp layout is
            # owned solely by this terminal.
            selected = (
                [
                    row for row in self.rows
                    if _passes(row, terminal.restrictions, index)
                ]
                if pushdown
                else list(self.rows)
            )
            self._tmp_seq += 1
            owner = f"terminal:{terminal.name}"
            data = _materialise(
                selected,
                required,
                self.schema,
                budget=self.memory_budget_bytes,
                store=self.store,
                bucket_prefix=f"terminal-{terminal.name}-{self._tmp_seq}",
                owner=owner,
                temporary=True,
            )
            moved = data.nbytes
            self.metrics.exchange_bytes_reshuffle += moved
            self._count_spill(data)
            rows = list(_rows_of(data, self.store, owner))
            if data.spilled and self.store is not None:
                # Temporary buckets have no other owner.  _rows_of released its
                # own reference; remove anything left (e.g. empty partitions
                # that were never iterated) without touching shared buckets.
                for name in data.buckets.values():
                    if self.store.exists(name) and owner in self.store.owners(name):
                        self.store.release(name, owner)
        self._served.add(terminal.name)
        self._terminal_bytes[terminal.name] = moved
        terminal.mark_served(rows)
        self.metrics.rows_emitted += len(rows)
        self.metrics.layout_reuses += 1 if source == "reused" else 0
        self.metrics.layout_reshuffles += 1 if source == "reshuffled" else 0
        return ServeResult(
            rows=rows,
            source=source,
            reason=reason,
            bytes_moved=moved,
            required_spec=required,
        )

    # -- introspection -----------------------------------------------------
    @property
    def spilled(self) -> bool:
        return bool(self._base and self._base.spilled)

    def live_spill_files(self) -> list[str]:
        return self.store.live_files() if self.store is not None else []

    def terminal_network_bytes(self, name: str) -> int:
        """Extra network bytes this terminal forced beyond the initial shuffle.

        Zero when it reused the shared layout; the size of its own reshuffle
        when its partitioning requirement was not satisfiable.
        """
        return self._terminal_bytes.get(name, 0)

    def release_terminal(self, name: str) -> None:
        """Mark a pending terminal as abandoned and drop any shared refs it has.

        Safe to call for a terminal that already finished (a no-op).  Not
        needed for correctness because every read handle releases itself, but
        it lets a scheduler tear down a cancelled terminal explicitly.
        """
        if self.store is not None:
            for bucket_name in self.store.names():
                owner = f"read:{name}"
                if owner in self.store.owners(bucket_name):
                    self.store.release(bucket_name, owner)
        self._served.discard(name)

    def close(self) -> None:
        """Drop the exchange's shared references and its spill directory.

        Only buckets the exchange itself owns are released; if a terminal is
        still reading a shared bucket its ``read:...`` reference keeps the file
        alive until that reader closes.
        """
        if self.store is not None:
            for name in self.store.names():
                if "exchange" in self.store.owners(name):
                    self.store.release(name, "exchange")
            self.store.close()
        self._base = None

    def __enter__(self) -> "SharedExchange":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


def _passes(row: Row, restrictions: Sequence[Restriction], index: Mapping[str, int]) -> bool:
    return all(r.matches(row, index) for r in restrictions)


@dataclass
class TerminalConsumer:
    """A leaf operator fed by a shared exchange."""

    name: str
    required_spec: PartitioningSpec
    restrictions: list[Restriction] = field(default_factory=list)
    output: list[Row] | None = None
    _served: bool = False

    @property
    def served(self) -> bool:
        return self._served

    @property
    def pending(self) -> bool:
        return not self._served

    def add_restriction(self, restriction: Restriction) -> None:
        if self._served:
            raise RestrictionTooLateError(
                f"terminal {self.name!r} has already returned rows; appending a "
                "restriction now could not be reflected in its output"
            )
        self.restrictions.append(restriction)

    def add_restrictions(self, restrictions: Iterable[Restriction]) -> None:
        for restriction in restrictions:
            self.add_restriction(restriction)

    def require_partitioning(self, spec: PartitioningSpec) -> None:
        """Change what this terminal needs, e.g. after adding a grouping key."""
        if self._served:
            raise RestrictionTooLateError(
                f"terminal {self.name!r} has already returned rows"
            )
        self.required_spec = spec

    def mark_served(self, rows: list[Row]) -> None:
        self._served = True
        self.output = rows


class Scheduler:
    """Starts a shared query, runs terminals and accepts late restrictions.

    ``add_restriction`` returns the decision the scheduler would make *if the
    terminal ran now*, without running it; ``run`` reports what actually
    happened.  Terminals not yet run can keep accumulating restrictions.
    """

    def __init__(
        self,
        exchange: SharedExchange,
        terminals: Sequence[TerminalConsumer],
        *,
        policy: SchedulerPolicy = SchedulerPolicy.REUSE,
    ) -> None:
        self.exchange = exchange
        self.policy = policy
        self.terminals: dict[str, TerminalConsumer] = {}
        for terminal in terminals:
            if terminal.name in self.terminals:
                raise QueryError(f"duplicate terminal {terminal.name!r}")
            self.terminals[terminal.name] = terminal
        self.results: dict[str, ExecutionResult] = {}
        self.decisions: list[str] = []

    # -- query lifecycle ---------------------------------------------------
    def start(self) -> None:
        self.exchange.start()

    def terminal(self, name: str) -> TerminalConsumer:
        try:
            return self.terminals[name]
        except KeyError:
            raise QueryError(f"unknown terminal {name!r}") from None

    def add_restriction(
        self,
        name: str,
        restriction: Restriction,
        *,
        partition_requirement: PartitioningSpec | None = None,
    ) -> LayoutCompatibility:
        """Append a restriction to a pending terminal and preview the impact.

        ``partition_requirement`` optionally changes the terminal's required
        partitioning key set (this is what makes a reshuffle necessary).
        Returns the layout compatibility of the base layout against the
        terminal's *new* requirement.
        """
        terminal = self.terminal(name)
        if self.exchange.started and terminal.served:
            raise RestrictionTooLateError(
                f"terminal {name!r} has already returned rows"
            )
        terminal.add_restriction(restriction)
        if partition_requirement is not None:
            terminal.require_partitioning(partition_requirement)
        compat = layout_compatibility(self.exchange.base_spec, terminal.required_spec)
        self.decisions.append(
            f"late restriction on {name}: {restriction.describe()} -> "
            f"{'reuse' if compat.usable else 'reshuffle'}: {compat.reason}"
        )
        return compat

    def run(self, name: str) -> ExecutionResult:
        terminal = self.terminal(name)
        if name in self.results:
            raise ExchangeError(f"terminal {name!r} already ran")
        allow_reuse = self.policy is SchedulerPolicy.REUSE
        served = self.exchange.serve(terminal, allow_reuse=allow_reuse)
        result = ExecutionResult(
            name=name,
            rows=served.rows,
            source=served.source,
            reason=served.reason,
            bytes_moved=served.bytes_moved,
            required_spec=served.required_spec,
            metrics=self.exchange.metrics.copy(),
        )
        self.results[name] = result
        self.decisions.append(
            f"ran {name}: {served.source} ({served.reason}); "
            f"{served.bytes_moved} bytes moved"
        )
        return result

    def run_pending(self) -> list[ExecutionResult]:
        for name in list(self.terminals):
            if name not in self.results:
                self.run(name)
        return list(self.results.values())

    # -- reporting ---------------------------------------------------------
    def total_network_bytes(self) -> int:
        return self.exchange.metrics.exchange_bytes_total

    def report(self) -> dict[str, Any]:
        m = self.exchange.metrics
        return {
            "policy": self.policy.value,
            "spilled": self.exchange.spilled,
            "terminals": {
                name: {
                    "rows": len(result.rows),
                    "source": result.source,
                    "reason": result.reason,
                    "network_bytes": result.bytes_moved,
                }
                for name, result in self.results.items()
            },
            "network_bytes": {
                "initial": m.exchange_bytes_initial,
                "reshuffle": m.exchange_bytes_reshuffle,
                "total": m.exchange_bytes_total,
            },
            "spill": {
                "spills": m.spills,
                "spill_bytes": m.spill_bytes,
                "live_files": len(self.exchange.live_spill_files()),
            },
            "decisions": list(self.decisions),
        }


# ---------------------------------------------------------------------------
# Independent execution, for comparison
# ---------------------------------------------------------------------------


@dataclass
class IndependentResult:
    name: str
    rows: list[Row]
    network_bytes: int


def run_independently(
    rows: Sequence[Row],
    schema: Sequence[str],
    terminals: Sequence[TerminalSpec],
    *,
    pushdown: bool = True,
) -> dict[str, IndependentResult]:
    """Run each terminal with its own exchange (no sharing).

    With ``pushdown`` the filter runs before the exchange, so only surviving
    rows are moved — the honest best case for independent execution.
    """
    results: dict[str, IndependentResult] = {}
    index = {name: i for i, name in enumerate(schema)}
    for terminal in terminals:
        selected = [
            row for row in rows
            if _passes(row, terminal.restrictions, index)
        ]
        moved_rows = selected if pushdown else list(rows)
        plan_layout(moved_rows, terminal.required_spec, schema)  # validate + partition
        results[terminal.name] = IndependentResult(
            name=terminal.name,
            rows=selected,
            network_bytes=sum(row_size_bytes(row) for row in moved_rows),
        )
    return results


def compare_shared_vs_independent(
    shared: Mapping[str, Sequence[Row]],
    independent: Mapping[str, IndependentResult],
    shared_network_bytes: int,
    *,
    shared_incremental: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Compare per-terminal results and total network bytes.

    ``shared_network_bytes`` is the shared query's *total* (initial exchange
    plus any per-terminal reshuffles).  ``shared_incremental`` optionally maps
    each terminal to the extra bytes its own reshuffle moved (0 when it reused
    the shared layout); the initial shuffle is deliberately *not* attributed
    per terminal because it is shared, not owned by one of them.

    Rows are compared as multisets (partition order is arbitrary).
    """
    shared_incremental = shared_incremental or {}
    per_terminal: dict[str, Any] = {}
    for name, result in independent.items():
        got = sorted(map(repr, shared.get(name, ())))
        want = sorted(map(repr, result.rows))
        per_terminal[name] = {
            "rows_match": got == want,
            "shared_rows": len(got),
            "independent_rows": len(want),
            "shared_incremental_bytes": shared_incremental.get(name, 0),
            "independent_network_bytes": result.network_bytes,
        }
    independent_total = sum(r.network_bytes for r in independent.values())
    return {
        "per_terminal": per_terminal,
        "all_results_match": all(v["rows_match"] for v in per_terminal.values()),
        "shared_network_bytes": shared_network_bytes,
        "independent_network_bytes": independent_total,
        "saved_bytes": independent_total - shared_network_bytes,
        "shared_cheaper": shared_network_bytes < independent_total,
    }


def build_terminals(specs: Sequence[TerminalSpec]) -> list[TerminalConsumer]:
    """Create consumers for ``specs`` (does not start the exchange)."""
    return [
        TerminalConsumer(
            name=spec.name,
            required_spec=spec.required_spec,
            restrictions=list(spec.restrictions),
        )
        for spec in specs
    ]
