"""Deterministic partitioning specs, layouts and hash placement.

The interesting question for this package is *whether an already materialised
hash layout can satisfy a new partitioning requirement*.  We answer it
explicitly instead of guessing:

* the layout records exactly which key tuple, hash seed and partition count it
  was built with,
* :func:`layout_compatibility` reports whether a requirement can be served
  without moving a single row, and why not when it cannot.

The hash is FNV-1a over the ``repr`` of the key values.  It is *not*
prefix-composable: appending a key changes every hash value, so a layout
hashed on ``("user_id",)`` cannot serve a requirement on
``("user_id", "region")`` even though the latter is a superset.  Likewise a
requirement on a subset is not derivable.  The API says so in words, which is
the whole point of "must know whether the existing hash layout still works".
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

from .errors import PartitionMismatchError, QueryError

_MASK = (1 << 64) - 1
_FNV_OFFSET = 14695981039346656037
_FNV_PRIME = 1099511628211

Row = tuple[Any, ...]


def _hash_values(values: Iterable[Any], seed: int) -> int:
    h = _FNV_OFFSET ^ (seed & _MASK)
    for value in values:
        for byte in repr(value).encode("utf-8"):
            h ^= byte
            h = (h * _FNV_PRIME) & _MASK
        h ^= 0x1F  # field separator: ("ab", "c") must differ from ("a", "bc")
        h = (h * _FNV_PRIME) & _MASK
    h ^= h >> 33
    h = (h * 0xFF51AFD7ED558CCD) & _MASK
    h ^= h >> 33
    return h


@dataclass(frozen=True)
class PartitioningSpec:
    """A requirement: hash rows on ``keys`` into ``num_partitions`` buckets."""

    keys: tuple[str, ...]
    num_partitions: int
    seed: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "keys", tuple(self.keys))
        if self.num_partitions <= 0:
            raise QueryError("num_partitions must be positive")
        if len(set(self.keys)) != len(self.keys):
            raise QueryError(f"duplicate keys in partitioning spec: {self.keys!r}")

    @property
    def signature(self) -> tuple[tuple[str, ...], int, int]:
        return (self.keys, self.num_partitions, self.seed)

    def extended(self, extra_keys: Sequence[str]) -> "PartitioningSpec":
        keys = list(self.keys)
        for key in extra_keys:
            if key not in keys:
                keys.append(key)
        return PartitioningSpec(tuple(keys), self.num_partitions, self.seed)

    def with_partitions(self, num_partitions: int) -> "PartitioningSpec":
        return PartitioningSpec(self.keys, num_partitions, self.seed)

    def describe(self) -> str:
        keys = "(" + ", ".join(self.keys) + ")"
        return f"hash{keys} x{self.num_partitions} seed={self.seed}"


@dataclass(frozen=True)
class LayoutCompatibility:
    usable: bool
    reason: str

    def __bool__(self) -> bool:
        return self.usable

    def __str__(self) -> str:
        return self.reason


def layout_compatibility(
    current: PartitioningSpec, required: PartitioningSpec
) -> LayoutCompatibility:
    """Can a layout built with ``current`` satisfy ``required`` in place?"""
    if not required.keys:
        return LayoutCompatibility(True, "requirement imposes no distribution keys")
    if required.num_partitions != current.num_partitions:
        return LayoutCompatibility(
            False,
            f"partition count changed {current.num_partitions} -> "
            f"{required.num_partitions}; rows must be re-bucketed",
        )
    if required.seed != current.seed:
        return LayoutCompatibility(
            False,
            f"hash seed changed {current.seed} -> {required.seed}; "
            "every existing bucket assignment is invalid",
        )
    if required.keys == current.keys:
        return LayoutCompatibility(
            True, f"layout already hashes on {current.describe()}"
        )
    current_set, required_set = set(current.keys), set(required.keys)
    if required_set < current_set:
        return LayoutCompatibility(
            False,
            "new requirement hashes on a subset of the existing keys "
            f"({', '.join(required.keys)}) of ({', '.join(current.keys)}); "
            "the hash is not decomposable, rows must be re-hashed",
        )
    if current_set < required_set:
        return LayoutCompatibility(
            False,
            "new requirement hashes on a superset of the existing keys "
            f"({', '.join(required.keys)}) of ({', '.join(current.keys)}); "
            "the hash is not prefix-composable, so every existing bucket is wrong",
        )
    return LayoutCompatibility(
        False,
        "new requirement hashes on different keys "
        f"({', '.join(required.keys)}) than the layout "
        f"({', '.join(current.keys)}); rows must be re-hashed",
    )


class PartitionLayout:
    """An in-memory materialised assignment of rows to hash partitions."""

    __slots__ = ("spec", "partitions", "assignment", "_schema_index")

    def __init__(
        self,
        spec: PartitioningSpec,
        partitions: list[list[Row]],
        assignment: list[int],
        schema_index: Mapping[str, int],
    ) -> None:
        self.spec = spec
        self.partitions = partitions
        self.assignment = assignment
        self._schema_index = dict(schema_index)

    def can_serve(self, required: PartitioningSpec) -> LayoutCompatibility:
        return layout_compatibility(self.spec, required)

    def ensure_can_serve(self, required: PartitioningSpec) -> None:
        compat = self.can_serve(required)
        if not compat.usable:
            raise PartitionMismatchError(compat.reason)

    @property
    def num_partitions(self) -> int:
        return len(self.partitions)

    @property
    def num_rows(self) -> int:
        return sum(len(bucket) for bucket in self.partitions)

    def iter_rows(self) -> Iterable[Row]:
        for bucket in self.partitions:
            yield from bucket

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return f"PartitionLayout({self.spec.describe()}, rows={self.num_rows})"


def _schema_index(schema: Sequence[str]) -> dict[str, int]:
    return {name: i for i, name in enumerate(schema)}


def partition_index(
    row: Row, spec: PartitioningSpec, schema_index: Mapping[str, int]
) -> int:
    values = tuple(row[schema_index[key]] for key in spec.keys)
    return _hash_values(values, spec.seed) % spec.num_partitions


def validate_spec(spec: PartitioningSpec, schema: Sequence[str]) -> None:
    missing = [key for key in spec.keys if key not in schema]
    if missing:
        raise QueryError(f"partition keys not in schema: {missing!r}")


def plan_layout(
    rows: Sequence[Row], spec: PartitioningSpec, schema: Sequence[str]
) -> PartitionLayout:
    """Hash ``rows`` into partitions according to ``spec`` (in memory)."""
    validate_spec(spec, schema)
    schema_index = _schema_index(schema)
    partitions: list[list[Row]] = [[] for _ in range(spec.num_partitions)]
    assignment: list[int] = []
    for row in rows:
        if len(row) != len(schema):
            raise QueryError(f"row has {len(row)} fields, schema has {len(schema)}")
        target = partition_index(row, spec, schema_index)
        partitions[target].append(row)
        assignment.append(target)
    return PartitionLayout(spec, partitions, assignment, schema_index)


def row_size_bytes(row: Sequence[Any]) -> int:
    """Deterministic accounting size of a row, used for memory / network bytes."""
    total = 8  # per-row tuple overhead
    for value in row:
        if value is None or isinstance(value, bool):
            total += 1
        elif isinstance(value, (int, float)):
            total += 8
        elif isinstance(value, str):
            total += len(value.encode("utf-8")) + 8
        elif isinstance(value, (bytes, bytearray)):
            total += len(value) + 8
        else:
            total += len(repr(value).encode("utf-8")) + 8
    return total
