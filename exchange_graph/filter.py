"""Row filters used by terminal consumers and by late-arriving restrictions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from .errors import QueryError

Row = tuple[Any, ...]


class ByteOp:
    """Comparison operators; instances double as the op *string* for readability."""

    EQ = "eq"
    NE = "ne"
    LT = "lt"
    LE = "le"
    GT = "gt"
    GE = "ge"
    IN = "in"
    IS_NULL = "isnull"
    NOT_NULL = "notnull"

    ALL = frozenset({EQ, NE, LT, LE, GT, GE, IN, IS_NULL, NOT_NULL})


@dataclass(frozen=True)
class Restriction:
    """One conjunct ``column <op> value``.

    Restrictions coming from different sources are combined with AND, so a
    terminal can carry several and adding one later only shrinks its output.
    """

    column: str
    op: str
    value: Any = None

    def __post_init__(self) -> None:
        if self.op not in ByteOp.ALL:
            raise QueryError(f"unknown filter op {self.op!r}")

    def matches(self, row: Row, schema_index: dict[str, int]) -> bool:
        if self.column not in schema_index:
            raise QueryError(f"filter column {self.column!r} not in schema")
        actual = row[schema_index[self.column]]
        op = self.op
        expected = self.value
        if op == ByteOp.IS_NULL:
            return actual is None
        if op == ByteOp.NOT_NULL:
            return actual is not None
        if actual is None:
            # SQL-ish three-valued logic: a comparison with NULL is never true.
            return False
        if op == ByteOp.EQ:
            return actual == expected
        if op == ByteOp.NE:
            return actual != expected
        if op == ByteOp.LT:
            return actual < expected
        if op == ByteOp.LE:
            return actual <= expected
        if op == ByteOp.GT:
            return actual > expected
        if op == ByteOp.GE:
            return actual >= expected
        if op == ByteOp.IN:
            return actual in expected
        raise AssertionError(op)  # pragma: no cover - guarded in __post_init__

    def describe(self) -> str:
        if self.op in (ByteOp.IS_NULL, ByteOp.NOT_NULL):
            return f"{self.column} {self.op}"
        return f"{self.column} {self.op} {self.value!r}"


def apply_filter(
    rows: Iterable[Row],
    restrictions: Sequence[Restriction],
    schema: Sequence[str],
) -> list[Row]:
    schema_index = {name: i for i, name in enumerate(schema)}
    if not restrictions:
        return list(rows)
    return [
        row
        for row in rows
        if all(r.matches(row, schema_index) for r in restrictions)
    ]
