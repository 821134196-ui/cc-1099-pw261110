"""Network / memory accounting for a queried shared exchange."""

from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass
class QueryMetrics:
    """Counters in *bytes* unless the name says otherwise.

    ``exchange_bytes_initial`` is the one shared partition shuffle a query
    performs up front.  ``exchange_bytes_reshuffle`` accumulates bytes moved
    by terminals that had to repartition because their requirement could not
    be served by the shared layout.  A terminal that reuses the layout adds
    nothing to either counter, which is the whole point of sharing.
    """

    exchange_bytes_initial: int = 0
    exchange_bytes_reshuffle: int = 0
    rows_scanned: int = 0
    rows_emitted: int = 0
    layout_reuses: int = 0
    layout_reshuffles: int = 0
    spills: int = 0
    spill_bytes: int = 0

    @property
    def exchange_bytes_total(self) -> int:
        return self.exchange_bytes_initial + self.exchange_bytes_reshuffle

    def merge(self, other: "QueryMetrics") -> None:
        for name in self.as_dict():
            setattr(self, name, getattr(self, name) + getattr(other, name))

    def as_dict(self) -> dict[str, int]:
        return {
            "exchange_bytes_initial": self.exchange_bytes_initial,
            "exchange_bytes_reshuffle": self.exchange_bytes_reshuffle,
            "exchange_bytes_total": self.exchange_bytes_total,
            "rows_scanned": self.rows_scanned,
            "rows_emitted": self.rows_emitted,
            "layout_reuses": self.layout_reuses,
            "layout_reshuffles": self.layout_reshuffles,
            "spills": self.spills,
            "spill_bytes": self.spill_bytes,
        }

    def copy(self) -> "QueryMetrics":
        return replace(self)
