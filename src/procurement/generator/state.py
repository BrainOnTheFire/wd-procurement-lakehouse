"""The simulated source system: current version of every record, plus what one day emits."""

from dataclasses import dataclass, field
from decimal import Decimal


@dataclass
class World:
    """Current state of all entities, keyed by ID. Rows are replaced on update, never mutated,
    so rows already emitted into a batch cannot change afterwards."""

    locations: dict[str, dict] = field(default_factory=dict)
    categories: dict[str, dict] = field(default_factory=dict)
    suppliers: dict[str, dict] = field(default_factory=dict)
    cost_centers: dict[str, dict] = field(default_factory=dict)
    purchase_orders: dict[str, dict] = field(default_factory=dict)
    invoices: dict[str, dict] = field(default_factory=dict)
    payments: dict[str, dict] = field(default_factory=dict)
    paid: dict[str, Decimal] = field(default_factory=dict)  # invoice_id -> amount paid so far

    def leaf_categories(self) -> list[str]:
        return [k for k, v in self.categories.items() if v["level"] == 3]


@dataclass
class Change:
    """A row planted on purpose, so that later stages can assert how it was applied."""

    source: str
    change_type: str  # PAYMENT_TERMS_CHANGE | UNTRACKED_ONLY_CHANGE | OUT_OF_ORDER
    expected_effect: str
    row: dict  # the emitted row
    previous: dict  # the current version at the time the row was produced


@dataclass
class Batch:
    """Valid rows emitted on one day, per source."""

    rows: dict[str, list[dict]] = field(default_factory=dict)
    changes: list[Change] = field(default_factory=list)

    def add(self, source: str, row: dict) -> None:
        self.rows.setdefault(source, []).append(row)
