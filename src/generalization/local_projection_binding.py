"""Share the confirmed local projection policy comparison across capture paths."""
from dataclasses import dataclass


def projection_rules_allow(stored: tuple[tuple[str, str], ...], requested: tuple[tuple[str, str], ...]) -> bool:
    """Permit added drops, but never relax a stored protection rule."""
    rules = dict(requested)
    return all(rules.get(column) == rule or (rule == "keep" and rules.get(column) == "drop")
               for column, rule in stored)


@dataclass(frozen=True)
class CDCProjectionBinding:
    """Bind one validated CDC source/table and its policy to a confirmed snapshot."""

    source_id: str
    table: str
    pii: tuple[tuple[str, str], ...]

    def record(self) -> dict:
        return dict(source_id=self.source_id, table=self.table, pii=dict(self.pii))

    @classmethod
    def from_record(cls, record: object) -> "CDCProjectionBinding":
        if type(record) is not dict or set(record) != {"source_id", "table", "pii"}:
            raise ValueError("invalid CDC projection binding")
        source, table, pii = record["source_id"], record["table"], record["pii"]
        if (type(source) is not str or not source.strip() or type(table) is not str or not table
                or type(pii) is not dict or not all(type(col) is str and rule in ("drop", "hash", "keep")
                                                   for col, rule in pii.items())):
            raise ValueError("invalid CDC projection binding")
        return cls(source, table, tuple(sorted(pii.items())))

    def permits_projection(self, request: "CDCProjectionBinding") -> bool:
        return ((self.source_id, self.table) == (request.source_id, request.table)
                and projection_rules_allow(self.pii, request.pii))
