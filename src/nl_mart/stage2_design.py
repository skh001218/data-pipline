"""Plan one Stage 2 daily sum with the offline DataPipelineDesign flow."""

import json
from dataclasses import asdict, dataclass
from decimal import Decimal
from hashlib import sha256

from db_explorer.stage2_source import SourceProvenance, Stage2Source
from generalization.source_v2.stage2_daily_aggregate import prepare_stage2_daily_aggregate
from generalization.source_v2.validator import validate

from .draft_validation import IDENTIFIER, Catalog, Measure, check_draft
from .offline_adapter import RawResponse, parse_object
from .planning import ApprovalCardInput, Example, PlanningScope
from .source_scope import ConnectedSource


_OPERATIONS = frozenset({"aggregate"})


@dataclass(frozen=True)
class Stage2ApprovedPlan:
    """Validated design for the publication binding's pre-token check."""

    provenance: SourceProvenance
    mart_name: str
    date_column: str
    measure_column: str
    draft_digest: str


class Stage2Design:
    """Pin one server-selected design to the current Stage2Source handoff.

    Give DataPipelineDesign this instance's load_scope and an isolated
    ScriptedAdapter. The caller supplies an exact DATE column even when
    registration contains multiple DATE columns. The legacy planner requires
    exact Example.mart equality, so the server fixes the name and measure
    selection before replay too. To support names or measures selected by a
    future model, shared planning needs a draft constraint and synthetic
    example factory after draft validation and before human review.
    """

    def __init__(
        self, source: Stage2Source, *, date_column: str, measure_column: str, mart_name: str,
    ) -> None:
        self._provenance = source.provenance
        relation = tuple(source.provenance.relation.split("."))
        if len(relation) != 2 or any(not IDENTIFIER.fullmatch(part) for part in relation):
            raise ValueError("registered_relation_required")
        self._table = relation[1]
        if not isinstance(date_column, str) or not IDENTIFIER.fullmatch(date_column):
            raise ValueError("registered_postgres_date_required")
        if not isinstance(measure_column, str) or not IDENTIFIER.fullmatch(measure_column):
            raise ValueError("registered_exact_sum_measure_required")
        self._date_column = date_column
        self._measure_column = measure_column
        self._mart_name = mart_name
        self._measure_id = f"sum_{measure_column}"

        metadata = source.model_context()
        column_types = {
            column["name"]: column["type_name"]
            for group in ("date_columns", "numeric_columns") for column in metadata[group]
        }
        if column_types.get(date_column) != "date":
            raise ValueError("registered_postgres_date_required")
        if measure_column not in column_types or measure_column == date_column:
            raise ValueError("registered_exact_sum_measure_required")
        measure_type = column_types[measure_column]
        self._columns = {date_column: "date", measure_column: measure_type}
        mart = self._mart()
        if check_draft(mart, self._catalog(), _OPERATIONS):
            raise ValueError("invalid_stage2_draft")

        # This fixture is generated locally for the selected columns. The
        # aggregate checks registered types, performs the sum and checks grain.
        _, comma, scale = measure_type.removesuffix(")").partition(",")
        values = (2, 3, 7)
        if comma:
            exponent = -int(scale)
            values = tuple(Decimal(f"{value}e{exponent}") for value in values)
        days = ("2000-01-01", "2000-01-01", "2000-01-02")
        example = prepare_stage2_daily_aggregate(
            {relation: self._columns}, relation,
            ({date_column: day, measure_column: value} for day, value in zip(days, values, strict=True)),
            date_column=date_column, measure_column=measure_column,
        )
        self._examples = tuple(
            f"합성 예시 · {date_column}={day}, {self._measure_id}={total}"
            for day, total in example.rows
        )

    def _catalog(self) -> Catalog:
        # B3 requires a capture mode, physical key and secret reference for
        # PostgreSQL. These placeholders are for planning the snapshot only.
        config = {
            "contract_version": 2,
            "source_id": self._provenance.source_id,
            "connection": {
                "kind": "postgres", "secret_ref": "STAGE2_PLANNING_ONLY", "read_from": "replica_or_cdc",
            },
            "tables": {self._table: {
                "role": "event_stream", "key": "__stage2_planning_only__", "capture": "cdc",
                "time": self._date_column,
                "measures_from": {self._measure_id: self._measure_column},
            }},
        }
        return Catalog(
            config, {self._table: dict(self._columns)},
            {self._measure_id: Measure("sum", self._table, self._measure_column)}, {},
        )

    def _mart(self) -> dict:
        return {"name": self._mart_name, "op": "aggregate", "grains": ["day"], "measures": [self._measure_id]}

    def load_scope(self, source: ConnectedSource) -> PlanningScope | None:
        """Return the scope only for the exact relation selected by the shared gate."""
        provenance = self._provenance
        if (source.source_id != provenance.source_id or source.version != provenance.version
                or len(source.tables) != 1 or source.tables[0][0] != provenance.relation
                or not self._columns.keys() <= set(source.tables[0][1])):
            return None
        return PlanningScope(
            self._catalog(), _OPERATIONS, examples=(Example(self._mart(), {}, {}, self._examples),),
        )

    def approved_plan(self, draft: ApprovalCardInput) -> Stage2ApprovedPlan:
        """Map the server-held, human-reviewed draft before any token is issued.

        Save the returned digest with the original reviewed binding. Rebuild
        the design from freshly resolved source evidence for the publication
        approval's current-binding lookup. The caller owns conversation state.
        """
        if (not isinstance(draft, ApprovalCardInput) or draft.route != "operator"
                or draft.confirmed_definitions != () or draft.profile_answers != ()
                or draft.example_rows != self._examples or not isinstance(draft.settings_json, str)):
            raise ValueError("invalid_stage2_draft")
        config = parse_object(RawResponse(draft.settings_json))
        expected = {**self._catalog().source_config, "definitions": {}, "marts": [self._mart()]}
        # Exact equality excludes every optional operator and source field, even
        # where B3 permits it (for example, a filter or an additional grain).
        if config != expected or validate(config):
            raise ValueError("invalid_stage2_draft")
        reviewed = {"source": asdict(self._provenance), "draft": asdict(draft)}
        digest = sha256(json.dumps(reviewed, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return Stage2ApprovedPlan(
            self._provenance, self._mart_name, self._date_column, self._measure_column, digest,
        )
