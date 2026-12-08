"""Plan one Stage 2 daily sum with the offline DataPipelineDesign flow."""

import json
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from db_explorer.stage2_source import POSTGRES_TIMESTAMPTZ, SourceProvenance, Stage2Source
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
    timezone: str | None = None
    filter_column: str | None = None
    filter_value: str | None = field(default=None, repr=False)


class Stage2Design:
    """Pin one server-selected design to the current Stage2Source handoff.

    The caller supplies the registered day and measure columns and, for a
    timestamp, the calendar timezone. Any filter literal must come from
    verified source rows selected by the server. The model gets the B3
    aggregate route, while the caller shows the bound policy from the
    approved plan on the create card.
    """

    def __init__(
        self, source: Stage2Source, *, date_column: str, measure_column: str, mart_name: str,
        timezone: str | None = None, filter_column: str | None = None, filter_value: str | None = None,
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
        date_types = {column["name"]: column["type_name"] for column in metadata["date_columns"]}
        date_type = date_types.get(date_column, "")
        if date_type == "date":
            if timezone is not None:
                raise ValueError("timezone_not_allowed_for_date")
        elif POSTGRES_TIMESTAMPTZ.fullmatch(date_type):
            if (not isinstance(timezone, str) or timezone in {"", "localtime", "posixrules"}
                    or timezone.startswith(("posix/", "right/"))):
                raise ValueError("iana_timezone_required")
            try:
                ZoneInfo(timezone)
            except (ValueError, ZoneInfoNotFoundError):
                raise ValueError("iana_timezone_required") from None
        else:
            raise ValueError("registered_postgres_date_required")
        measure_types = {column["name"]: column["type_name"] for column in metadata["numeric_columns"]}
        if measure_column not in measure_types:
            raise ValueError("registered_exact_sum_measure_required")
        measure_type = measure_types[measure_column]
        self._columns = {date_column: date_type, measure_column: measure_type}
        self._required_columns = set(self._columns)
        self._filter_type = None
        if (filter_column is None) != (filter_value is None):
            raise ValueError("filter_column_and_value_required")
        if filter_column is not None:
            category_types = {
                column["name"]: column["type_name"] for column in metadata.get("categorical_columns", ())
            }
            if (not isinstance(filter_column, str) or not IDENTIFIER.fullmatch(filter_column)
                    or filter_column not in category_types):
                raise ValueError("registered_postgres_text_filter_required")
            if type(filter_value) is not str or "\x00" in filter_value:
                raise ValueError("invalid_text_filter_literal")
            self._filter_type = category_types[filter_column]
            self._required_columns.add(filter_column)
        self._timezone = timezone
        self._filter_column = filter_column
        self._filter_value = filter_value
        mart = self._mart()
        if check_draft(mart, self._catalog(), _OPERATIONS):
            raise ValueError("invalid_stage2_draft")

        # Use synthetic calendar days to demonstrate the sum. The create card
        # shows the actual bucketing and filter policy from the approved plan.
        _, comma, scale = measure_type.removesuffix(")").partition(",")
        values = (2, 3, 7)
        if comma:
            exponent = -int(scale)
            values = tuple(Decimal(f"{value}e{exponent}") for value in values)
        days = ("2000-01-01", "2000-01-01", "2000-01-02")
        example = prepare_stage2_daily_aggregate(
            {relation: {date_column: "date", measure_column: measure_type}}, relation,
            ({date_column: day, measure_column: value} for day, value in zip(days, values, strict=True)),
            date_column=date_column, measure_column=measure_column,
        )
        label = "합성 예시" if date_type == "date" else "합성 예시 (DATE)"
        self._examples = tuple(
            f"{label} · {date_column}={day}, {self._measure_id}={total}"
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
                or not self._required_columns <= set(source.tables[0][1])):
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
        # B3 validates the original aggregate route. Execution policy belongs
        # to this server envelope and is bound to the same reviewed draft.
        # Legacy unfiltered DATE drafts retain their original digest.
        if self._timezone is not None or self._filter_column is not None:
            reviewed["stage2_policy"] = {
                "date_type": self._columns[self._date_column],
                "measure_type": self._columns[self._measure_column],
                "timezone": self._timezone,
                "filter_column": self._filter_column,
                "filter_type": self._filter_type,
                "filter_value": self._filter_value,
            }
        digest = sha256(json.dumps(reviewed, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return Stage2ApprovedPlan(
            self._provenance, self._mart_name, self._date_column, self._measure_column, digest,
            timezone=self._timezone, filter_column=self._filter_column, filter_value=self._filter_value,
        )
