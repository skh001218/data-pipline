"""Plan one Stage 2 daily aggregate with the offline DataPipelineDesign flow."""

import json
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from db_explorer.stage2_source import POSTGRES_TIMESTAMPTZ, SourceProvenance, Stage2Source
from generalization.source_v2.stage2_category_sum import prepare_stage2_category_sum
from generalization.source_v2.stage2_daily_aggregate import (
    Stage2Measure,
    prepare_stage2_daily_aggregate,
    prepare_stage2_daily_counts,
    validate_stage2_count_measures,
)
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
    measure_column: str | None
    draft_digest: str
    timezone: str | None = None
    filter_column: str | None = None
    filter_value: str | None = field(default=None, repr=False)
    measures: tuple[Stage2Measure, ...] = ()
    category_column: str | None = None


class Stage2Design:
    """Pin one server-selected design to the current Stage2Source handoff.

    The caller supplies the registered day, aggregate bindings, optional text
    category and, for a timestamp, the calendar timezone. Any filter literal
    must come from verified source rows selected by the server. The model gets the B3
    aggregate route, while the caller shows the bound policy from the
    approved plan on the create card.
    """

    def __init__(
        self, source: Stage2Source, *, date_column: str, measure_column: str | None = None, mart_name: str,
        timezone: str | None = None, filter_column: str | None = None, filter_value: str | None = None,
        measures: tuple[Stage2Measure, ...] = (), category_column: str | None = None,
    ) -> None:
        self._provenance = source.provenance
        relation = tuple(source.provenance.relation.split("."))
        if len(relation) != 2 or any(not IDENTIFIER.fullmatch(part) for part in relation):
            raise ValueError("registered_relation_required")
        self._table = relation[1]
        if not isinstance(date_column, str) or not IDENTIFIER.fullmatch(date_column):
            raise ValueError("registered_postgres_date_required")
        if type(measures) is not tuple or (measures and measure_column is not None):
            raise ValueError("configure_sum_or_count_measures")
        if measures and category_column is not None:
            raise ValueError("category_requires_sum_measure")
        if not measures and (not isinstance(measure_column, str) or not IDENTIFIER.fullmatch(measure_column)):
            raise ValueError("registered_exact_sum_measure_required")
        self._date_column = date_column
        self._measure_column = measure_column
        self._mart_name = mart_name
        self._measures = measures
        self._category_column = category_column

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
        self._columns = {date_column: date_type}
        if measures:
            registered_columns = {
                name: column["type_name"]
                for name, column in source.metadata.tables[self._table]["columns"].items()
            }
            validate_stage2_count_measures(registered_columns, measures)
            self._columns.update({
                measure.column: registered_columns[measure.column]
                for measure in measures if measure.column is not None
            })
            # B3 needs a registered column for each measure. The day anchors COUNT(*).
            self._catalog_measures = {
                measure.name: Measure(
                    measure.operation, self._table,
                    date_column if measure.column is None else measure.column,
                )
                for measure in measures
            }
        else:
            measure_types = {column["name"]: column["type_name"] for column in metadata["numeric_columns"]}
            if measure_column not in measure_types:
                raise ValueError("registered_exact_sum_measure_required")
            measure_type = measure_types[measure_column]
            self._columns[measure_column] = measure_type
            measure_id = f"sum_{measure_column}"
            self._catalog_measures = {measure_id: Measure("sum", self._table, measure_column)}
        category_types = {
            column["name"]: column["type_name"] for column in metadata.get("categorical_columns", ())
        }
        self._dimensions: frozenset[str] = frozenset()
        if category_column is not None:
            if (not isinstance(category_column, str) or not IDENTIFIER.fullmatch(category_column)
                    or category_column not in category_types):
                raise ValueError("registered_postgres_text_category_required")
            self._columns[category_column] = category_types[category_column]
            self._dimensions = frozenset({f"{self._table}.{category_column}"})
        self._required_columns = set(self._columns)
        self._filter_type = None
        if (filter_column is None) != (filter_value is None):
            raise ValueError("filter_column_and_value_required")
        if filter_column is not None:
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

        # The create card shows the bound bucketing and filter policy.
        label = "합성 예시" if date_type == "date" else "합성 예시 (DATE)"
        if measures:
            self._examples = self._count_examples(relation, label)
            return

        _, comma, scale = measure_type.removesuffix(")").partition(",")
        values = (2, 3, 7)
        if comma:
            exponent = -int(scale)
            values = tuple(Decimal(f"{value}e{exponent}") for value in values)
        days = ("2000-01-01", "2000-01-01", "2000-01-02")
        if category_column is not None:
            # Use synthetic categories, including when the filter fixes the category to one value.
            categories = ("A", "A", "A")
            if filter_column != category_column:
                days = (*days, days[0])
                categories = (*categories, "B")
                values = (*values, values[0])
            rows, _ = prepare_stage2_category_sum(
                {**self._columns, date_column: "date"},
                ({date_column: day, category_column: category, measure_column: value}
                 for day, category, value in zip(days, categories, values, strict=True)),
                date_column=date_column, category_column=category_column, measure_column=measure_column,
            )
            self._examples = tuple(
                f"{label} · {date_column}={day}, {category_column}={category}, {measure_id}={total}"
                for day, category, total in rows
            )
            return
        example = prepare_stage2_daily_aggregate(
            {relation: {date_column: "date", measure_column: measure_type}}, relation,
            ({date_column: day, measure_column: value} for day, value in zip(days, values, strict=True)),
            date_column=date_column, measure_column=measure_column,
        )
        self._examples = tuple(
            f"{label} · {date_column}={day}, {measure_id}={total}"
            for day, total in example.rows
        )

    def _count_examples(self, relation: tuple[str, str], label: str) -> tuple[str, ...]:
        # Two repeated values and a null on the first day, then a null on
        # the second, demonstrate how row counts and distinct counts differ.
        date_column = self._date_column
        columns = {**self._columns, date_column: "date"}
        first, second = "2000-01-01", "2000-01-02"
        distinct_values = {}
        for column, kind in columns.items():
            if column == date_column:
                continue
            if kind == "date":
                distinct_values[column] = first
            elif kind.startswith(("text", "character varying", "varchar")):
                distinct_values[column] = "a"
            else:
                distinct_values[column] = 1
        nulls = dict.fromkeys(distinct_values)
        rows = (
            {date_column: first, **distinct_values},
            {date_column: first, **distinct_values},
            {date_column: first, **nulls},
            {date_column: second, **nulls},
        )
        totals = prepare_stage2_daily_counts(
            {relation: columns}, relation, rows, date_column=date_column, measures=self._measures,
        )
        return tuple(
            f"{label} · {date_column}={day}, "
            + ", ".join(f"{measure.name}={counts[measure.name]}" for measure in self._measures)
            for day, counts in totals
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
                "measures_from": {name: measure.column for name, measure in self._catalog_measures.items()},
            }},
        }
        return Catalog(
            config, {self._table: dict(self._columns)},
            dict(self._catalog_measures), {}, dimensions=self._dimensions,
        )

    def _mart(self) -> dict:
        mart = {"name": self._mart_name, "op": "aggregate", "grains": ["day"],
                "measures": list(self._catalog_measures)}
        if self._dimensions:
            mart["by"] = sorted(self._dimensions)
        return mart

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
        if (self._measures or self._timezone is not None or self._filter_column is not None
                or self._category_column is not None):
            policy = {
                "date_type": self._columns[self._date_column],
                "timezone": self._timezone,
                "filter_column": self._filter_column,
                "filter_type": self._filter_type,
                "filter_value": self._filter_value,
            }
            if self._measures:
                policy["measures"] = [asdict(measure) for measure in self._measures]
                policy["measure_types"] = {
                    measure.column: self._columns[measure.column]
                    for measure in self._measures if measure.column is not None
                }
            else:
                policy["measure_type"] = self._columns[self._measure_column]
            if self._category_column is not None:
                policy["category_column"] = self._category_column
                policy["category_type"] = self._columns[self._category_column]
            reviewed["stage2_policy"] = policy
        digest = sha256(json.dumps(reviewed, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        return Stage2ApprovedPlan(
            self._provenance, self._mart_name, self._date_column, self._measure_column, digest,
            timezone=self._timezone, filter_column=self._filter_column, filter_value=self._filter_value,
            measures=self._measures, category_column=self._category_column,
        )
