"""One-shot core demo preparation: compose existing PG seams; own no external resources."""
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from functools import partial
from typing import Any

from .demo_bulk_offline import DemoBulkError, load_demo_batch
from .demo_postgres_catalog import observe_demo_catalog
from .demo_postgres_writer import CoreDemoPostgresWriter, DemoCreation, DemoOwnership, plan_demo_creation


@dataclass(frozen=True)
class DemoOncePlan:
    run_id: str
    targets: tuple[DemoCreation, ...]
    bounds: tuple[int, int, int, int]  # MiB memory, CPUs, PIDs, client seconds
    creation_sql: tuple[str, ...]  # plan only: provision owns all execution


def prepare_demo_once(run_id: str) -> DemoOncePlan:
    """Reuse the P0-011 offline isolation limits, not its logical-decoding bootstrap."""
    targets = plan_demo_creation(run_id)
    # Names, markers and type tokens are fixed by the validated demo plan.
    statements = []
    for target in targets:
        names = ', '.join(f'"{name}" {kind}' + ('' if nullable else ' NOT NULL')
                          for name, kind, nullable in target.columns)
        statements.extend((f'CREATE SCHEMA "{target.schema}"',
                           f"COMMENT ON SCHEMA \"{target.schema}\" IS '{target.marker}'",
                           f'CREATE TABLE "{target.schema}"."{target.table}" ({names})'))
    return DemoOncePlan(run_id, targets, (512, 1, 64, 120), tuple(statements))


@dataclass(frozen=True)
class DemoOnceResult:
    status: str
    cleanup: str
    counts: tuple[int, ...] = ()


# Independent literal expectations from the preserved synthetic CSV/log/XLSX fixture.
# Compare selected keys, values and UTC observation times; never derive the oracle from INSERT rows.
_UTC = timezone.utc
_RETAIL_TIME = datetime(2010, 1, 1, 12, tzinfo=_UTC)
_READBACK = (
    ('rees46', '"product_id", "event_type", "created_at", "price"', '',
     (('00123', 'view', datetime(2019, 10, 1, tzinfo=_UTC), Decimal('1.2300')),)),
    ('nasa_http', '"action", "object_id", "event_ts_utc"', '',
     (('200', '/fixture?q=synthetic', datetime(1995, 7, 2, 3, 59, 59, tzinfo=_UTC)),)),
    ('online_retail_ii', '"order_id", "line_no", "product_id", "created_at", "quantity", "unit_price"',
     ' ORDER BY "line_no"', ((' 001 ', 1, ' SKU ', _RETAIL_TIME, Decimal('2'), Decimal('2.5499999999999998')),
                              ('002', 2, ' SKU ', _RETAIL_TIME, Decimal('2'), Decimal('2.5499999999999998')))),
)


def _verify_fixture(cursor: Any, targets: tuple[DemoCreation, ...]) -> tuple[int, ...] | None:
    # The validated plan supplies only fixed identifiers. LIMIT detects extra rows without an unbounded read.
    counts = []
    for target, (source, columns, order, expected) in zip(targets, _READBACK, strict=True):
        if target.source_id != source:
            return None
        cursor.execute(f'SELECT {columns} FROM "{target.schema}"."{target.table}"{order} LIMIT %s',
                       (len(expected) + 1,))
        if tuple(cursor.fetchall()) != expected:
            return None
        counts.append(len(expected))
    return tuple(counts)


def run_demo_once(plan: DemoOncePlan, *,
                  provision: Callable[[DemoOncePlan], tuple[Any, DemoOwnership]],
                  synthetic_inputs: Callable[[], dict[str, Any]],
                  recover: Callable[[str], bool]) -> DemoOnceResult:
    """Compose one authorized scope; all external effects remain caller-owned.

    Provision must supply an exclusive live scope, a same-scope cursor and
    independent creation receipt; it must never adopt existing objects. Invoke
    only with the pinned synthetic inputs. Recover must preserve the first safe
    status, close the session, verify exact owned resource identities before
    removing them, and return True only after absence readback. No default or
    real resource provider is included. The caller owns run admission and claim.
    """
    if plan != prepare_demo_once(plan.run_id):
        raise DemoBulkError('invalid_demo_once_plan')
    counts: tuple[int, ...] = ()
    status = 'provision_refused'
    try:
        cursor, ownership = provision(plan)
        status = 'load_refused'
        load_demo_batch(**synthetic_inputs(), writer=lambda: CoreDemoPostgresWriter(
            cursor, plan.run_id, ownership=ownership,
            observe=partial(observe_demo_catalog, run_id=plan.run_id),
        ))
        status = 'readback_failed'
        rows = _verify_fixture(cursor, plan.targets)
        if rows is None:
            status = 'readback_mismatch'
        else:
            status, counts = 'fixture_match', rows
    except DemoBulkError as error:
        # An uncertain COMMIT or rollback must not trigger replay or destructive recovery.
        if status == 'load_refused' and str(error) == 'commit_outcome_unknown':
            return DemoOnceResult('load_commit_unknown', 'held')
        if status == 'load_refused' and str(error) == 'write_refused_rollback_unconfirmed':
            return DemoOnceResult('load_rollback_unknown', 'held')
    except Exception:
        # Retain only the last safe stage; never emit driver payloads or row values.
        pass
    try:
        cleanup = 'absence_reported' if recover(status) is True else 'unconfirmed'
    except Exception:
        cleanup = 'unconfirmed'
    return DemoOnceResult(status, cleanup, counts)
