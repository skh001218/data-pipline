"""Run the existing half-open SCD2 join on confirmed local customer history only."""
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import sqlite3

from ingest.scd2_lab import as_of_sql

from .cdc_offline import LocalCDCSession
from .local_projection_binding import CDCProjectionBinding
from .paid_event_extraction import parse_synthetic_paid_time
from .source_v2.confirmed_privacy import projection_dropped_columns, validated_projection_config
from .source_v2.event_time_join import plan_synthetic_event_time_join
from .synthetic_replay_customer_history import confirmed_customer_tier_versions


@dataclass(frozen=True)
class SyntheticOrder:
    """Explicit fixture order ID, customer ID, and UTC Unix microsecond event time."""

    order_id: str
    customer_id: str
    event_us: int


def join_confirmed_customer_tiers(
    session: LocalCDCSession, orders: tuple[SyntheticOrder, ...], *, customer_table: str = "fixture_state",
) -> tuple[tuple[str, str], ...]:
    """Return (order ID, tier) pairs in input order, or reject without partial output."""
    if any(type(order) is not SyntheticOrder or type(order.order_id) is not str or not order.order_id
           or type(order.customer_id) is not str or not order.customer_id
           or type(order.event_us) is not int or not -(2**63) <= order.event_us < 2**63
           for order in orders):
        raise ValueError("explicit_synthetic_order_key_and_event_time_required")
    ids = tuple(order.order_id for order in orders)
    if not ids or len(ids) != len(set(ids)):
        raise ValueError("unconfirmed_event_match_observation")

    # Read only the explicitly selected confirmed history; legacy callers keep fixture_state.
    versions = confirmed_customer_tier_versions(session, table=customer_table)
    tiers = {(v.key, v.valid_from_us): v.value for v in versions}
    # Alias customer keys to the lab query's fixed column names only inside SQLite.
    # This reuses its predicate unchanged and does not assert a production key mapping.
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("create temp table events (event_id text primary key, product_id text, event_ts integer)")
        db.execute("create temp table dim_product_scd2_b (product_id text, price integer, brand text, "
                   "category_id text, is_deleted integer, valid_from integer, valid_to integer, "
                   "primary key (product_id, valid_from))")
        db.executemany("insert into events values (?, ?, ?)",
                       ((order.order_id, order.customer_id, order.event_us) for order in orders))
        db.executemany("insert into dim_product_scd2_b values (?, 0, '', '', 0, ?, ?)",
                       ((v.key, v.valid_from_us, v.valid_to_us) for v in versions))
        db.execute("pragma query_only=on")
        rows = db.execute(as_of_sql("temp", "temp", "b").as_string()).fetchall()

    # Retain LEFT JOIN placeholders for explicit zero-match rejection, and never expose
    # any row until the reused gate confirms exactly one version for every fixture order.
    observed = tuple((row[0], row[3] is not None) for row in rows)
    verdict = plan_synthetic_event_time_join(ids, observed, as_of="event_time", key_verified=True)
    if verdict.status != "safe":
        raise ValueError(",".join(verdict.reasons))
    matched = {row[0]: tiers[row[1], row[3]] for row in rows}
    return tuple((order_id, matched[order_id]) for order_id in ids)


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def join_confirmed_paid_order_tiers(
    orders: LocalCDCSession, customers: LocalCDCSession, *, customer_table: str = "fixture_state",
) -> tuple[tuple[str, str], ...]:
    """Join confirmed paid orders; the canonical customer path requires an explicit order_id."""
    # Preserve the legacy fixture's order identity only on its original path.
    order_id_field = "key" if customer_table == "fixture_state" else "order_id"
    facts = []
    for row in orders.rows("orders"):
        order_id, customer_id, paid_at = row.get(order_id_field), row.get("customer_id"), row.get("paid_at")
        if type(order_id) is not str or not order_id or type(customer_id) is not str or not customer_id or paid_at is None:
            raise ValueError("explicit_synthetic_order_key_and_event_time_required")
        # Convert the explicit UTC instant with integer arithmetic; float epochs lose precision.
        delta = parse_synthetic_paid_time(paid_at) - _EPOCH
        event_us = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
        facts.append(SyntheticOrder(order_id, customer_id, event_us))
    # Validate the whole confirmed input before delegating; no partial joined rows escape.
    return join_confirmed_customer_tiers(customers, tuple(facts), customer_table=customer_table)


def join_confirmed_paid_order_tiers_from_yaml(
    orders_root: Path, customers_root: Path, raw: bytes,
) -> tuple[tuple[str, str], ...]:
    """Validate both declarations and saved pointers before opening either confirmed input."""
    config = validated_projection_config(raw)
    order = config['tables'].get('orders', {})
    customer = config['tables'].get('customers', {})
    # Bind declarations to the existing fixture fields and the declared customer relationship.
    endpoints = ('orders.customer_id', 'customers.customer_id')
    has_edge = any(tuple(side.strip() for side in edge.split('->')) == endpoints
                   for edge in config.get('relationships', []))
    if ((order.get('role'), order.get('key'), order.get('capture')) != ('entity_state', 'order_id', 'cdc')
            or order.get('events_from', {}).get('order_paid') != 'paid_at'
            or (customer.get('role'), customer.get('key'), customer.get('capture'), customer.get('history'))
            != ('dimension', 'customer_id', 'cdc', 'scd2') or not has_edge):
        raise ValueError('paid_tier_join_declaration_unconfirmed')

    # Resolve both hash holds first. The synthetic customer history's tier field is `value`.
    order_dropped = projection_dropped_columns(order)
    customer_dropped = projection_dropped_columns(customer)
    for declaration, dropped, required in (
        (order, order_dropped, {'order_id', 'customer_id', 'paid_at'}),
        (customer, customer_dropped, {'customer_id', 'value'}),
    ):
        # An explicit keep on a required field is not evidence that it is unprotected.
        if required & dropped or any(declaration.get('pii', {}).get(column) == 'keep' for column in required):
            raise ValueError('pii_join_dependency_unavailable')
    # Reopen the two pinned versions only after both stored source/policy comparisons succeed.
    source_id = config['source_id']
    order_binding = CDCProjectionBinding(source_id, 'orders', tuple(sorted(order.get('pii', {}).items())))
    customer_binding = CDCProjectionBinding(source_id, 'customers', tuple(sorted(customer.get('pii', {}).items())))
    orders, customers = LocalCDCSession.reopen_projection_pair(
        (orders_root, order_binding), (customers_root, customer_binding),
    )
    return join_confirmed_paid_order_tiers(orders, customers, customer_table='customers')
