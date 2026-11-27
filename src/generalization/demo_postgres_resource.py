"""Bind an explicitly injected isolated runtime to the core demo; no native backend."""
from collections.abc import Callable
from dataclasses import dataclass
import re
from typing import Any, Protocol

from .demo_bulk_offline import DemoBulkError
from .demo_postgres_catalog import _DATABASE
from .demo_postgres_once import DemoOncePlan, DemoOnceResult, prepare_demo_once, run_demo_once
from .demo_postgres_writer import DemoOwnership


@dataclass(frozen=True)
class RuntimeLimits:
    memory_mib: int
    memory_with_swap_mib: int
    cpus: int
    pids: int
    shm_mib: int
    data_mib: int
    socket_mib: int
    temp_mib: int
    client_seconds: int


@dataclass(frozen=True)
class RuntimeRequest:
    run_id: str
    image_id: str
    label: str
    limits: RuntimeLimits
    transaction_timeouts_ms: tuple[int, int, int]  # statement, lock, idle


@dataclass(frozen=True)
class OwnedResource:
    container_id: str
    image_id: str
    label: str


@dataclass(frozen=True)
class RuntimeFacts:
    identity: OwnedResource
    limits: RuntimeLimits
    no_network_or_published_ports: bool
    private_socket_only: bool
    no_host_or_persistent_mounts: bool
    read_only_root: bool
    no_restart: bool


@dataclass(frozen=True)
class WriteSession:
    cursor: Any
    client_sessions: int
    exclusive_ddl_control: bool
    restricted_role_and_bounded_transaction: bool


@dataclass(frozen=True)
class OwnedAbsence:
    identity: OwnedResource
    container_absent: bool
    volumes_absent: bool
    port_bindings_absent: bool
    connections_absent: bool


class IsolatedRuntime(Protocol):
    """Unbound native boundary. Claims and observations must come from the actual runtime.

    start_new consumes a separate one-use authority and never adopts an existing
    resource. create_fresh records creation receipts before writer readback. The
    active write session uses trusted pg_catalog, the requested local timeouts,
    and one non-superuser owner; keep all other DDL-capable sessions and exec
    access excluded through post-commit verification. All calls must be bounded. remove_owned must atomically scope removal by full ID,
    never by a reusable name or label alone.
    record_status persists only the fixed reason before any destructive recovery.
    """

    def start_new(self, request: RuntimeRequest) -> OwnedResource: ...
    def inspect(self, resource: OwnedResource) -> RuntimeFacts: ...
    def create_fresh(self, resource: OwnedResource, plan: DemoOncePlan) -> DemoOwnership: ...
    def open_write(self, resource: OwnedResource, pins: DemoOwnership) -> WriteSession: ...
    def record_status(self, resource: OwnedResource, status: str) -> bool: ...
    def close_write(self, session: WriteSession) -> bool: ...
    def remove_owned(self, resource: OwnedResource) -> None: ...
    def read_absence(self, resource: OwnedResource) -> OwnedAbsence: ...


def run_resource_candidate(run_id: str, image_id: str, *, synthetic_inputs: Callable[[], dict[str, Any]],
                           runtime: IsolatedRuntime | None = None) -> DemoOnceResult:
    """Compose only the missing resource/transaction checks around the accepted runner."""
    if runtime is None:
        return DemoOnceResult('native_runtime_unavailable', 'not_started')
    if not isinstance(image_id, str) or not re.fullmatch(r'sha256:[0-9a-f]{64}', image_id):
        return DemoOnceResult('invalid_local_image_id', 'not_started')
    plan = prepare_demo_once(run_id)
    memory, cpus, pids, deadline = plan.bounds
    request = RuntimeRequest(run_id, image_id, f'io.elp.demo.run={run_id}',
                             RuntimeLimits(memory, memory, cpus, pids, 32, 192, 4, 8, deadline),
                             (10_000, 1_000, 10_000))
    resource: OwnedResource | None = None
    session: WriteSession | None = None
    owned = False
    exclusive = False

    def provision(accepted: DemoOncePlan) -> tuple[Any, DemoOwnership]:
        nonlocal resource, session, owned, exclusive
        resource = runtime.start_new(request)
        if (not isinstance(resource, OwnedResource) or not re.fullmatch('[0-9a-f]{64}', resource.container_id)
                or resource.image_id != request.image_id or resource.label != request.label):
            raise DemoBulkError('resource_identity_unconfirmed')
        facts = runtime.inspect(resource)
        if (facts.identity != resource or facts.limits != request.limits
                or not all(flag is True for flag in (facts.no_network_or_published_ports, facts.private_socket_only,
                                                     facts.no_host_or_persistent_mounts, facts.read_only_root,
                                                     facts.no_restart))):
            raise DemoBulkError('runtime_isolation_unconfirmed')
        owned = True
        pins = runtime.create_fresh(resource, accepted)
        if not isinstance(pins, DemoOwnership) or pins.run_id != request.run_id:
            raise DemoBulkError('creation_receipt_unconfirmed')
        session = runtime.open_write(resource, pins)
        if (type(session.client_sessions) is not int or session.client_sessions != 1
                or session.exclusive_ddl_control is not True
                or session.restricted_role_and_bounded_transaction is not True):
            raise DemoBulkError('exclusive_ddl_unconfirmed')
        cursor = session.cursor
        conn = cursor.connection
        if conn.autocommit is not False or conn.info.transaction_status.name != 'INTRANS':
            raise DemoBulkError('demo_transaction_required')
        # Reuse the catalog observer's fixed DB query to refuse a wrong DB before locking.
        cursor.execute(_DATABASE, ())
        if tuple(cursor.fetchall()) != ((pins.database, pins.database_oid, pins.owner, pins.owner),):
            raise DemoBulkError('demo_target_mismatch')
        exclusive = True
        # Lock only fixed relations. The #156 observer rechecks the full catalog
        # on this same cursor after locking, before the first INSERT.
        for target in accepted.targets:
            cursor.execute(f'LOCK TABLE ONLY "{target.schema}"."{target.table}" IN ACCESS SHARE MODE', ())
        return cursor, pins

    def recover(status: str) -> bool:
        # Never remove on partial bootstrap or unknown exclusivity. Preserve the
        # original outcome independently of the cleanup result.
        if not owned or resource is None or runtime.record_status(resource, status) is not True:
            return False
        if not exclusive or session is None or runtime.close_write(session) is not True:
            return False
        if runtime.inspect(resource).identity != resource:
            return False
        runtime.remove_owned(resource)
        absence = runtime.read_absence(resource)
        return absence.identity == resource and all(flag is True for flag in (
            absence.container_absent, absence.volumes_absent, absence.port_bindings_absent,
            absence.connections_absent,
        ))

    result = run_demo_once(plan, provision=provision, synthetic_inputs=synthetic_inputs, recover=recover)
    if result.cleanup == 'held' and owned and resource is not None:
        # #157 deliberately avoids invoking recovery on COMMIT/ROLLBACK uncertainty.
        # Persist the safe reason without closing/removing or replaying the run.
        try:
            runtime.record_status(resource, result.status)
        except Exception:
            pass  # The returned result still preserves the original fixed status.
    return result
