"""Viewer-owned read-only DB registrations; never start collection from here."""

from dataclasses import asdict, dataclass
from ipaddress import ip_address
from re import fullmatch
from secrets import token_hex, token_urlsafe
from threading import Lock
from time import monotonic

from db_explorer.admission import Rejected
from db_explorer.targets import Target, TargetConfigError, UnknownTargetError



RESOLVE = '/api/explorer/resolve'
REGISTER = '/api/explorer/register'
MAX_CA_BYTES = 16_384
_OWN_FIELDS = {'name', 'engine', 'tab', 'host', 'port', 'database', 'tls'}
_WARNINGS = {'public_temp_inherited', 'public_large_object_inherited'}


@dataclass(frozen=True)
class _Resolution:
    owner: str
    session_key: bytes
    target: Target
    pin: str
    installed: Target | None
    expires: float


def _endpoint(target):
    return target.engine, target.tab, target.host, target.port, target.database, target.tls


def warnings_from(handle):
    return [code for code in getattr(handle, 'warnings', ()) if code in _WARNINGS]


class UserConnections:
    def __init__(self, store, registry, installed_pins, static_connector, transport, *, clock=monotonic):
        if type(installed_pins) is not dict:
            raise ValueError('private destination bindings must be a map')
        self._store = store
        self._registry = registry
        self._fixed = {}
        self._static_connector = static_connector
        self._transport = transport
        for identifier, pin in installed_pins.items():
            target = registry.resolve(identifier)
            address = ip_address(pin)
            endpoint = _endpoint(target)
            if (type(pin) is not str or '%' in pin or target.engine != 'postgresql'
                    or address.is_unspecified or address.is_link_local or address.is_multicast
                    or getattr(address, 'ipv4_mapped', None) is not None or endpoint in self._fixed):
                raise ValueError('invalid installed PostgreSQL destination')
            self._fixed[endpoint] = target, str(address)
        self._clock = clock
        self._lock = Lock()
        self._pending = {}

    def _fixed_for(self, record):
        fixed = self._fixed.get(_endpoint(record.target))
        if record.installed_id is None:
            # Do not silently rebind previously external registrations to an installation artifact.
            return None
        if fixed is None or (fixed[0].id, fixed[1]) != (record.installed_id, record.pin):
            raise UnknownTargetError('unknown connection id')
        return fixed[0]

    def list(self, owner):
        destinations = [{**{k: getattr(target, k) for k in _OWN_FIELDS}, 'address': pin}
                        for target, pin in self._fixed.values()]
        connections = []
        for record in self._store.list(owner):
            try:
                fixed = self._fixed_for(record)
            except UnknownTargetError:
                continue
            connections.append({**{k: getattr(record.target, k) for k in ('id', 'name', 'engine', 'tab')},
                                'saved': True, 'catalog': 'mart' if fixed and fixed.tab == 'mart' else 'postgres'})
        return {'userConnections': True, 'connections': connections, 'allowedDestinations': destinations}

    def resolve(self, owner, key, payload):
        if type(payload) is not dict or payload.keys() != _OWN_FIELDS or payload.get('engine') != 'postgresql':
            raise Rejected('invalid_request')
        try:
            target = Target(id='ux-' + token_hex(16), **payload)
        except TargetConfigError:
            raise Rejected('invalid_request') from None
        # A local alias is an exact installer route, not a general-purpose private DNS exception.
        fixed = self._fixed.get(_endpoint(target))
        if fixed is None and any(target.host.rstrip('.').lower() == host.rstrip('.').lower()
                                 for _, _, host, _, _, _ in self._fixed):
            raise Rejected('destination_denied')
        installed, pin = fixed if fixed is not None else (None, self._transport.resolve(target))
        if type(pin) is not str:
            raise Rejected('destination_denied')
        try:
            pin = str(ip_address(pin))
        except ValueError:
            raise Rejected('destination_denied') from None
        with self._lock:
            now = self._clock()
            self._pending = {ticket: value for ticket, value in self._pending.items()
                             if value.expires > now and value.owner != owner}
            if len(self._pending) >= 256:
                raise Rejected('connection_busy')
            ticket = token_urlsafe(24)
            self._pending[ticket] = _Resolution(owner, key, target, pin, installed, now + 90)
        return {'resolutionId': ticket, 'address': pin}

    def register(self, owner, key, payload, *, active):
        from db_explorer.user_connection_store import ConnectionCapacityError

        if type(payload) is not dict or payload.keys() != {'resolutionId', 'username', 'password', 'caPem'}:
            raise Rejected('invalid_request')
        ticket, username, password, ca = (payload[k] for k in ('resolutionId', 'username', 'password', 'caPem'))
        if (type(ticket) is not str or not fullmatch(r'[A-Za-z0-9_-]{32}', ticket)
                or any(type(value) is not str or not 1 <= len(value) <= limit or not value.isprintable()
                       for value, limit in ((username, 256), (password, 1024)))
                or (ca is not None and (type(ca) is not str or not ca.isascii() or len(ca) > MAX_CA_BYTES
                                        or not ca.startswith('-----BEGIN CERTIFICATE-----')))):
            raise Rejected('invalid_request')
        with self._lock:
            pending = self._pending.get(ticket)
            if pending is None or pending.owner != owner or pending.session_key != key or pending.expires <= self._clock():
                raise Rejected('resolution_expired')
            del self._pending[ticket]
        target, installed = pending.target, pending.installed
        if ca is not None and (target.tls != 'verify-full' or installed is not None):
            raise Rejected('invalid_request')
        handle = self._dial(target, installed, pending.pin, ca, username, password)
        try:
            if not active():
                raise Rejected('forbidden')
            self._store.create(owner, target, pin=pending.pin, ca_pem=ca,
                               installed_id=installed.id if installed else None, username=username, password=password)
        except ConnectionCapacityError:
            handle.close()
            raise Rejected('connection_limit') from None
        except BaseException:
            handle.close()
            raise
        return target, handle

    def target(self, owner, identifier):
        record = self._store.get(owner, identifier)
        if record is None:
            raise UnknownTargetError('unknown connection id')
        self._fixed_for(record)
        return record.target

    def connect(self, owner, target):
        record = self._store.get(owner, target.id)
        if record is None or record.target != target:
            raise UnknownTargetError('unknown connection id')
        fixed = self._fixed_for(record)
        credentials = self._store.credentials(owner, target.id)
        if credentials is None:
            raise UnknownTargetError('unknown connection id')
        username, password = credentials
        return self._dial(target, fixed, record.pin, record.ca_pem, username, password)

    def catalog_target(self, owner, target):
        record = self._store.get(owner, target.id)
        if record is None or record.target != target:
            raise UnknownTargetError('unknown connection id')
        return self._fixed_for(record)

    def _dial(self, target, installed, pin, ca, username, password):
        if installed is not None:
            return self._static_connector(installed, username, password)
        return self._transport.connect(target, pin, ca, username, password)
