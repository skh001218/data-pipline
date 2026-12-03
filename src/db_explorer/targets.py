"""Validate installation DB registrations and resolve connection IDs locally."""

from dataclasses import dataclass
from ipaddress import IPv6Address, ip_address
import re
from types import MappingProxyType


# The installation relay uses the ID in a Unix socket filename.
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}")
_DNS_LABEL = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_NUMERIC_HOST_PART = re.compile(r"(?:[0-9]+|0[xX][0-9a-fA-F]+)")
_DATABASE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,62}")
_FIELDS = {"id", "name", "engine", "tab", "host", "port", "database", "tls"}


class TargetConfigError(ValueError):
    """A target registration is invalid."""


class UnknownTargetError(LookupError):
    """The supplied value does not identify a registered target."""


def _valid_host(host: object) -> bool:
    if type(host) is not str or not 1 <= len(host) <= 254 or "%" in host:
        return False
    try:
        address = ip_address(host)
    except ValueError:
        hostname = host.removesuffix(".")
        labels = hostname.split(".")
        return (
            len(hostname) <= 253
            and all(_DNS_LABEL.fullmatch(label) for label in labels)
            and not all(_NUMERIC_HOST_PART.fullmatch(label) for label in labels)
        )
    return not (
        address.is_unspecified or address.is_multicast
        or (isinstance(address, IPv6Address) and address.ipv4_mapped is not None)
    )


@dataclass(frozen=True, slots=True)
class Target:
    """A validated server-side registration, with TLS policy set explicitly."""

    id: str
    name: str
    engine: str
    tab: str
    host: str
    port: int
    database: str
    tls: str

    def __post_init__(self) -> None:
        if type(self.id) is not str or not _ID.fullmatch(self.id):
            raise TargetConfigError("invalid connection id")
        if (type(self.name) is not str or not 1 <= len(self.name) <= 120
                or not self.name.isprintable() or self.name != self.name.strip()):
            raise TargetConfigError("invalid connection name")
        if type(self.engine) is not str or self.engine not in ("postgresql", "clickhouse"):
            raise TargetConfigError("invalid connection engine")
        if type(self.tab) is not str or self.tab not in ("operational", "mart"):
            raise TargetConfigError("invalid connection tab")
        if self.tab == "operational" and self.engine != "postgresql":
            raise TargetConfigError("operational connections require PostgreSQL")
        if not _valid_host(self.host):
            raise TargetConfigError("invalid connection host")
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise TargetConfigError("invalid connection port")
        if type(self.database) is not str or not _DATABASE.fullmatch(self.database):
            raise TargetConfigError("invalid connection database")
        if type(self.tls) is not str or self.tls not in ("verify-full", "disable"):
            raise TargetConfigError("invalid connection TLS policy")


class TargetRegistry:
    """Build once from the installation configuration's JSON `connections` array."""

    def __init__(self, connections: object) -> None:
        if type(connections) is not list:
            raise TargetConfigError("connections must be an array")

        targets = {}
        for index, row in enumerate(connections):
            if type(row) is not dict or row.keys() != _FIELDS:
                raise TargetConfigError(f"connections[{index}]: invalid registration fields")
            try:
                target = Target(**row)
            except TargetConfigError as error:
                raise TargetConfigError(f"connections[{index}]: {error}") from None
            if target.id in targets:
                raise TargetConfigError(f"connections[{index}]: duplicate connection id")
            targets[target.id] = target
        self._targets = MappingProxyType(targets)

    def resolve(self, target_id: object, /) -> Target:
        """Resolve an exact ID. Treat malformed and unregistered IDs alike."""
        if type(target_id) is str and _ID.fullmatch(target_id):
            target = self._targets.get(target_id)
            if target is not None:
                return target
        raise UnknownTargetError("unknown connection id")

    def public_connections(self) -> list[dict[str, str]]:
        """Return only the fields the user-facing connection picker needs."""
        return [
            {"id": target.id, "name": target.name, "engine": target.engine, "tab": target.tab}
            for target in self._targets.values()
        ]

    def admin_connections(self) -> list[dict[str, str | int]]:
        """Return the configured addresses and metadata for the administrator view."""
        return [
            {
                "id": target.id,
                "name": target.name,
                "engine": target.engine,
                "host": target.host,
                "port": target.port,
                "database": target.database,
            }
            for target in self._targets.values()
        ]
