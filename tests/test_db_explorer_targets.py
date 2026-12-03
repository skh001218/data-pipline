from dataclasses import FrozenInstanceError, replace
import json

import pytest

from db_explorer.targets import TargetConfigError, TargetRegistry, UnknownTargetError


def registration(**overrides):
    row = {
        "id": "c_R3xB9",
        "name": "운영 DB",
        "engine": "postgresql",
        "tab": "operational",
        "host": "orders-db.company.test",
        "port": 5432,
        "database": "orders_prod",
        "tls": "verify-full",
    }
    row.update(overrides)
    return row


def test_lookup_uses_only_the_exact_id():
    row = registration()
    registry = TargetRegistry([row])
    target = registry.resolve(row["id"])
    assert (target.engine, target.host, target.port, target.database, target.tls) == (
        "postgresql", "orders-db.company.test", 5432, "orders_prod", "verify-full",
    )

    for value in (
        "unknown-id", row["id"].upper(), f" {row['id']}", row["name"], row["host"],
        f"{row['host']}:{row['port']}", {"id": row["id"], "host": "other-db"},
        {"id": row["id"]}, [row["id"]], 5432, None,
    ):
        with pytest.raises(UnknownTargetError, match="^unknown connection id$"):
            registry.resolve(value)

    with pytest.raises(TypeError):
        registry.resolve(row["id"], host="other-db")


def test_projections_are_allowlisted_and_cannot_change_registrations():
    row = registration()
    registry = TargetRegistry([row])
    public, = registry.public_connections()
    admin, = registry.admin_connections()
    assert json.loads(json.dumps(public)) == {
        "id": "c_R3xB9", "name": "운영 DB", "engine": "postgresql", "tab": "operational",
    }
    assert json.loads(json.dumps(admin)) == {
        "id": "c_R3xB9", "name": "운영 DB", "engine": "postgresql",
        "host": "orders-db.company.test", "port": 5432, "database": "orders_prod",
    }

    row["host"] = "other-db"
    public["id"] = "other-id"
    admin["port"] = 1
    target = registry.resolve("c_R3xB9")
    assert target.host == "orders-db.company.test"
    assert registry.admin_connections()[0]["port"] == 5432
    assert registry.public_connections()[0]["id"] == "c_R3xB9"
    with pytest.raises(FrozenInstanceError):
        target.port = 1
    with pytest.raises(TargetConfigError, match="invalid connection host"):
        replace(target, host="postgresql://bad")


def test_accepts_mart_registrations_and_preserves_installation_order():
    registry = TargetRegistry([
        registration(id="p" * 40, tab="mart", host="postgres", database="gold_retail", port=1),
        registration(id="rt_mart", engine="clickhouse", tab="mart", host="2001:db8::1",
                     database="rt", port=65535, tls="disable"),
    ])
    assert [row["id"] for row in registry.public_connections()] == ["p" * 40, "rt_mart"]
    assert registry.resolve("rt_mart").tls == "disable"


def test_empty_installation():
    registry = TargetRegistry([])
    assert registry.public_connections() == registry.admin_connections() == []
    with pytest.raises(UnknownTargetError):
        registry.resolve("unknown")


@pytest.mark.parametrize("value", [None, {}, "[]", (), [None], [[]]])
def test_requires_json_array_of_objects(value):
    with pytest.raises(TargetConfigError):
        TargetRegistry(value)


@pytest.mark.parametrize("field", registration())
def test_each_registration_field_is_required(field):
    row = registration()
    del row[field]
    with pytest.raises(TargetConfigError, match="invalid registration fields"):
        TargetRegistry([row])


@pytest.mark.parametrize("field", ["username", "password", "dsn", "options", "sslmode", "hostaddr"])
def test_extra_fields_are_rejected_without_echoing_values(field, caplog):
    value = "unique-test-credential-64821"
    with pytest.raises(TargetConfigError, match="invalid registration fields") as captured:
        TargetRegistry([registration(**{field: value})])
    assert value not in str(captured.value)
    assert value not in caplog.text


def test_duplicate_ids_fail_the_whole_registry():
    with pytest.raises(TargetConfigError, match=r"connections\[1\]: duplicate connection id"):
        TargetRegistry([registration(), registration(host="another-db")])


@pytest.mark.parametrize("host", ["db", "pg-1.company.test.", "192.0.2.1", "::1"])
def test_accepts_plain_dns_names_and_ip_literals(host):
    assert TargetRegistry([registration(host=host)]).resolve("c_R3xB9").host == host


@pytest.mark.parametrize(("field", "value"), [
    ("id", ""), ("id", 1), ("id", "x" * 41), ("id", "server:5432"), ("id", "id\n"), ("id", "-db"),
    ("name", ""), ("name", " padded "), ("name", "a\nb"), ("name", "a" * 121),
    ("engine", "mysql"), ("engine", "PostgreSQL"), ("engine", []), ("engine", "clickhouse"),
    ("tab", "operating"), ("tab", None),
    ("host", "postgresql://db"), ("host", "user:credential-watch@db"), ("host", "db:5432"),
    ("host", "db/path"), ("host", "db?option=value"), ("host", "db#fragment"), ("host", "db,other-db"),
    ("host", " db"), ("host", "db\n"), ("host", "db\x00"), ("host", "/tmp/pg"),
    ("host", "[::1]"), ("host", "fe80::1%eth0"), ("host", "127.1"), ("host", "0177.0.0.1"),
    ("host", "0x7f000001"), ("host", "127.0.0.1."), ("host", "999.1.1.1"), ("host", "0.0.0.0"),
    ("host", "db..test"), ("host", "-db.test"), ("host", "a" * 64), ("host", False),
    ("host", "::ffff:192.0.2.1"),
    ("port", 0), ("port", 65536), ("port", 5432.0), ("port", "5432"), ("port", True),
    ("database", ""), ("database", "a" * 64), ("database", "name\x00"),
    ("database", "postgresql://db/name"), ("database", "dbname=real password=credential-watch"),
    ("tls", "prefer"), ("tls", "require"), ("tls", None), ("tls", True),
])
def test_rejects_invalid_values_without_echoing_credentials(field, value):
    with pytest.raises(TargetConfigError, match=r"^connections\[0\]: ") as captured:
        TargetRegistry([registration(**{field: value})])
    assert "credential-watch" not in str(captured.value)
