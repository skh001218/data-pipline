"""Worker factory for the private B5 daily aggregate fixture."""

from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import stat

import psycopg

from .b5_batch_backend import BatchRefresh
from .b5_batch_capture import IcebergEventCapture
from .b5_batch_store import PostgresStore


ROOT_ENV = "ELP_B5_PRIVATE_ROOT"
DATABASE = "elp_b5_runtime"
READER = "b5_source_reader"
WRITER = "b5_stage_writer"
SOCKET_PORT = 5432
SOCKET_NAME = f".s.PGSQL.{SOCKET_PORT}"
IMAGE = "sha256:e754b839f447639b7004895f4d8a4bfcb4e9dbe3a1bc035f27f646562a16fd61"
CONFIG_FILE = Path(__file__).with_name("b5_batch_runtime_config.json")
CONFIG_SHA256 = "1e57c114aaba878adee523ea73e0ed4d0d23043767f017a2cf59a3d625914a93"
REVISION = "v21.6/b5-backend-80afe22588e0-runtime-1"


def _local_entry(entry, kind, mode):
    if (not kind(entry.st_mode) or entry.st_uid != os.getuid()
            or stat.S_IMODE(entry.st_mode) != mode):
        raise ValueError("B5 fixture entry must be private and owned by the worker")


def _identity(entry):
    return [entry.st_dev, entry.st_ino]


class PrivatePostgres:
    def __init__(self, root):
        self.root = Path(root)
        if not self.root.is_absolute() or self.root.resolve(strict=True) != self.root:
            raise ValueError("B5 fixture root requires a canonical absolute path")
        _local_entry(self.root.lstat(), stat.S_ISDIR, 0o700)
        proof = self.root / "owner.json"
        _local_entry(proof.lstat(), stat.S_ISREG, 0o600)
        self.owner = json.loads(proof.read_bytes())
        if (self.owner["root"] != str(self.root) or self.owner["image"] != IMAGE
                or self.owner["network"] != "none" or self.owner["published_ports"] != []
                or self.owner["socket_port"] != SOCKET_PORT):
            raise ValueError("B5 fixture ownership proof does not match the private runtime")

    @contextmanager
    def socket_host(self):
        if any(name.startswith("PG") for name in os.environ):
            raise ValueError("B5 fixture requires a clean libpq environment")
        fd = os.open(self.root / "s", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            directory = os.fstat(fd)
            _local_entry(directory, stat.S_ISDIR, 0o700)
            endpoint = os.stat(SOCKET_NAME, dir_fd=fd, follow_symlinks=False)
            _local_entry(endpoint, stat.S_ISSOCK, 0o700)
            if (_identity(directory) != self.owner["socket_directory"]
                    or _identity(endpoint) != self.owner["socket"]):
                raise ValueError("B5 fixture socket identity changed")
            yield f"/proc/self/fd/{fd}"
        finally:
            os.close(fd)

    def connect(self, role, *, verify_system=False):
        if role not in (READER, WRITER, "b5_dbt_candidate"):
            raise ValueError("B5 fixture role is unsupported")
        options = "-c timezone=UTC -c search_path=pg_catalog"
        if role == READER:
            options += " -c default_transaction_read_only=on"
        with self.socket_host() as host:
            conn = psycopg.connect(
                host=host, port=SOCKET_PORT, dbname=DATABASE, user=role,
                connect_timeout=3, autocommit=True, options=options,
            )
        try:
            actual = conn.execute("""
                SELECT current_database(), current_user, inet_server_addr(), inet_server_port()
            """).fetchone()
            if actual != (DATABASE, role, None, None):
                raise RuntimeError("B5 session is outside the private Unix-only fixture")
            if verify_system:
                observed = conn.execute(
                    "SELECT system_identifier::text FROM pg_control_system()"
                ).fetchone()
                if observed != (self.owner["system_identifier"],):
                    raise RuntimeError("B5 session is outside the admitted PostgreSQL cluster")
        except BaseException:
            conn.close()
            raise
        return conn


def make_runtime(*, daily=False):
    postgres = PrivatePostgres(os.environ[ROOT_ENV])
    config_bytes = CONFIG_FILE.read_bytes()
    if sha256(config_bytes).hexdigest() != CONFIG_SHA256:
        raise ValueError("B5 synthetic mart configuration hash changed")
    bronze = postgres.root / "bronze"
    work = postgres.root / "work"
    for path in (bronze, work):
        _local_entry(path.lstat(), stat.S_ISDIR, 0o700)

    @contextmanager
    def source():
        with postgres.connect(READER) as conn:
            yield conn

    source_file = postgres.root / "source.json"
    if os.path.lexists(source_file):
        from .b5_convergence import make_refresh

        return make_refresh(postgres, config_bytes, source_file, daily=daily)

    return BatchRefresh(
        store=PostgresStore(lambda: postgres.connect(WRITER)),
        capture=IcebergEventCapture(source, bronze, work),
        config=json.loads(config_bytes), config_sha256=CONFIG_SHA256, revision=REVISION,
    )
