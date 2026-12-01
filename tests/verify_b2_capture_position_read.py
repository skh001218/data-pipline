"""Verify the readback contract on a new, socket-only PostgreSQL cluster."""

import argparse
import ast
from dataclasses import asdict
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import psycopg
from psycopg.errors import InsufficientPrivilege
from psycopg.rows import dict_row

from generalization.b2_capture_position_read import (
    CdcPosition,
    IncrementalPosition,
    read_capture_positions,
)


ROOT = Path(__file__).resolve().parents[1]
KEY = ("fixture", "source.events")
WATERMARK = datetime(2026, 1, 1, 10, 0, 0, 123456, tzinfo=UTC)
INCREMENTAL_TIME = datetime(2026, 1, 1, 11, tzinfo=UTC)
CDC_TIME = datetime(2026, 1, 1, 12, tzinfo=UTC)


def candidate_ddl(module, name):
    # Use the candidate's schema/ACL verbatim without loading collection code.
    path = ROOT / "src" / "generalization" / (module + ".py")
    for node in ast.parse(path.read_text()).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name for target in node.targets
        ):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} missing from {path}")


def seed(owner):
    owner.execute("""
        CREATE ROLE b5_stage_writer LOGIN;
        CREATE ROLE b2_demo_cdc LOGIN;
        CREATE SCHEMA b5_fixture;
    """)
    for module, name in (
        ("b5_batch_store", "POSTGRES_STAGE_DDL"),
        ("b5_data_model", "SILVER_DDL"),
        ("b5_batch_ctl", "CTL_DDL"),
        ("b2_cdc_ctl", "CDC_CTL_DDL"),
    ):
        owner.execute(candidate_ddl(module, name))

    owner.execute("""
        INSERT INTO b5_fixture.refresh_stage VALUES
            ('d', 'r1', 'commit_bronze', 'ref1', '{}'),
            ('d', 'r2', 'commit_bronze', 'ref2', '{}'),
            ('d', 'r3', 'commit_bronze', 'ref3', '{}');
        INSERT INTO ctl.source_registry
            (binding_id, source_id, source_table, system_identifier,
             source_config_sha256, model_config_sha256, input_version)
        VALUES ('binding', 'fixture', 'source.events', 'system', 'source', 'model', 'v1'),
               ('empty', 'fixture', 'source.empty', 'system', 'source', 'model', 'v1'),
               ('unstarted', 'fixture', 'source.unstarted', 'system', 'source', 'model', 'v1');
    """)
    owner.execute("""
        INSERT INTO ctl.capture_run
            (binding_id, generation, bronze_ref, base_head, bronze_head,
             watermark, overlap_seconds, baseline_rows, added_rows, committed_at)
        VALUES ('binding', 'checkpoint', 'ref1', '{}', '{}', %s, 900, 0, 1, %s),
               ('binding', 'later', 'ref2', '{}', '{}', %s, 1800, 1, 1, %s + interval '1 day'),
               ('empty', 'bootstrap', 'ref3', '{}', '{}', NULL, 900, 0, 0, %s)
    """, (WATERMARK, INCREMENTAL_TIME, INCREMENTAL_TIME, INCREMENTAL_TIME, INCREMENTAL_TIME))
    owner.execute("""
        INSERT INTO ctl.cdc_capture_run
            (binding_id, generation, from_lsn, confirmed_lsn, bronze_snapshot_id,
             summary, committed_at)
        VALUES ('binding', 'checkpoint', '2/10', '2/20', 41, '{}', %s),
               ('binding', 'no-change', '2/20', '2/20', 41,
                '{"unchanged_checkpoint_generation":"checkpoint"}', %s + interval '1 day'),
               ('other', 'checkpoint', '3/10', '3/20', 42, '{}', %s)
    """, (CDC_TIME, CDC_TIME, CDC_TIME))
    owner.execute("""
        INSERT INTO ctl.capture_position VALUES ('binding', 'checkpoint'), ('empty', 'bootstrap');
        INSERT INTO ctl.cdc_capture_position VALUES
            ('fixture', 'source.events', 'binding', '{}', 'checkpoint'),
            ('other', 'source.events', 'other', '{}', 'checkpoint');
    """)


def verify(connect):
    with connect("owner") as owner, owner.transaction():
        seed(owner)

    with (connect("owner") as owner,
          connect("b5_stage_writer", read_only=True) as incremental,
          connect("b2_demo_cdc", read_only=True) as cdc):
        for reader in (incremental, cdc):
            assert reader.execute("SHOW transaction_read_only").fetchone() == ("on",)

        incremental.row_factory = dict_row

        def read():
            return read_capture_positions(*KEY, incremental=incremental, cdc=cdc)

        expected = (
            IncrementalPosition(*KEY, "binding", "checkpoint", INCREMENTAL_TIME, WATERMARK, 900),
            CdcPosition(*KEY, "binding", "checkpoint", CDC_TIME, "2/20"),
        )
        positions = read()
        assert positions == expected
        assert {p.capture_method for p in positions} == {"incremental", "cdc"}
        assert read_capture_positions(*KEY, incremental=incremental) == expected[:1]
        assert read_capture_positions(*KEY, cdc=cdc) == expected[1:]
        assert read_capture_positions(*KEY, incremental=owner, cdc=owner) == expected
        assert read_capture_positions("other", KEY[1], cdc=cdc) == (
            CdcPosition("other", KEY[1], "other", "checkpoint", CDC_TIME, "3/20"),
        )
        assert read_capture_positions("missing", KEY[1], incremental=incremental, cdc=cdc) == ()
        assert read_capture_positions(KEY[0], "source.unstarted", incremental=incremental) == ()
        assert read_capture_positions(KEY[0], "source.empty", incremental=incremental, cdc=cdc) == (
            IncrementalPosition(KEY[0], "source.empty", "empty", "bootstrap", INCREMENTAL_TIME, None, 900),
        )
        assert incremental.execute("SELECT 1 AS n").fetchone() == {"n": 1}

        for kwargs in ({"cdc": incremental}, {"incremental": cdc}):
            try:
                read_capture_positions(*KEY, **kwargs)
            except InsufficientPrivilege as error:
                assert error.sqlstate == "42501"
            else:
                raise AssertionError("cross-method access unexpectedly allowed")

        # An open writer transaction cannot alter either committed readback.
        owner.execute("BEGIN")
        owner.execute("UPDATE ctl.capture_position SET generation = 'later' WHERE binding_id = 'binding'")
        owner.execute("""
            INSERT INTO ctl.cdc_capture_run
                (binding_id, generation, from_lsn, confirmed_lsn, bronze_snapshot_id, summary)
            VALUES ('binding', 'pending', '2/20', '2/30', 43, '{}')
        """)
        owner.execute("""
            UPDATE ctl.cdc_capture_position SET generation = 'pending' WHERE binding_id = 'binding'
        """)
        assert read() == expected
        owner.execute("ROLLBACK")
        assert read() == expected

        return {
            "result": "PASS",
            "python": sys.version.split()[0],
            "psycopg": psycopg.__version__,
            "postgres": owner.execute("SHOW server_version").fetchone()[0],
            "listen_addresses": owner.execute("SHOW listen_addresses").fetchone()[0],
            "slots": owner.execute("SELECT count(*) FROM pg_catalog.pg_replication_slots").fetchone()[0],
            "positions": [asdict(position) for position in positions],
            "cdc_no_change_run_generation": "no-change",
            "cdc_from_lsn": "2/10",
            "checked": [
                "same identity under both methods", "original roles with read-only sessions",
                "cross-method SQLSTATE 42501 in both directions", "both methods on a common connection",
                "exact source matching, absent position and null initial watermark",
                "position pointer over newer run and CDC no-change receipt",
                "CDC binding and checkpoint generation join",
                "uncommitted and rolled-back pointer updates invisible",
            ],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path, help="existing directory for the private cluster")
    parser.add_argument("pg_bin", type=Path, help="directory containing initdb and pg_ctl")
    args = parser.parse_args()
    pg_bin = args.pg_bin.resolve(strict=True)
    base = args.workspace.resolve(strict=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env["TMPDIR"] = str(base)

    with TemporaryDirectory(prefix="readback-", dir=base) as directory:
        runtime = Path(directory)
        socket_dir = runtime / "socket"
        socket_dir.mkdir(mode=0o700)
        # Short Linux alias for a Unix socket inside the private scratch directory.
        fd = os.open(socket_dir, os.O_RDONLY | os.O_DIRECTORY)
        socket_path = f"/proc/{os.getpid()}/fd/{fd}"
        pgdata = runtime / "data"
        log = runtime / "postgres.log"
        port = 55432

        def command(binary, *arguments, check=True):
            result = subprocess.run(
                [pg_bin / binary, *arguments], env=env, cwd=runtime,
                capture_output=True, text=True, check=False, timeout=60,
            )
            if check and result.returncode:
                details = log.read_text() if log.exists() else ""
                raise RuntimeError(f"{binary}: {result.stdout}{result.stderr}{details}")
            return result

        def connect(user, *, read_only=False):
            return psycopg.connect(
                host=socket_path, port=port, dbname="postgres", user=user,
                autocommit=True, connect_timeout=5,
                options=f"-c default_transaction_read_only={'on' if read_only else 'off'} "
                        "-c search_path=pg_catalog -c timezone=UTC",
            )

        try:
            command("initdb", "-D", pgdata, "--auth-local=trust", "--auth-host=reject",
                    "--no-locale", "--encoding=UTF8", "--no-sync", "-U", "owner")
            command("pg_ctl", "-D", pgdata, "-l", log, "-w", "-t", "15", "start", "-o",
                    f"-c listen_addresses= -p {port} -k {socket_path} "
                    "-c unix_socket_permissions=0700 -c wal_level=replica")
            result = verify(connect)
        finally:
            try:
                if (pgdata / "postmaster.pid").exists():
                    command("pg_ctl", "-D", pgdata, "-w", "-t", "15", "-m", "immediate", "stop")
                assert not (pgdata / "postmaster.pid").exists()
                assert not list(socket_dir.iterdir())
            finally:
                os.close(fd)

    assert not runtime.exists()
    result["cleanup"] = {"server_stopped": True, "socket_removed": True, "cluster_removed": True}
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
