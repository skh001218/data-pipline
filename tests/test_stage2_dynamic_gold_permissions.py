"""Run the shipped psql ACL scripts against a disposable PostgreSQL fixture."""

import os
from pathlib import Path
import subprocess

import psycopg
import pytest

from nl_mart.stage2_dynamic_gold import provision_stage2_mart_registry
from nl_mart.stage2_publication_binding import PublicationEnrollment, PublicationSource
from test_stage2_gold_store import postgres  # noqa: F401 - isolated fixture


SQL_ROOT = Path(__file__).resolve().parents[1] / 'examples' / 'stage2-create-on-approve'


def test_sql_grants_only_source_schema_and_future_tables(postgres):
    _, params = postgres
    cid = os.environ.get('STAGE2_DISPOSABLE_PG_CONTAINER', '')
    if not cid:
        pytest.skip('requires the isolated psql/Docker harness')
    assert subprocess.check_output(
        ['docker', 'inspect', '-f', '{{.HostConfig.NetworkMode}}', cid], text=True, timeout=10,
    ).strip() == 'none'
    assert subprocess.check_output(
        ['docker', 'inspect', '-f', '{{index .Config.Labels "owner"}}', cid], text=True, timeout=10,
    ).strip() == 'dev-runner-2-stage2-create-on-approve'
    assert Path(os.environ['STAGE2_DISPOSABLE_PG_SOCKET'], '.s.PGSQL.5432').is_socket()
    assert os.environ['STAGE2_DISPOSABLE_PG_DB'] == params['dbname']

    source = PublicationSource('src_permissions', 1, 'shop.orders', 'f' * 64)
    enrollment = PublicationEnrollment(source, 'gold_src_permissions')

    def run(name):
        return subprocess.run(
            ['docker', 'exec', '-i', cid, 'psql', '-X', '-h', '/s', '-U', 'postgres', '-d',
             params['dbname'], '-v', 'gold_schema=gold_src_permissions', '-v', 'writer_role=stage2_writer',
             '-v', 'reader_role=stage2_reader'], input=(SQL_ROOT / name).read_text(),
            capture_output=True, text=True, timeout=30,
        )

    with psycopg.connect(**params, user='postgres', autocommit=True) as admin:
        admin.execute('CREATE SCHEMA gold_src_permissions AUTHORIZATION stage2_provisioner')
        admin.execute('CREATE SCHEMA gold_other')
        admin.execute('CREATE TABLE gold_src_permissions.existing_private (n integer)')
        provision_stage2_mart_registry(enrollment, connect=lambda: psycopg.connect(
            **params, user='stage2_provisioner',
        ))
        admin.execute('GRANT CREATE ON SCHEMA gold_other TO stage2_writer')
        bad = run('publisher.sql')
        assert bad.returncode != 0 and 'preflight failed' in bad.stderr, bad
        assert admin.execute("SELECT has_schema_privilege('stage2_writer','gold_src_permissions','CREATE')").fetchone() == (False,)
        admin.execute('REVOKE CREATE ON SCHEMA gold_other FROM stage2_writer')
        for script in ('publisher.sql', 'explorer-reader.sql'):
            result = run(script)
            assert result.returncode == 0 and 'COMMIT' in result.stdout, result

    with psycopg.connect(**params, user='stage2_writer', autocommit=True) as writer:
        writer.execute('CREATE TABLE gold_src_permissions.future_mart (total numeric)')
        writer.execute('INSERT INTO gold_src_permissions.future_mart VALUES (47)')
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            writer.execute('CREATE TABLE gold_other.must_not_exist (total numeric)')
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            writer.execute('DELETE FROM gold_src_permissions.stage2_mart_registry')

    with psycopg.connect(**params, user='stage2_reader', autocommit=True) as reader:
        assert reader.execute('SELECT total FROM gold_src_permissions.future_mart').fetchone() == (47,)
        assert reader.execute('SELECT count(*) FROM gold_src_permissions.stage2_mart_registry').fetchone() == (0,)
        for query in (
            'SELECT n FROM gold_src_permissions.existing_private',
            'INSERT INTO gold_src_permissions.future_mart VALUES (99)',
            'CREATE TABLE gold_src_permissions.must_not_exist (total numeric)',
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                reader.execute(query)
