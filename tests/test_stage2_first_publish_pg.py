"""합성 t2 별칭으로만 첫 게시와 보호 경계를 확인한다."""

import os

import pytest
from psycopg import Error

from ingest import pg_first_publish
from stage2_first_publish_fixture import FirstPublishFixture
from stage2_publish_fixture import connect_fixture


pytestmark = pytest.mark.skipif(
    os.environ.get("ELP_STAGE2_RUN_PG_FIXTURE") != "1",
    reason="PostgreSQL fixture 실행에는 ELP_STAGE2_RUN_PG_FIXTURE=1이 필요합니다",
)


class _BeforeCommitFailure(RuntimeError):
    """게시 트랜잭션에만 주입할 시험 오류다."""


@pytest.fixture
def prepared():
    try:
        connection = connect_fixture()
    except Exception as error:
        pytest.fail(f"시험 연결 실패 ({type(error).__name__})", pytrace=False)
    fixture = FirstPublishFixture(connection)
    try:
        fixture.prepare()
        yield fixture
    except Error as error:
        pytest.fail(f"시험 준비 실패 ({type(error).__name__})", pytrace=False)
    finally:
        try:
            if fixture.can_cleanup:
                fixture.cleanup()
            else:
                pytest.fail("실행 상태가 확인되지 않아 시험 객체를 보존했습니다", pytrace=False)
        except Error as error:
            pytest.fail(f"시험 정리 실패 ({type(error).__name__})", pytrace=False)
        finally:
            connection.close()


def test_first_publish_exact_copy_and_registry(prepared):
    fixture = prepared
    try:
        with fixture.connection.transaction():
            fixture.connection.execute("SET TRANSACTION READ ONLY")
            before = fixture.snapshot(fixture.candidate, fixture.relations[fixture.candidate])
        result = fixture.publish()
        assert result["status"] == "published", result
        with fixture.connection.transaction():
            fixture.connection.execute("SET TRANSACTION READ ONLY")
            fixture.assert_published(result["target_schema_oids"], result["target_relation_oids"], before)
    except Error as error:
        pytest.fail(f"첫 게시 확인 실패 ({type(error).__name__})", pytrace=False)


def test_first_publish_conflict_keeps_existing_target(prepared):
    fixture = prepared
    try:
        fixture.create_collision()
        schema = fixture.targets["core"]
        with fixture.connection.transaction():
            fixture.connection.execute("SET TRANSACTION READ ONLY")
            before = fixture.snapshot(schema, ("dim_date",))

        result = fixture.publish()
        assert result == {"status": "unpublished", "phase": "write", "error_type": "DuplicateSchema"}
        with fixture.connection.transaction():
            fixture.connection.execute("SET TRANSACTION READ ONLY")
            fixture.assert_owned(schema)
            assert fixture.snapshot(schema, ("dim_date",)) == before
            fixture.assert_absent((fixture.targets["ops"], fixture.targets["marts"]))
    except Error as error:
        pytest.fail(f"충돌 보호 확인 실패 ({type(error).__name__})", pytrace=False)


def test_first_publish_before_commit_failure_leaves_no_target(prepared, monkeypatch):
    fixture = prepared
    observed = []

    def fail(connection):
        assert connection is fixture.connection
        for schema in fixture.targets.values():
            # 롤백 시험은 세 대상이 실제로 생성된 뒤 주입한다.
            assert connection.execute(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s)",
                (schema,),
            ).fetchone() == (True,)
        observed.append(True)
        raise _BeforeCommitFailure

    monkeypatch.setattr(pg_first_publish, "_before_commit", fail)
    result = fixture.publish()
    assert result == {
        "status": "unpublished", "phase": "before_commit", "error_type": "_BeforeCommitFailure",
    }
    assert observed == [True]
    try:
        with fixture.connection.transaction():
            fixture.connection.execute("SET TRANSACTION READ ONLY")
            fixture.assert_absent(fixture.targets.values())
            fixture.assert_owned(fixture.candidate)
    except Error as error:
        pytest.fail(f"롤백 확인 실패 ({type(error).__name__})", pytrace=False)
