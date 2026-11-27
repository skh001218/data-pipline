"""등록 지표만 컴파일해 제한된 실제 읽기전용 역할로 조회하는 G3 공통 경계다."""
from datetime import datetime
import hashlib
import json
import re
from pathlib import Path


class QueryExecutionError(ValueError):
    """원문 SQL/접속정보/서버 예외를 사용자에게 노출하지 않는 고정 실패다."""


class QueryService:
    def __init__(self, catalog, *, connection_factory, read_only_role, project_dir,
                 profiles_dir, executable, validator=None, compiler=None):
        if not re.fullmatch(r'[a-z_][a-z0-9_]{0,62}', read_only_role):
            raise ValueError('query: 읽기전용 역할 식별자가 유효하지 않습니다')
        self.catalog = catalog
        self._connection_factory = connection_factory
        self._role = read_only_role
        self._project = Path(project_dir)
        self._profiles = Path(profiles_dir)
        self._executable = executable
        self._validator = validator
        self._compiler = compiler
        self.last_execution = None

    def parse(self, text):
        from .catalog import parse_command
        return parse_command(self.catalog, text)

    def validate(self, query):
        if self._validator is None:
            from .catalog import validate_query
            return validate_query(self.catalog, query)
        return self._validator(self.catalog, query)

    def run(self, query):
        """A/B 공통: 입력 검증→MF 컴파일→RO 역할/10초/1000행→연결 닫기다."""
        normalized = self.validate(query)
        compiler = self._compiler
        if compiler is None:
            from .metricflow_adapter import compile_metricflow_query
            compiler = compile_metricflow_query
        compiled = compiler(self.catalog, normalized, project_dir=self._project,
            profiles_dir=self._profiles, executable=self._executable)
        statement = compiled['sql'].strip()
        if not re.match(r'(?is)^(?:/\*.*?\*/\s*|--[^\n]*\n\s*)*(select|with)\b', statement):
            raise QueryExecutionError('query: 등록 SELECT 컴파일 결과가 아닙니다')
        params = compiled.get('params', ())
        payload = json.dumps({'query': normalized, 'sql': statement, 'params': params},
            ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)
        query_hash = hashlib.sha256(payload.encode('utf-8')).hexdigest()
        connection = None
        execution = {'status': 'started', 'query_hash': query_hash, 'rows': None,
                     'read_only_role_verified': False, 'connection_closed': False}
        self.last_execution = execution
        try:
            from psycopg import sql
            connection = self._connection_factory()
            with connection.transaction():
                with connection.cursor() as cursor:
                    # 전역 설정을 바꾸지 않는다. 첫 실제 쿼리 전에 권한과 RO를 재확인한다.
                    cursor.execute('SET TRANSACTION READ ONLY')
                    cursor.execute(sql.SQL('SET LOCAL ROLE {}').format(sql.Identifier(self._role)))
                    cursor.execute("SET LOCAL statement_timeout = '10s'")
                    cursor.execute("SET LOCAL lock_timeout = '2s'")
                    cursor.execute("SELECT current_user,current_setting('transaction_read_only'),rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=current_user")
                    identity = cursor.fetchone()
                    if not identity or identity[0] != self._role or identity[1] != 'on' or any(identity[2:]):
                        raise QueryExecutionError('query: 실제 읽기전용 역할 확인 실패')
                    execution['read_only_role_verified'] = True
                    cursor.execute(statement, params)
                    if len(cursor.description or ()) != 2:
                        raise QueryExecutionError('query: 일자·값 결과 스키마 불일치')
                    values = cursor.fetchmany(1001)
                    if len(values) > 1000:
                        raise QueryExecutionError('query: 결과 행 상한 초과')
                    rows = []
                    for day, value in values:
                        if isinstance(day, datetime):
                            day = day.date()
                        rows.append({'event_date': day.isoformat() if hasattr(day, 'isoformat') else str(day), 'value': value})
            source = self.catalog['sources'][normalized['source_id']]
            result = {'query': normalized, 'rows': rows,
                'metric_definition': source['metrics'][normalized['metric']],
                'query_hash': query_hash, 'data_origin': 'local',
                'data_from': source['date_from'], 'data_to': source['date_to'],
                'contract_version': source['contract_version']}
            execution.update(status='completed', rows=len(rows))
            return result
        except Exception as error:
            execution.update(status='failed', error_type=type(error).__name__, sqlstate=getattr(error, 'sqlstate', None))
            raise QueryExecutionError('query: 조회 거부 또는 실행 실패') from None
        finally:
            # 실패에도 rollback/close한다. 자동 재실행이나 외부 세션 신호는 하지 않는다.
            if connection is not None:
                try:
                    connection.close()
                    execution['connection_closed'] = True
                except Exception:
                    execution.update(status='cleanup_failed', connection_closed=False)
                    raise QueryExecutionError('query: 소유 연결 닫기 실패') from None
