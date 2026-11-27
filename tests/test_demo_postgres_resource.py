"""Prove resource-provider ordering over the accepted composition with doubles."""
from dataclasses import replace

from generalization.demo_postgres_resource import (
    RuntimeFacts, RuntimeLimits, OwnedResource, OwnedAbsence, WriteSession, run_resource_candidate,
)
from test_demo_bulk_offline import inputs
from test_demo_postgres_catalog import PINS, RUN
from test_demo_postgres_once import Session

IMAGE = 'sha256:' + 'a' * 64


class Runtime:
    def __init__(self, case=None):
        self.case = case
        self.cursor = Session('commit_unknown' if case == 'commit' else None)
        self.trace = self.cursor.trace
        if case == 'database':
            self.cursor.database = [('wrong_demo', 999, 'demo_owner', 'demo_owner')]
        self.identity = OwnedResource('b' * 64, IMAGE, f'io.elp.demo.run={RUN}')
        execute = self.cursor.execute

        def execute_with_lock(query, params):
            if query.startswith('LOCK TABLE ONLY'):
                assert params == () and query.endswith(' IN ACCESS SHARE MODE')
                self.trace.append('lock')
            else:
                execute(query, params)

        self.cursor.execute = execute_with_lock

    def start_new(self, request):
        assert request.image_id == IMAGE and request.limits == RuntimeLimits(512, 512, 1, 64, 32, 192, 4, 8, 120)
        self.trace.append('start')
        return self.identity

    def inspect(self, resource):
        assert resource == self.identity
        self.trace.append('inspect')
        target = replace(resource, container_id='c' * 64) if (self.case == 'identity' or (self.case == 'recheck' and 'close' in self.trace)) else resource
        limits = RuntimeLimits(512, 512, 1, 64, 32, 192, 4, 8, 120)
        if self.case == 'bounds':
            limits = replace(limits, client_seconds=121)
        return RuntimeFacts(target, limits, True, True, True, True, True)

    def create_fresh(self, resource, plan):
        assert resource == self.identity and len(plan.creation_sql) == 9
        self.trace.append('create_receipt')
        return PINS

    def open_write(self, resource, pins):
        assert resource == self.identity and pins is PINS
        self.trace.append('open_write')
        return WriteSession(self.cursor, 1, self.case != 'ddl', self.case != 'role')

    def record_status(self, resource, status):
        assert resource == self.identity
        self.trace.append(status)
        return True

    def close_write(self, session):
        assert session.cursor is self.cursor
        self.trace.append('close')
        return True

    def remove_owned(self, resource):
        assert resource == self.identity
        self.trace.append('remove')

    def read_absence(self, resource):
        assert resource == self.identity
        self.trace.append('absence')
        return OwnedAbsence(resource, True, True, True, self.case != 'absence')


def run(tmp_path, runtime):
    return run_resource_candidate(RUN, IMAGE, runtime=runtime, synthetic_inputs=lambda: inputs(tmp_path))


def test_disabled_default_and_scoped_provider_order(tmp_path):
    def forbidden_inputs():
        raise AssertionError('disabled mode must not access inputs')

    disabled = run_resource_candidate(RUN, IMAGE, synthetic_inputs=forbidden_inputs)
    assert (disabled.status, disabled.cleanup) == ('native_runtime_unavailable', 'not_started')
    runtime = Runtime()
    result = run(tmp_path, runtime)
    assert (result.status, result.cleanup, result.counts) == ('fixture_match', 'absence_reported', (1, 1, 2))
    assert runtime.trace[:8] == ['start', 'inspect', 'create_receipt', 'open_write', 'catalog', 'lock', 'lock', 'lock']
    assert runtime.trace[-5:] == ['fixture_match', 'close', 'inspect', 'remove', 'absence']


def test_refusals_hold_without_replay_or_unproved_cleanup(tmp_path):
    for case, status, cleanup in (
        ('identity', 'provision_refused', 'unconfirmed'), ('bounds', 'provision_refused', 'unconfirmed'),
        ('database', 'provision_refused', 'unconfirmed'), ('ddl', 'provision_refused', 'unconfirmed'),
        ('role', 'provision_refused', 'unconfirmed'), ('commit', 'load_commit_unknown', 'held'),
        ('recheck', 'fixture_match', 'unconfirmed'), ('absence', 'fixture_match', 'unconfirmed'),
    ):
        runtime = Runtime(case)
        result = run(tmp_path, runtime)
        assert (result.status, result.cleanup) == (status, cleanup)
        assert runtime.trace.count('start') == 1
        if case != 'absence':
            assert 'remove' not in runtime.trace and 'absence' not in runtime.trace
        if case in {'identity', 'bounds', 'database', 'ddl', 'role'}:
            assert 'lock' not in runtime.trace and 'write' not in runtime.trace
        if case in {'identity', 'bounds'}:
            assert 'create_receipt' not in runtime.trace
        if case == 'commit':
            assert runtime.trace[-2:] == ['commit', 'load_commit_unknown']
