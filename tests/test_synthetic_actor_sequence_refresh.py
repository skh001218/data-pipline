"""합성 사용자 부분 갱신을 독립 전체 순서 오라클로 검증한다."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from copy import deepcopy

import pytest

from generalization.cli import _load
from generalization.source_v2 import local_actor_sequence_refresh as local
from test_elp_source_validate import _example

T = datetime(2026, 1, 1, tzinfo=timezone.utc)


def event(actor, key, action='view', at=T):
    return (actor, key, action, at)


def oracle(events):
    # SQL이나 구현 보조 함수를 사용하지 않는 전체 사용자 순서 계산이다.
    result = {}
    for actor in {e[0] for e in events}:
        ordered = sorted((e for e in events if e[0] == actor), key=lambda e: (e[3], e[1]))
        selected = []
        cursor = -1
        for action in ('view', 'cart', 'order_paid'):
            cursor = next((i for i in range(cursor + 1, len(ordered))
                           if ordered[i][2] == action), len(ordered))
            if cursor == len(ordered):
                break
            selected.append(ordered[cursor])
        if not selected:
            continue
        status = 'not_reached'
        if len(selected) == 3:
            elapsed = selected[2][3] - selected[0][3]
            status = 'reached' if elapsed <= timedelta(hours=168) else 'outside_window'
        result[actor] = (actor, selected[0][1], selected[1][1] if len(selected) > 1 else None,
                         selected[2][1] if len(selected) > 2 else None, status)
    return result


def fixture():
    before = (event('edit', '01'), event('edit', '02', 'cart', T + timedelta(seconds=2)), event('move', '01'),
              event('move', '02', 'cart'), event('drop', '01'), event('keep', '01'),
              event('edit', '03', 'order_paid', T + timedelta(microseconds=1500000)),
              event('target', '02', 'cart'), event('target', '03', 'order_paid'),
              event('add', '02', 'cart'), event('add', '03', 'order_paid'))
    changes = (local.ActorSequenceChange('added', None, event('add', '01')),
               local.ActorSequenceChange('modified', before[1], event('edit', '02', 'cart', T + timedelta(seconds=1))),
               local.ActorSequenceChange('modified', before[2], event('target', '01')),
               local.ActorSequenceChange('deleted', before[4], None))
    post = tuple(e for e in before if e not in (before[1], before[2], before[4])) + tuple(
        c.after for c in changes if c.after is not None)
    class Inputs(dict):
        reads = None
        def __getitem__(self, key):
            self.reads.append(key)
            assert key != 'keep'
            return super().__getitem__(key)
    inputs = Inputs({a: local.CompleteActorSequence(tuple(e for e in post if e[0] == a), True)
                     for a in ('add', 'edit', 'move', 'target', 'drop')})
    inputs.reads = []
    return dict(config=_load(_example()), name='view_to_paid_funnel', changes=changes,
                actor_inputs=inputs, prior_rows=oracle(before)), post


def test_combined_changes_full_oracle_and_exact_sql_scope(monkeypatch):
    args, post = fixture()
    prior = deepcopy(args['prior_rows'])
    original = local._execute_sequence
    loaded = []
    def spy(model, rows):
        loaded.extend(rows)
        return original(model, rows)
    monkeypatch.setattr(local, '_execute_sequence', spy)
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.status == 'ready_offline'
    assert result.rows == oracle(post)
    assert set(args['actor_inputs'].reads) == {'add', 'edit', 'move', 'target', 'drop'}
    assert len(args['actor_inputs'].reads) == 5
    assert sorted(loaded) == sorted(e for e in post if e[0] != 'keep')
    assert result.rows['keep'] is args['prior_rows']['keep']
    assert 'move' not in result.rows and 'drop' not in result.rows
    assert args['prior_rows'] == prior
    print('combined add/edit/move/delete: full Python oracle matched; SQL actors=add,edit,move,target; drop empty; keep reads/calculations=0')


@pytest.mark.parametrize('delta,status', [(-1, 'reached'), (0, 'reached'), (1, 'outside_window')])
def test_boundary_and_ascii_ties(delta, status):
    rows = (event('a', 'z', 'cart'), event('a', 'Z'), event('a', '~', 'order_paid',
            T + timedelta(hours=168, microseconds=delta)), event('a', 'A', 'cart'),
            event('a', 'zz', 'view', T + timedelta(seconds=1)))
    result = local.refresh_synthetic_actor_sequence(_load(_example()), 'view_to_paid_funnel',
        {'a': local.CompleteActorSequence(rows, True)}, {},
        changes=(local.ActorSequenceChange('added', None, rows[1]),))
    assert result.rows == oracle(rows)
    assert result.rows['a'] == ('a', 'Z', 'z', '~', status)
    print(f'168h {delta:+d}us: {status}; ASCII tie first view=Z, cart=z')


def test_full_history_can_contain_unrelated_actions():
    # 기존 합성 SQL은 퍼널 외 이벤트를 입력에서 거부하지 않고 단계 선택에서 무시한다.
    args, post = fixture()
    unrelated = event('edit', '00', 'search')
    evidence = args['actor_inputs']['edit']
    args['actor_inputs']['edit'] = replace(evidence, rows=(*evidence.rows, unrelated))
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.status == 'ready_offline'
    assert result.rows == oracle((*post, unrelated))
    print('whole affected history: unrelated action ignored by existing funnel SQL')


def test_preserved_rows_are_the_same_rows_validated():
    # 검증 이후에 값이 달라질 수 있는 매핑을 다시 순회하지 않는다.
    args, post = fixture()
    class SingleRead(dict):
        scans = 0

        def items(self):
            self.scans += 1
            assert self.scans == 1
            return super().items()

    prior = args['prior_rows'] = SingleRead(args['prior_rows'])
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.rows is not None
    assert result.rows == oracle(post)
    assert result.rows['keep'] is prior['keep']
    assert prior.scans == 1


@pytest.mark.parametrize('case', ['missing', 'incomplete', 'missing_after', 'missing_before', 'old_move',
    'old_delete', 'wrong_after', 'duplicate', 'wrong_group', 'naive', 'nonutc', 'unicode', 'limit',
    'duplicate_change', 'bad_prior', 'exception', 'grain'])
def test_atomic_rejections(case, monkeypatch):
    args, _ = fixture()
    inputs = args['actor_inputs']
    if case == 'missing': del inputs['drop']
    elif case == 'incomplete': inputs['drop'] = local.CompleteActorSequence((), False)
    elif case == 'missing_after': args['changes'] = (replace(args['changes'][1], after=None),)
    elif case == 'missing_before': args['changes'] = (replace(args['changes'][1], before=None),)
    elif case == 'old_move': inputs['move'] = local.CompleteActorSequence((args['changes'][2].before,), True)
    elif case == 'old_delete': inputs['drop'] = local.CompleteActorSequence((args['changes'][3].before,), True)
    elif case == 'wrong_after': inputs['edit'] = local.CompleteActorSequence((event('edit', '02'),), True)
    elif case == 'duplicate': inputs['edit'] = replace(inputs['edit'], rows=inputs['edit'].rows * 2)
    elif case == 'wrong_group': inputs['edit'] = local.CompleteActorSequence((event('keep', '01'),), True)
    elif case in ('naive', 'nonutc', 'unicode'):
        row = event('add', 'é' if case == 'unicode' else '01', at=(T.replace(tzinfo=None) if case == 'naive'
                    else T.astimezone(timezone(timedelta(hours=1))) if case == 'nonutc' else T))
        args['changes'] = (local.ActorSequenceChange('added', None, row),)
    elif case == 'limit': inputs['add'] = local.CompleteActorSequence(tuple(event('add', str(i)) for i in range(257)), True)
    elif case == 'duplicate_change': args['changes'] += args['changes'][:1]
    elif case == 'bad_prior': args['prior_rows'] = {'keep': ('other', '01', None, None, 'not_reached')}
    elif case == 'exception':
        def broken(*_): raise ValueError('PRIVATE raw event secret')
        monkeypatch.setattr(local, '_execute_sequence', broken)
    elif case == 'grain':
        model = local.generate_actor_sequence(args['config'], args['name'])
        monkeypatch.setattr(local, 'generate_actor_sequence', lambda *_: replace(model, actor_grain_check_sql='select 1'))
    snapshot = deepcopy(args['prior_rows'])
    identities = dict(args['prior_rows'])
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.status == 'failed_offline' and result.rows is None
    assert 'PRIVATE' not in repr(result) and 'secret' not in repr(result)
    assert args['prior_rows'] == snapshot
    assert all(args['prior_rows'][a] is row for a, row in identities.items())
    print(f'{case}: atomic rejection; prior values/objects preserved')


def test_no_changes_or_equal_images_do_not_read_or_execute(monkeypatch):
    args, _ = fixture()
    def forbidden(*_): raise AssertionError('no SQL')
    monkeypatch.setattr(local, '_execute_sequence', forbidden)
    for changes in ((), (local.ActorSequenceChange('modified', event('keep', '01'), event('keep', '01')),)):
        args['changes'] = changes
        result = local.refresh_synthetic_actor_sequence(**args)
        assert result.rows == args['prior_rows']
        assert all(result.rows[a] is row for a, row in args['prior_rows'].items())
    assert args['actor_inputs'].reads == []
    print('empty/equal changes: post-image reads=0; SQL=0; prior objects preserved')


def test_verbatim_sql_bound_rows_and_isolated_duckdb(monkeypatch):
    args, post = fixture()
    model = local.generate_actor_sequence(args['config'], args['name'])
    connect = local.duckdb.connect
    statements, bound, connections = [], [], []
    class Tracked:
        def __init__(self, db): self.db = db
        def __enter__(self): return self
        def __exit__(self, *_): self.db.close()
        def execute(self, sql, *params):
            statements.append(sql)
            return self.db.execute(sql, *params)
        def executemany(self, sql, rows):
            assert sql == 'insert into synthetic_common_events values (?, ?, ?, ?)'
            bound.extend(rows)
            return self.db.executemany(sql, rows)
        def sql(self, sql):
            statements.append(sql)
            return self.db.sql(sql)
        def table(self, name): return self.db.table(name)
    def memory_only(target, *, config):
        assert target == ':memory:'
        assert config == {'threads': '1', 'enable_external_access': 'false',
                          'autoinstall_known_extensions': 'false', 'autoload_known_extensions': 'false'}
        db = connect(target, config=config)
        connections.append(db)
        return Tracked(db)
    monkeypatch.setattr(local.duckdb, 'connect', memory_only)
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.rows == oracle(post)
    assert statements.count(model.sql) == 1
    assert statements.count(model.actor_grain_check_sql) == 1
    assert "set TimeZone = 'UTC'" in statements
    assert sorted(bound) == sorted(e for e in post if e[0] != 'keep')
    assert len(connections) == 1
    with pytest.raises(local.duckdb.Error): connections[0].execute('select 1')
    print('DuckDB spy: original SELECT/check each once; bound affected rows only; UTC; isolated connection closed')


def test_confirmed_empty_removes_last_view_without_sql(monkeypatch):
    args, _ = fixture()
    args['changes'] = (args['changes'][3],)
    def forbidden(*_): raise AssertionError('empty input must not connect')
    monkeypatch.setattr(local.duckdb, 'connect', forbidden)
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.status == 'ready_offline' and 'drop' not in result.rows
    assert args['actor_inputs'].reads == ['drop']
    assert all(result.rows[a] is row for a, row in args['prior_rows'].items() if a != 'drop')
    print('confirmed empty actor: old view row removed; no SQL connection')


@pytest.mark.parametrize('changes_kind', ['empty', 'equal', 'partial'])
def test_deprecated_boundary_prior_is_rejected(changes_kind):
    # 구 정책의 표시가 남은 prior는 무변경·부분 갱신에서도 소급 채택하지 않는다.
    args, _ = fixture()
    args['prior_rows']['keep'] = ('keep', '01', '02', '03', 'boundary_unconfirmed')
    if changes_kind == 'empty':
        args['changes'] = ()
    elif changes_kind == 'equal':
        args['changes'] = (local.ActorSequenceChange('modified', event('keep', '01'), event('keep', '01')),)
    snapshot, identities = deepcopy(args['prior_rows']), dict(args['prior_rows'])
    result = local.refresh_synthetic_actor_sequence(**args)
    assert result.status == 'failed_offline' and result.rows is None
    assert result.reasons == ('actor_sequence_refresh_rejected',)
    assert args['prior_rows'] == snapshot
    assert all(args['prior_rows'][a] is row for a, row in identities.items())
    print(f'{changes_kind}: deprecated boundary_unconfirmed prior rejected; original preserved')


def test_exact_boundary_late_payment_partial_refresh():
    # 동일 포함 정책으로 만든 직전 후보에 정각 결제 한 건만 추가한다.
    before = (event('a', '01'), event('a', '02', 'cart'), event('keep', '01'))
    paid = event('a', '03', 'order_paid', T + timedelta(hours=168))
    prior = oracle(before)
    snapshot = deepcopy(prior)
    result = local.refresh_synthetic_actor_sequence(_load(_example()), 'view_to_paid_funnel',
        {'a': local.CompleteActorSequence((*before[:2], paid), True)}, prior,
        changes=(local.ActorSequenceChange('added', None, paid),))
    assert result.status == 'ready_offline' and result.rows == oracle((*before, paid))
    assert result.rows['a'][-1] == 'reached'
    assert result.rows['keep'] is prior['keep'] and prior == snapshot
