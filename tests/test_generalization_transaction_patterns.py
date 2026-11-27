"""합성 typed 행만 사용한다. DuckDB는 SQL 의미 확인 대역이며 PG 검증이 아니다."""

from decimal import Decimal, localcontext
import hashlib
import json
from pathlib import Path

import duckdb
from jinja2 import Environment, StrictUndefined
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
MARTS = ['daily_activity', 'top_objects', 'action_ratio', 'daily_revenue', 'customer_summary']


@pytest.fixture
def contract():
    from src.generalization.contracts import load_contract
    return load_contract(ROOT / 'sources/online_retail_ii.yaml')


def generate(contract, output):
    from src.generalization.transaction_patterns import generate_transaction_project
    return generate_transaction_project(contract, output, source_schema='typed', source_table='events')


def render(project, relative, adapter_name='duckdb'):
    """실제 생성 매크로를 렌더링하며 실행 대역을 명시한다."""
    env = Environment(undefined=StrictUndefined)
    class Adapter:
        def dispatch(self, name, namespace):
            assert namespace == 'generalization_transaction'
            return getattr(module, adapter_name + '__' + name,
                           getattr(module, 'default__' + name))
    env.globals.update(config=lambda **_: '', ref=lambda name: name,
                       source=lambda *_: 'typed.events', adapter=Adapter(),
                       **{'return': lambda value: value})
    module = env.from_string((project / 'macros/transaction_adapter.sql').read_text()).module
    for name in ('transaction_numeric', 'transaction_round', 'transaction_invoice'):
        env.globals[name] = getattr(module, name)
    return env.from_string((project / relative).read_text()).render()


def test_output_protection(tmp_path):
    output = tmp_path / 'existing'
    output.mkdir()
    with pytest.raises(FileExistsError):
        generate({}, output)


def test_selected_models_and_contract_digest(contract, tmp_path):
    from src.generalization.generate import generate_project
    from src.generalization.contracts import load_contract
    for index, selection in enumerate((['daily_revenue'], MARTS)):
        mapping = dict(contract)
        mapping['marts'] = selection
        path = tmp_path / f'contract{index}.yaml'
        raw = yaml.safe_dump(mapping).encode()
        path.write_bytes(raw)
        checked = load_contract(path)
        output = tmp_path / f'project{index}'
        result = generate_project(checked, output, baseline_dbt_dir=ROOT / 'absent',
                                  source_schema='typed', source_table='events')
        assert result['contract_sha256'] == hashlib.sha256(raw).hexdigest()
        assert result['contract_sha256_kind'] == 'raw_file'
        assert {p.stem for p in (output / 'models').glob('*.sql')} == {'transaction_common_events', *selection}
        assert set(result['files']) == {str(p.relative_to(output)) for p in output.rglob('*') if p.is_file()}
        assert result == json.loads((output / 'generation-manifest.json').read_text())
        metrics = yaml.safe_load((output / 'metrics.yml').read_text())
        assert set(metrics['patterns']) == set(selection)
    synthetic = dict(contract)
    result = generate(synthetic, tmp_path / 'dict')
    assert result['contract_sha256_kind'] == 'canonical_json_synthetic'
    assert result['contract_sha256'] == hashlib.sha256(json.dumps(synthetic, sort_keys=True,
        ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def test_rejections_without_output(contract, tmp_path):
    from src.generalization.transaction_patterns import generate_transaction_project
    for index, selection in enumerate(([], ['session_summary'], ['daily_revenue', 'daily_revenue'])):
        mapping = dict(contract)
        mapping['marts'] = selection
        output = tmp_path / f'denied{index}'
        with pytest.raises(ValueError):
            generate(mapping, output)
        assert not output.exists()
    with pytest.raises(ValueError):
        generate_transaction_project(contract, tmp_path / 'bad', source_schema='bad;', source_table='events')
    assert not (tmp_path / 'bad').exists()


def test_synthetic_exact_amounts_and_generated_checks(contract, tmp_path):
    mapping = dict(contract)
    mapping['marts'] = MARTS
    output = tmp_path / 'project'
    generate(mapping, output)
    source_id = contract['source_id']
    actor = hashlib.sha256(b'synthetic-customer').hexdigest()
    with localcontext() as context:
        context.prec = 60
        line = Decimal('2.5499999999999998') * Decimal('3')
        precise = Decimal('123456789012345678.123456789012345678')
        expected = line + precise - Decimal('1.000000000000000001')
    assert line == Decimal('7.6499999999999994')
    # 공개 원본이 아닌 가짜 송장과 가짜 상품만 사용한다.
    rows = [(source_id, 'e1', '2000-01-01', '2000-01-01 10:00:00+00', actor, None, 'sale', 'fake-a', str(line), '3', '{"invoice":"FAKE-1"}', [], 'real'),
            (source_id, 'e2', '2000-01-01', '2000-01-01 11:00:00+00', actor, None, 'sale', 'fake-b', str(precise), '1', '{"invoice":"FAKE-1"}', [], 'real'),
            (source_id, 'e3', '2000-01-01', '2000-01-01 12:00:00+00', None, None, 'cancel', 'fake-a', '-1.000000000000000001', '-1', '{"invoice":"cFAKE-2"}', ['actor_missing'], 'real')]
    with duckdb.connect(':memory:') as db:
        db.execute('create schema typed')
        db.execute('''create table typed.events(source_id varchar,event_id varchar,event_date date,
            event_ts_utc timestamptz,actor_id varchar,session_key varchar,action varchar,object_id varchar,
            amount decimal(38,18),quantity decimal(38,18),attributes json,quality_flags varchar[],data_origin varchar)''')
        db.executemany('insert into typed.events values (?,?,?,?,?,?,?,?,?,?,?,?,?)', rows)
        db.executemany('insert into typed.events values (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       [(*rows[0][:-1], origin) for origin in ('replay', 'fault_test', None)])
        db.execute('create view transaction_common_events as ' + render(output, 'models/transaction_common_events.sql'))
        for mart in MARTS:
            db.execute(f'create table {mart} as ' + render(output, f'models/{mart}.sql'))
        assert db.execute('select net_amount, order_count, cancel_amount from daily_revenue').fetchone() == (expected, 2, Decimal('-1.000000000000000001'))
        with localcontext() as context:
            context.prec = 60
            customer_amount = line + precise
        assert db.execute('select actor_id,order_count,net_amount,first_order_date,last_order_date from customer_summary').fetchone() == (actor, 1, customer_amount, __import__('datetime').date(2000,1,1), __import__('datetime').date(2000,1,1))
        assert db.execute('select event_count,actor_count from daily_activity').fetchone() == (3,1)
        assert db.execute('select object_id,event_count,object_rank from top_objects order by object_rank').fetchall() == [('fake-a',2,1),('fake-b',1,2)]
        assert db.execute("select ratio from action_ratio where action='cancel'").fetchone() == (Decimal('0.333333'),)
        for check in (output / 'tests').glob('*.sql'):
            assert db.execute(render(output, str(check.relative_to(output)))).fetchall() == []
        schema = yaml.safe_load((output / 'models/transaction_schema.yml').read_text())
        for model in schema['models']:
            for column in model['columns']:
                assert db.execute(f"select count(*) from {model['name']} where {column['name']} is null").fetchone() == (0,)
        db.execute('insert into daily_revenue select * from daily_revenue')
        assert db.execute(render(output, 'tests/daily_revenue_grain.sql')).fetchall()
        db.execute("update daily_revenue set data_origin='replay'")
        assert db.execute(render(output, 'tests/daily_revenue_real.sql')).fetchall()
    pg = render(output, 'models/daily_revenue.sql', 'postgres')
    assert 'as numeric)' in pg and 'round(' not in pg and 'float' not in pg
    assert "->> 'invoice'" in pg and 'time zone' not in pg.lower()
    bigquery = render(output, 'models/daily_revenue.sql', 'bigquery')
    assert 'bignumeric' in bigquery and 'json_value' in bigquery
