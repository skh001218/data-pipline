"""가짜 요청만으로 G1 계약·원본·UTC·세션 경계를 검사한다."""
import copy
import gzip
from hashlib import sha256
from pathlib import Path
import sys
from datetime import datetime, timedelta, timezone

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from generalization.contracts import ContractError, load_contract, validate_contract
from generalization.request_reader import iter_request_records, source_sha256
from generalization.request_sessions import assign_inactivity_sessions
from ingest.identity import source_event_id


def contract():
    return load_contract(ROOT / 'sources/nasa_http.yaml')


def line(time='01/Jul/1995:23:59:59', request='GET /fixture HTTP/1.0', size='-', status='200'):
    return f'synthetic.invalid - - [{time} -0400] "{request}" {status} {size}\n'


def test_contract_sha_and_validation():
    checked = contract()
    assert checked.contract_sha256 == sha256((ROOT / 'sources/nasa_http.yaml').read_bytes()).hexdigest()
    assert checked['marts'] == ['daily_activity', 'top_objects', 'action_ratio']
    assert validate_contract(checked) == checked
    for path, value in [
        (('contract_version',), True), (('input', 'path'), '/forbidden'),
        (('input', 'format', 'pattern'), 'arbitrary'),
        (('fields', 'action', 'from'), 'wrong'),
        (('fields', 'actor_id', 'pii'), 'keep'),
        (('execution', 'stream', 'enabled'), True),
        (('marts',), ['ordered_funnel']),
        (('session', 'gap_minutes'), True),
        (('slack', 'llm_dimension_allowlist'), ['unmapped']),
    ]:
        bad = copy.deepcopy(checked)
        node = bad
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value
        with pytest.raises(ContractError, match='\\.'.join(path)):
            validate_contract(bad)
    for key in checked:
        bad = copy.deepcopy(checked)
        del bad[key]
        with pytest.raises(ContractError, match=key):
            validate_contract(bad)
    for key in ['event_time', 'action', 'object_id']:
        bad = copy.deepcopy(checked)
        del bad['fields'][key]
        with pytest.raises(ContractError, match=f'fields.{key}'):
            validate_contract(bad)
    optional = copy.deepcopy(checked)
    optional['marts'].append('session_summary')
    assert validate_contract(optional) == optional
    optional['session'] = {'mode': 'none'}
    with pytest.raises(ContractError, match='marts'):
        validate_contract(optional)
    kept = copy.deepcopy(checked)
    kept['fields']['actor_id']['pii'] = 'keep'
    kept['slack']['llm_dimension_allowlist'] = ['actor_id']
    with pytest.raises(ContractError, match='slack.llm_dimension_allowlist'):
        validate_contract(kept)


@pytest.mark.parametrize('compressed', [False, True])
def test_reader_identity_preservation_counts_and_utc(tmp_path, compressed):
    raw = (line() + 'invalid fixture\n' + line('02/Jul/1995:00:00:00', 'GET /older', '0').rstrip('\n')).encode('latin-1')
    path = tmp_path / ('fixture.gz' if compressed else 'fixture.log')
    path.write_bytes(gzip.compress(raw, mtime=0) if compressed else raw)
    file_sha = sha256(path.read_bytes()).hexdigest()
    assert source_sha256(path) == file_sha
    first = list(iter_request_records(path, contract()))
    assert [r['event_id'] for r in first] == [r['event_id'] for r in iter_request_records(path, contract())]
    assert [r['event_id'] for r in first] == [source_event_id(file_sha, i) for i in range(1, 4)]
    assert sum(r['accepted'] for r in first) == 2
    assert sum(not r['accepted'] for r in first) == 1
    assert len(first) == 3
    assert first[1]['bronze'] is first[1]['common'] is None
    assert first[0]['bronze']['raw_line'] == line()
    common = first[0]['common']
    assert set(common) == {'source_id', 'event_id', 'event_ts_utc', 'event_date', 'actor_id',
                           'session_key', 'action', 'object_id', 'amount', 'quantity',
                           'attributes', 'quality_flags', 'data_origin'}
    assert common['event_ts_utc'] == datetime(1995, 7, 2, 3, 59, 59, tzinfo=timezone.utc)
    assert common['event_date'] == common['event_ts_utc'].date()
    assert common['actor_id'] == sha256(b'synthetic.invalid').hexdigest()
    assert 'synthetic.invalid' not in repr(common)
    assert common['attributes'] == {'method': 'GET', 'protocol': 'HTTP/1.0', 'bytes': '-'}
    assert common['quality_flags'] == ['bytes_missing']
    assert common['amount'] is common['quantity'] is common['session_key'] is None
    assert common['action'] == '200' and common['data_origin'] == 'real'
    assert first[2]['common']['attributes']['protocol'] is None
    assert not first[2]['bronze']['raw_line'].endswith('\n')
    boundary = datetime(1995, 7, 2, 4, tzinfo=timezone.utc)
    bounded = list(iter_request_records(path, contract(), utc_start=boundary, utc_end=boundary + timedelta(seconds=1)))
    assert bounded[0]['reason'] == 'out_of_range_time'
    assert bounded[2]['accepted']
    assert not list(iter_request_records(path, contract(), utc_end=boundary))[2]['accepted']


def test_reader_quality_and_global_crc_failure(tmp_path):
    path = tmp_path / 'fixture.gz'
    raw = (line(status='999') + line(time='32/Jul/1995:00:00:00') +
           line().replace('-0400', '+0000') + line(request='GET ') + line()).encode('latin-1')
    path.write_bytes(gzip.compress(raw, mtime=0))
    rows = list(iter_request_records(path, contract()))
    assert [r['reason'] for r in rows[:4]] == ['disallowed_value', 'unparsable_time', 'unparsable_time', 'missing_required']
    damaged = bytearray(path.read_bytes())
    damaged[-8] ^= 1
    path.write_bytes(damaged)
    with pytest.raises((OSError, EOFError)) as error:
        list(iter_request_records(path, contract()))
    assert 'synthetic.invalid' not in str(error.value)


@pytest.mark.parametrize('damage', ['truncated', 'trailing'])
def test_reader_eof_and_trailing_failure(tmp_path, damage):
    path = tmp_path / 'fixture.gz'
    raw = gzip.compress(line().encode('latin-1'), mtime=0)
    path.write_bytes(raw[:-4] if damage == 'truncated' else raw + b'invalid fixture trailer')
    with pytest.raises(OSError, match='전체 실행 실패'):
        list(iter_request_records(path, contract()))


def test_reader_latin1_hash_and_lazy_rows(tmp_path, monkeypatch):
    from generalization import request_reader
    path = tmp_path / 'fixture.log'
    path.write_bytes((line().replace('synthetic.invalid', 'synthétique.invalid') + line()).encode('latin-1'))
    original = request_reader._record
    def one_record(raw, number, *args):
        if number > 1:
            raise AssertionError('전체 행을 미리 변환했습니다')
        return original(raw, number, *args)
    monkeypatch.setattr(request_reader, '_record', one_record)
    rows = iter_request_records(path, contract())
    first = next(rows)
    assert first['common']['actor_id'] == sha256('synthétique.invalid'.encode('latin-1')).hexdigest()
    assert 'synthétique.invalid' not in repr(first['common'])
    rows.close()


def test_sessions_gap_order_and_bounded_iteration():
    base = datetime(1995, 7, 2, tzinfo=timezone.utc)
    rows = [dict(actor_id='a' * 64, event_ts_utc=base + timedelta(minutes=m), event_id=f'{i:064x}',
                 session_key=None) for i, m in enumerate([0, 29, 59, 90], 1)]
    result = list(assign_inactivity_sessions(iter(rows), contract()))
    assert result[0]['session_key'] == result[1]['session_key']
    assert len({r['session_key'] for r in result}) == 3
    assert result[0]['session_key'] == sha256(('nasa_http:' + 'a' * 64 + ':' + rows[0]['event_id']).encode()).hexdigest()
    assert rows[0]['session_key'] is None
    other_actor = dict(rows[-1], actor_id='b' * 64)
    assert list(assign_inactivity_sessions([rows[-1], other_actor], contract()))[0]['session_key'] != list(assign_inactivity_sessions([other_actor], contract()))[0]['session_key']
    with pytest.raises(ValueError):
        list(assign_inactivity_sessions(iter(reversed(rows)), contract()))
    tie = [dict(rows[0], event_id='2' * 64), dict(rows[0], event_id='1' * 64)]
    with pytest.raises(ValueError):
        list(assign_inactivity_sessions(iter(tie), contract()))
    def bounded():
        yield rows[0]
        raise AssertionError('전체 입력을 미리 읽었습니다')
    assert next(assign_inactivity_sessions(bounded(), contract()))['session_key']
