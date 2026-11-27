"""Synthetic NASA demo selection preserves raw identity and quality semantics."""
from copy import deepcopy
from datetime import date, datetime, timezone
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
import pyarrow.parquet as pq
import pytest

from generalization.request_pipeline import prepare_request_run

WINDOW = (date(1995, 7, 1), date(1995, 7, 8))
CONTRACT = {
    'contract_version': 1, 'source_id': 'nasa_http', 'log_type': 'request',
    'description': 'Synthetic NASA requests',
    'license': {'name': 'synthetic', 'attribution': 'synthetic', 'usage_note': 'test'},
    'input': {'files': ['synthetic.gz'], 'format': {'type': 'text_regex', 'pattern': 'common_log'},
              'encoding': 'latin-1', 'timezone': '-04:00'},
    'fields': {'event_time': {'from': 'timestamp', 'format': '%d/%b/%Y:%H:%M:%S %z'},
               'actor_id': {'from': 'host', 'pii': 'hash'}, 'action': {'from': 'status'},
               'object_id': {'from': 'request_path'}, 'attributes': ['method', 'protocol', 'bytes']},
    'identity': {'event_id': 'file_record'},
    'quality': {'required': ['event_time', 'object_id'], 'allowed': {'action': '^[1-5][0-9]{2}$'},
                'quarantine_on': ['missing_required', 'unparsable_time', 'out_of_range_time', 'disallowed_value'],
                'flag_on': [{'name': 'bytes_missing', 'when': "bytes == '-'"}],
                'block_if_quarantine_ratio_over': 0.01},
    'session': {'mode': 'inactivity', 'key': ['actor_id'], 'gap_minutes': 30},
    'execution': {'batch': {'enabled': True, 'partition': 'day'}, 'stream': {'enabled': False}},
    'marts': ['daily_activity', 'top_objects', 'action_ratio'],
    'slack': {'llm_dimension_allowlist': ['action']},
}


class StagingOnly:
    """A private synthetic staging sink; publication is always an error."""
    def __init__(self, root):
        self.root = root
        self.calls = 0

    def staging_dir(self, dataset, partition, run_id, *, exclusive):
        self.calls += 1
        path = self.root / run_id
        path.mkdir(parents=True, exist_ok=not exclusive)
        return path

    def publish(self, *args, **kwargs):
        pytest.fail('Preparation must never publish')


def line(timestamp='01/Jul/1995:00:00:00', status='200'):
    return f'synthetic.invalid - - [{timestamp} -0400] "GET /synthetic HTTP/1.0" {status} -\n'


def source_file(tmp_path, lines):
    source = tmp_path / 'synthetic.gz'
    source.write_bytes(gzip.compress(''.join(lines).encode('latin-1'), mtime=0))
    return source


def prepare(tmp_path, source, run_id='demo', **kwargs):
    return prepare_request_run(StagingOnly(tmp_path / 'staging'), source, deepcopy(CONTRACT), run_id,
                               scratch=tmp_path / ('scratch-' + run_id), **kwargs)


def rows(result, name):
    # Read files individually to avoid inferring partition columns from paths.
    return pq.ParquetFile(Path(result['staging_dir']) / name / 'records.parquet').read().to_pylist()


def test_gzip_utc_boundaries_identity_and_exclusion(tmp_path):
    source = source_file(tmp_path, [
        line('30/Jun/1995:19:59:59'),  # UTC just before start
        line('30/Jun/1995:20:00:00'),  # UTC inclusive start
        line('07/Jul/1995:19:59:59'),  # UTC just before end
        line('07/Jul/1995:20:00:00'),  # UTC exclusive end
    ])
    before = source.read_bytes()
    default = prepare(tmp_path, source, 'default')
    demo = prepare(tmp_path, source, demo_window=WINDOW)
    default_rows = rows(default, 'bronze')
    demo_rows = rows(demo, 'bronze')
    assert demo_rows == default_rows[1:3]
    assert [row['source_record_no'] for row in demo_rows] == [2, 3]
    assert {row['event_date'] for row in demo_rows} == {date(1995, 7, 1), date(1995, 7, 7)}
    assert rows(demo, 'quarantine') == []
    assert (demo['source_records'], demo['bronze_rows'], demo['silver_rows']) == (2, 2, 2)
    assert demo['scanned_source_records'] == 4 and demo['excluded_rows'] == 2
    assert demo['source_count_equal_bronze_plus_quarantine'] is True
    assert demo['source_file_id'] == default['source_file_id'] == sha256(before).hexdigest()
    assert source.read_bytes() == before
    assert json.loads((Path(demo['staging_dir']) / 'input-summary.json').read_text()) == demo
    assert 'demo_window' not in default and 'excluded_rows' not in default
    assert 'scanned_source_records' not in default
    assert default['source_records'] == 4


@pytest.mark.parametrize('bad', ['malformed synthetic\n', line('30/Jun/1995:19:00:00', '999'),
                                  line('32/Jul/1995:00:00:00')])
def test_genuine_errors_not_excluded_or_diluted(tmp_path, bad):
    # Hundreds of excluded normals must not dilute 1 / 100 selected errors.
    source = source_file(tmp_path, [line('09/Jul/1995:00:00:00')] * 300 + [line()] * 99 + [bad])
    result = prepare(tmp_path, source, demo_window=WINDOW)
    assert (result['source_records'], result['quarantine_rows']) == (100, 1)
    assert result['excluded_rows'] == 300
    assert rows(result, 'quarantine')[0]['source_record_no'] == 400
    source = source_file(tmp_path, [line('09/Jul/1995:00:00:00')] * 300 + [line()] * 98 + [bad])
    with pytest.raises(ValueError, match='quality:'):
        prepare(tmp_path, source, 'blocked', demo_window=WINDOW)


@pytest.mark.parametrize('demo', [False, True])
def test_existing_utc_bounds_remain_quality_errors(tmp_path, demo):
    source = source_file(tmp_path, [line()] * 98 + [line('02/Jul/1995:00:00:00')])
    with pytest.raises(ValueError, match='quality:'):
        prepare(tmp_path, source, utc_end=datetime(1995, 7, 2, tzinfo=timezone.utc),
                **({'demo_window': WINDOW} if demo else {}))


@pytest.mark.parametrize('damage', ['truncated', 'crc'])
def test_excluded_gzip_tail_must_reach_valid_eof(tmp_path, damage):
    source = source_file(tmp_path, [line()] + [line('09/Jul/1995:00:00:00')] * 100)
    data = bytearray(source.read_bytes())
    if damage == 'truncated':
        del data[-4:]
    else:
        data[-8] ^= 1
    source.write_bytes(data)
    with pytest.raises(OSError, match='gzip'):
        prepare(tmp_path, source, demo_window=WINDOW)
    assert not (tmp_path / 'staging/demo/input-summary.json').exists()


@pytest.mark.parametrize('window', [[], (date(1995, 7, 1),), ('1995-07-01', '1995-07-08'),
                                    (datetime(1995, 7, 1), date(1995, 7, 8)),
                                    (WINDOW[1], WINDOW[0]), (WINDOW[0], WINDOW[0])])
def test_window_validation_precedes_input_or_staging(tmp_path, window):
    backend = StagingOnly(tmp_path / 'staging')
    with pytest.raises(ValueError, match='demo_window'):
        prepare_request_run(backend, tmp_path / 'absent.gz', deepcopy(CONTRACT), 'invalid',
                            scratch=tmp_path / 'scratch', demo_window=window)
    assert backend.calls == 0
    assert not (tmp_path / 'scratch').exists()


def test_demo_is_nasa_only_and_empty_selection_is_rejected(tmp_path):
    contract = deepcopy(CONTRACT)
    contract['source_id'] = 'other_http'
    backend = StagingOnly(tmp_path / 'staging')
    with pytest.raises(ValueError, match='demo_window'):
        prepare_request_run(backend, tmp_path / 'absent.gz', contract, 'other',
                            scratch=tmp_path / 'scratch', demo_window=WINDOW)
    assert backend.calls == 0
    source = source_file(tmp_path, [line('09/Jul/1995:00:00:00')])
    with pytest.raises(ValueError, match='quality:'):
        prepare(tmp_path, source, demo_window=WINDOW)
