"""Tiny synthetic-only fixtures; no DB, SDK, source copying or live APIs."""
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import subprocess

import pytest
from generalization import demo_render_bridge as bridge


QUERY = {'source_id': 'synthetic', 'metric': 'net_amount', 'grain': 'day',
         'from': '2009-12-01', 'to': '2009-12-01', 'dimension_filters': {}}
EXACT = Decimal('123456789.12345678901234567890')


class Service:
    def __init__(self):
        self.calls = 0
        self.catalog = {'private': 'DO_NOT_SEND', 'sources': {'synthetic': {
            'date_from': '2009-12-01', 'date_to': '2009-12-01', 'contract_version': 1,
            'schema': 'DO_NOT_SEND', 'dimension_values': {}, 'metrics': {'net_amount': {
                'label': 'Net amount', 'description': 'Synthetic only', 'unit': 'GBP',
                'version': '1', 'grains': ['day'], 'dimensions': [], 'sql': 'DO_NOT_SEND'}}}}}
        self.result = {'query': deepcopy(QUERY), 'rows': [{'event_date': '2009-12-01', 'value': EXACT}],
                       'query_hash': 'a'*64, 'data_origin': 'local', 'contract_version': 1,
                       'data_from': '2009-12-01', 'data_to': '2009-12-01', 'private': 'DO_NOT_SEND'}

    def validate(self, query):
        assert query == QUERY
        return deepcopy(query)

    def run(self, query):
        assert query == QUERY
        self.calls += 1
        return deepcopy(self.result)


def test_projection_and_decimal_are_exact():
    service = Service()
    packet = bridge._payload(service, QUERY)
    wire = json.dumps(packet)
    assert 'DO_NOT_SEND' not in wire
    assert packet['result']['rows'][0]['value'] == ['decimal', str(EXACT)]
    assert service.calls == 1


@pytest.mark.parametrize('bad', [1.25, float('nan'), Decimal('Infinity'), True])
def test_reject_unsupported_numbers(bad):
    service = Service()
    service.result['rows'][0]['value'] = bad
    with pytest.raises(ValueError):
        bridge._payload(service, QUERY)
    assert service.calls == 1


def test_source_pin_failure_precedes_query(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, 'MODULE_SHA256', {})
    service = Service()
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 0
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('change', ['remote', 'query', 'hash', 'row_limit'])
def test_bad_result_fails_closed(tmp_path, monkeypatch, change):
    monkeypatch.setattr(bridge, '_pins', lambda: None)
    service = Service()
    if change == 'remote':
        service.result['data_origin'] = 'remote'
    elif change == 'query':
        service.result['query']['metric'] = 'different'
    elif change == 'hash':
        service.result['query_hash'] = 'SQL PRIVATE'
    else:
        service.result['rows'] *= 1001
    monkeypatch.setattr(bridge, '_exchange', lambda *args: pytest.fail('child must not start'))
    with pytest.raises(bridge.RenderBridgeError, match='no retry'):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 1


def test_child_failure_redacted_and_no_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, '_pins', lambda: None)
    calls = []
    def fail(*args):
        calls.append(1)
        raise RuntimeError('PRIVATE DATABASE PASSWORD')
    monkeypatch.setattr(bridge, '_exchange', fail)
    service = Service()
    with pytest.raises(bridge.RenderBridgeError) as exc:
        bridge.render_local(service, QUERY, tmp_path)
    assert 'PRIVATE' not in str(exc.value)
    assert len(calls) == service.calls == 1
    assert list(tmp_path.iterdir()) == []


def test_actual_png_exact_summary_clean_environment(tmp_path, monkeypatch):
    # This integration requires the independently verified existing G3 installation.
    # No local-computed substitute pins and no copied source are accepted.
    bridge._pins()
    original = subprocess.Popen
    launches = []
    monkeypatch.setenv('DATABASE_URL', 'DO_NOT_INHERIT')
    monkeypatch.setenv('SLACK_BOT_TOKEN', 'DO_NOT_INHERIT')
    def launch(*args, **kwargs):
        launches.append((args, kwargs))
        assert set(kwargs['env']) == {'LANG', 'MPLCONFIGDIR'}
        assert kwargs['close_fds'] is True
        assert args[0][:4] == [str(bridge.G3_PYTHON), '-I', '-B', '-S']
        return original(*args, **kwargs)
    monkeypatch.setattr(subprocess, 'Popen', launch)
    service = Service()
    # Exercise the real DB-service wrapper against the real bridge protocol.
    from generalization.demo_db import _Service
    result = bridge.render_local(_Service(service, QUERY['source_id'], lambda: True), QUERY, tmp_path)
    assert service.calls == len(launches) == 1
    assert str(EXACT) in result['summary']
    png = Path(result['png_path'])
    assert png.parent == tmp_path
    assert png.read_bytes().startswith(b'\x89PNG\r\n\x1a\n')
    assert png.stat().st_size > 1000
    assert list(tmp_path.iterdir()) == [png]


def test_deadline_kills_child(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, '_CHILD', 'while True: pass')
    monkeypatch.setattr(bridge, 'DEADLINE_SECONDS', 0.15)
    with pytest.raises(TimeoutError):
        bridge._exchange(b'{}', tmp_path)


def test_output_flood_is_bounded(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, '_CHILD', 'import sys; sys.stdout.write("x"*1000000); sys.stdout.flush()')
    monkeypatch.setattr(bridge, 'MAX_OUTPUT', 1024)
    with pytest.raises(ValueError, match='output limit'):
        bridge._exchange(b'{}', tmp_path)


def test_child_audit_guard_blocks_network_and_db_import(tmp_path, monkeypatch):
    # Exercise the actual guard prefix without executing snapshot modules.
    prefix = bridge._CHILD.split("# -S skips site startup")[0]
    probe = prefix + """
import socket
for operation in (socket.socket, lambda: __import__('psycopg'), lambda: os.system('true')):
    try:
        operation()
    except (RuntimeError, PermissionError):
        pass
    else:
        raise AssertionError('offline guard bypassed')
sys.stdout.write('guarded')
"""
    monkeypatch.setattr(bridge, '_CHILD', probe)
    assert bridge._exchange(b'{}', tmp_path) == b'guarded'


def test_input_limit_prevents_child(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, '_pins', lambda: None)
    monkeypatch.setattr(bridge, 'MAX_INPUT', 10)
    monkeypatch.setattr(bridge, '_exchange', lambda *args: pytest.fail('oversize child launch'))
    service = Service()
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 1


@pytest.mark.parametrize('reply', [b'not json', b'{}', b'{"kind":"error"}'])
def test_malformed_response_leaves_no_png(tmp_path, monkeypatch, reply):
    monkeypatch.setattr(bridge, '_pins', lambda: None)
    monkeypatch.setattr(bridge, '_exchange', lambda *args: reply)
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(Service(), QUERY, tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_interpreter_drift_rejected_before_service(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, 'MODULE_SHA256', {'slack_menu': '0'*64, 'slack_chart': '0'*64})
    monkeypatch.setattr(bridge, 'PYTHON_SHA256', '0'*64)
    service = Service()
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 0


def test_module_drift_rejected_before_service(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, 'MODULE_SHA256', {'slack_menu': '0'*64, 'slack_chart': '0'*64})
    service = Service()
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 0


def test_existing_png_refused_before_query(tmp_path):
    image = tmp_path / 'g3-local.png'
    image.write_bytes(b'owned prior evidence')
    service = Service()
    with pytest.raises(bridge.RenderBridgeError):
        bridge.render_local(service, QUERY, tmp_path)
    assert service.calls == 0
    assert image.read_bytes() == b'owned prior evidence'
