"""Only the retained G0 callback seams; no real lake files or SQL sessions."""
from contextlib import contextmanager, nullcontext
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from generalization import demo_rees46 as demo


@pytest.mark.parametrize('replace', [False, True])
def test_rees46_binds_retained_context_and_exact_comparison(tmp_path, monkeypatch, replace):
    # Data includes high precision and duplicates so set/float comparison cannot pass.
    original = ['{"count":123456789012345678901234567890.12300}', '{"count":1}', '{"count":1}']
    substitute = ['{"count":123456789012345678901234567890.124}', *original[1:]]
    protected = [['marts', 'mart_daily_kpi', 71, 'r']]
    path = tmp_path / 'retained-g0.json'
    body = json.dumps({'registered_relations': protected, 'baseline': {
        mart: {'rows': original} for mart in demo.MARTS}}).encode()
    path.write_bytes(body)
    monkeypatch.setattr(demo, '_CAPTURE_SHA', sha256(body).hexdigest())
    backend = object()
    source, mart_schema = 't2_' + 'a'*32 + '_src', 't2_' + 'a'*32 + '_mart'
    trace = []

    @contextmanager
    def bronze(obj, reader, sha, *, verify):
        assert obj is backend and reader == 'demo-reader' and sha == demo.SOURCE_FILE_ID and verify is False
        outputs = [SimpleNamespace(partition='event_date=' + str(day), rows=n, dataset='bronze_real')
                   for day, n in demo.DAYS]
        yield SimpleNamespace(run=SimpleNamespace(run_id='stage1-oct-full-001', outputs=outputs))

    class Cursor:
        def execute(self, statement, params=None):
            text = statement if isinstance(statement, str) else statement.as_string()
            trace.append((text, params))
            if text == demo._REGISTERED:
                self.rows = protected
            elif text.startswith('SELECT to_jsonb'):
                assert params == (demo.START, demo.END)
                rows = substitute if replace and f'"{mart_schema}"' in text else list(reversed(original))
                self.rows = [(r,) for r in rows]
            else:
                assert f'"{source}".' in text and not text.startswith(('DROP', 'ALTER', 'GRANT'))

        def fetchall(self):
            return self.rows

    monkeypatch.setattr(demo, 'reading_bronze_snapshot', bronze)
    reference = demo.Rees46Reference(backend, path)
    connection = SimpleNamespace(cursor=lambda: nullcontext(Cursor()))
    assert reference.prepare(connection=connection, source_schema=source, reader_id='demo-reader')
    assert sum(q.startswith('CREATE VIEW ') for q, _ in trace) == len(demo.OWNED_INPUTS)
    assert sum(q.startswith('CREATE INDEX ') for q, _ in trace) == len(demo.DAYS)
    args = dict(read_connection=lambda: nullcontext(connection), candidate_schema=mart_schema, marts=demo.MARTS)
    if replace:
        with pytest.raises(ValueError, match='full-row comparison'):
            reference.compare(**args)
    else:
        assert reference.compare(**args)
    with pytest.raises(ValueError, match='owned schema'):
        reference.prepare(connection=connection, source_schema='marts', reader_id='demo-reader')
