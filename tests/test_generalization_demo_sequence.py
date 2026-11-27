"""Check the connected sequence without a live database or Slack."""
from contextlib import contextmanager

from hashlib import sha256
import json

import pytest

from generalization import demo_sequence as sequence
import test_generalization_demo_nasa as nasa
import test_generalization_demo_retail as retail


@pytest.mark.parametrize('failure', [None, 'dbt', 'cleanup'])
def test_sequence_records_local_results_and_closes_before_next_source(tmp_path, monkeypatch, failure):
    # Actual gzip/XLSX stages, fake retained PG/dbt/partition lock and local chart adapter.
    n = nasa.source_file(tmp_path, [nasa.line(), nasa.line('08/Jul/1995:00:00:00')])
    x = retail._workbook(tmp_path / 'synthetic.xlsx')
    inputs = {sid: sequence.DemoInput(p, c, sha256(p.read_bytes()).hexdigest())
              for sid, p, c in [('nasa_http', n, nasa.CONTRACT), ('online_retail_ii', x, retail._contract())]}
    trace = []
    sentinel = tmp_path / 'old-publication'
    sentinel.write_text('keep')

    @contextmanager
    def open_marts(*, source_id, output, backend, staged):
        trace.append((source_id, 'open'))
        if source_id == 'rees46':
            assert backend is staged is None
        else:
            assert staged['silver_rows'] > 0 and backend.root == output / 'lake'

        @contextmanager
        def lock():
            trace.append((source_id, 'lock'))
            yield object()

        try:
            nodes = [{'unique_id': 'test.exact', 'status': 'fail' if failure == 'dbt' and source_id == 'nasa_http' else 'pass'}]
            yield sequence.DemoMarts(nodes, ('test.exact',), lock, object())
        finally:
            trace.append((source_id, 'closed'))
            if failure == 'cleanup' and source_id == 'nasa_http':
                raise ValueError('demo cleanup unconfirmed')

    def lake_publish(self, dataset, partition, run_id, *, lock, _hooks):
        trace.append((partition.split('=')[1], 'publish'))
        assert self.root.is_relative_to(tmp_path / 'new-demo')

    monkeypatch.setattr('lake_io.LocalBackend.publish', lake_publish)

    def render(service, query, output):
        trace.append((query['source_id'], 'render'))
        png = output / 'chart.png'
        png.write_bytes(b'\x89PNG\r\n\x1a\nfixture-adapter')
        return {'png_path': png, 'summary': query['from'] + '~' + query['to']}

    args = dict(output_root=tmp_path / 'new-demo', run_id='g13-fixture', inputs=inputs,
                open_marts=open_marts, render_local=render)
    if failure:
        with pytest.raises(ValueError, match=failure):
            sequence.run_local_demo(**args)
    else:
        sequence.run_local_demo(**args)
    assert sentinel.read_text() == 'keep'
    journal = [json.loads(s) for s in (args['output_root'] / 'timing.jsonl').read_text().splitlines()]
    assert journal[0]['event'] == 'start'
    t = [j['elapsed_ns'] for j in journal]
    assert t == sorted(t)
    assert all(j['slack_wait_ns'] == 0 for j in journal)
    if failure:
        assert journal[-1]['event'] == 'failed' and journal[-1]['source_id'] == 'nasa_http'
        assert (('nasa_http', 'publish') in trace) == (failure == 'cleanup')
        assert ('nasa_http', 'closed') == trace[-1]
        assert not (args['output_root'] / 'online_retail_ii').exists()
    else:
        assert [entry for entry in trace if entry[1] in ('open', 'closed')] == [
            (sid, step) for sid in ('rees46', 'nasa_http', 'online_retail_ii') for step in ('open', 'closed')]
        assert journal[-1]['event'] == 'complete'
        assert [('nasa_http', 'publish'), ('online_retail_ii', 'publish')] == [e for e in trace if e[1] == 'publish']
        assert [j['source_id'] for j in journal if j['event'] == 'local_result'] == ['rees46', 'nasa_http', 'online_retail_ii']
        with pytest.raises(FileExistsError):
            sequence.run_local_demo(**args)
