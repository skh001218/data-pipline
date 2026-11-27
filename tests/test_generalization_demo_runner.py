"""Run actual gzip/XLSX preparation; double only the downstream consumer."""
from hashlib import sha256

import pytest

import test_generalization_demo_nasa as nasa
import test_generalization_demo_retail as retail
from generalization.demo_runner import run_demo_source
from generalization.request_pipeline import DATASET


@pytest.mark.parametrize('source_id,empty', [
    ('nasa_http', False), ('nasa_http', True),
    ('online_retail_ii', False), ('online_retail_ii', True),
])
def test_fixed_demo_window_blocks_downstream_on_empty(tmp_path, source_id, empty):
    # Keep originals and the sentinel outside the fresh output; the callback stands for COPY/dbt/publish.
    if source_id == 'nasa_http':
        timestamps = ['01/Jul/1995:00:00:00', '07/Jul/1995:19:59:59', '07/Jul/1995:20:00:00']
        raw = nasa.source_file(tmp_path, [nasa.line(x) for x in (timestamps[-1:] if empty else timestamps)])
        contract = nasa.CONTRACT.copy()
        days = {'1995-07-01': 1, '1995-07-07': 1}
    else:
        raw = retail._workbook(tmp_path / 'synthetic.xlsx')
        contract = retail._contract()
        days = {'2009-12-01': 1, '2009-12-07': 1}
    digest = sha256(raw.read_bytes()).hexdigest()
    sentinel = tmp_path / 'existing-publication'
    sentinel.write_bytes(b'previous')
    calls = []
    dest = tmp_path / 'demo-owned'

    def downstream(backend, inputs):
        assert backend.root == dest / 'lake'
        assert backend.manifest(DATASET, 'source_id=' + source_id) is None
        calls.append(inputs)
        return 'downstream-called'

    # Select an empty Retail window on the same unmodified two-sheet workbook.
    opts = {'utc_start': '2009-12-02', 'utc_end': '2009-12-03'} if empty and source_id == 'online_retail_ii' else {}
    call = dict(source_id=source_id, source_path=raw, contract=contract, expected_sha256=digest,
                output_root=dest, run_id='g13-synthetic', downstream=downstream, **opts)
    if empty:
        reason = '빈 입력' if source_id == 'nasa_http' else 'empty silver staging'
        with pytest.raises(ValueError, match=reason):
            run_demo_source(**call)
        assert calls == []
    else:
        assert run_demo_source(**call) == 'downstream-called'
        assert len(calls) == 1 and calls[0]['event_date_rows'] == days
        assert calls[0]['source_file_id'] == digest
        # Refusing a reused output must not rerun preparation or publication.
        with pytest.raises(FileExistsError):
            run_demo_source(**call)
        assert len(calls) == 1
    assert sha256(raw.read_bytes()).hexdigest() == digest
    assert sentinel.read_bytes() == b'previous'
