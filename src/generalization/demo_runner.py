"""Explicit G-13 source preparation entrypoint, never a production runner default."""
from datetime import date, datetime, timezone
from pathlib import Path
import re

from lake_io import DatasetPolicy, LocalBackend

from .request_pipeline import prepare_request_run
from .transaction_pipeline import prepare_transaction_run


_WINDOWS = {
    'nasa_http': (date(1995, 7, 1), date(1995, 7, 8)),
    'online_retail_ii': (date(2009, 12, 1), date(2009, 12, 8)),
}


def run_demo_source(*, source_id, source_path, contract, expected_sha256,
                    output_root, run_id, downstream, utc_start=None, utc_end=None):
    """Prepare one source in a fresh lake and call the downstream stage only if nonempty.

    The orchestrator supplies an already authorized downstream function; this
    entrypoint never opens a database or publishes by itself. Any later publication
    must retain the existing full dbt-test gate and partition lock.
    """
    if source_id not in _WINDOWS or contract.get('source_id') != source_id:
        raise ValueError('demo: source and contract must match an allowed source')
    if not isinstance(expected_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', expected_sha256):
        raise ValueError('demo: expected full-source SHA-256')
    if not callable(downstream):
        raise TypeError('demo: missing downstream function')
    first, last = _WINDOWS[source_id]
    window = first, last
    if utc_start is not None or utc_end is not None:
        # A shorter run is explicit and can never silently widen the agreed window.
        if not all(isinstance(v, str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}', v)
                   for v in (utc_start, utc_end)):
            raise ValueError('demo: explicit UTC start and exclusive end required')
        window = date.fromisoformat(utc_start), date.fromisoformat(utc_end)
        if not first <= window[0] < window[1] <= last:
            raise ValueError('demo: UTC window outside the approved representative dates')

    # Resolve only the parent, so a pre-existing output symlink cannot be adopted.
    root = Path(output_root)
    if not root.is_absolute() or root.name in ('', '..'):
        raise ValueError('demo: a new absolute output path is required')
    root = root.parent.resolve(strict=True) / root.name
    if root.is_relative_to('/mnt'):
        raise ValueError('demo: output requires the WSL filesystem')
    root.mkdir(mode=0o700, exist_ok=False)
    backend = LocalBackend(root / 'lake', policy=DatasetPolicy(mode='real'))
    options = dict(expected_sha256=expected_sha256, demo_window=window)
    if source_id == 'nasa_http':
        # Keep the original July log quality bounds separate from demo selection.
        inputs = prepare_request_run(backend, source_path, contract, run_id,
                                     scratch=root / 'sort',
                                     utc_start=datetime(1995, 7, 1, 4, tzinfo=timezone.utc),
                                     utc_end=datetime(1995, 8, 1, 4, tzinfo=timezone.utc),
                                     **options)
    else:
        inputs = prepare_transaction_run(backend, source_path, contract, run_id, **options)

    # The existing readers return their sealed staging summary only after EOF and
    # writer closure. A completed summary with zero rows must not reach COPY/dbt/publish.
    rows = inputs['silver_rows']
    days = inputs['event_date_rows']
    if type(rows) is not int or rows <= 0 or not days:
        raise ValueError('demo: empty silver staging')
    if (inputs['run_id'] != run_id or inputs['source_id'] != source_id
            or inputs['source_file_id'] != expected_sha256
            or inputs['demo_window'] != [d.isoformat() for d in window]
            or rows != inputs['bronze_rows'] or rows != sum(days.values())
            or any(type(n) is not int or n <= 0 or not window[0] <= date.fromisoformat(day) < window[1]
                   for day, n in days.items())):
        raise ValueError('demo: staging identity, dates or counts mismatch')
    return downstream(backend, inputs)
