"""Verify YAML overlap on the existing confirmed incremental file path."""
from contextlib import contextmanager
from dataclasses import asdict
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from generalization import incremental_raw_confirmation as storage
from generalization.incremental_overlap import EventRow
from generalization.incremental_raw_confirmation import LocalIncrementalRunReport, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml
from generalization.source_v2.local_capture_status import last_confirmed_capture_position_from_yaml
from lake_io.raw_reader import RawIntegrityError, open_raw_container


@contextmanager
def refuse_checkpoint_replace(root):
    # Leave lake_io replacements intact; inject failure only at this store's pointer.
    replace = storage.os.replace
    attempts = []
    pointer = root / 'checkpoint.json'

    def refuse(source, target):
        if target == pointer:
            attempts.append(target)
            raise OSError('synthetic pointer write failure')
        return replace(source, target)

    with patch.object(storage.os, 'replace', side_effect=refuse):
        yield attempts


def test_yaml_overlap_changes_only_late_rows_and_rejects_before_consumption(tmp_path):
    # Read the real §18.5 declaration; vary only its overlap for the two valid runs.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    canonical = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    short = canonical.replace(b'overlap_minutes: 15', b'overlap_minutes: 5', 1)
    minute = 60_000_000
    initial, cut = 30 * minute, 40 * minute
    repeated = {'event_id': 'seen', 'created_at': 25 * minute, 'due_us': 80 * minute, 'data_origin': 'replay'}
    late = dict(repeated, event_id='late', created_at=15 * minute, due_us=36 * minute)
    new = dict(repeated, event_id='new', created_at=cut)
    future = dict(repeated, event_id='future', created_at=cut + 1)
    # Exercise the inclusive lower edges (25/15 min) and the inclusive upper edge (cut).
    visible = (repeated, late, new, new, future)

    def open_start(root):
        capture = SyntheticIncrementalCapture(root, watermark_us=initial)
        # Seed with validated YAML; a legacy seed must remain unattributed.
        receipt = confirm_incremental_from_yaml(capture, short, table='app_events',
                                               visible=[repeated], cut_us=initial)
        return SyntheticIncrementalCapture.reopen(root), receipt

    def confirmed_bytes(capture, receipt):
        with open_raw_container(capture.backend, *receipt) as raw:
            return raw.read()

    results, starts = [], []
    for mode, raw in (('short', short), ('long', canonical)):
        root = tmp_path / mode
        capture, start = open_start(root)
        pointer = root / 'checkpoint.json'
        starts.append((pointer.read_bytes(), confirmed_bytes(capture, start)))
        reports = []

        def record(report: LocalIncrementalRunReport):
            # A success report must not be observable until the new pointer can be reopened.
            assert SyntheticIncrementalCapture.reopen(root).watermark_us == cut
            reports.append((report.read_rows, report.confirmed_rows, report.duplicate_rows,
                            report.window_start_us, report.window_end_us))

        receipt = confirm_incremental_from_yaml(
            capture, raw, table='app_events', visible=iter(visible), cut_us=cut, report=record,
        )
        assert reports == ([(3, 1, 2, 25 * minute, cut)] if mode == 'short'
                           else [(4, 2, 2, 15 * minute, cut)])
        assert type(receipt) is tuple and len(receipt) == 2
        capture = SyntheticIncrementalCapture.reopen(root)
        assert capture.watermark_us == cut
        # Position-only lookup must not write or expose the selected raw file or rows.
        with patch.object(storage, '_write_checkpoint') as write, patch.object(storage.LocalBackend, 'ingest_raw') as ingest:
            status = last_confirmed_capture_position_from_yaml(root, raw, table='app_events')
            write.assert_not_called()
            ingest.assert_not_called()
        assert asdict(status) == dict(source_id='shop_demo', table='app_events', capture='incremental',
                                      position=cut, position_unit='utc_epoch_microseconds')
        batch = json.loads(confirmed_bytes(capture, receipt))
        assert batch['prior_watermark_us'] == initial and batch['next_watermark_us'] == cut
        assert set(batch) == {'prior_watermark_us', 'next_watermark_us', 'rows', 'binding'}
        results.append([(r['key'], r['event_us'], r['data_origin']) for r in batch['rows']])
    expected_common = [('new', cut, 'replay'), ('seen', 25 * minute, 'replay')]
    assert short != canonical and starts[0] == starts[1]
    assert results == [expected_common, [('late', 15 * minute, 'replay'), *expected_common]]

    # No invalid declaration may even begin reading the input or enter the collector.
    root = tmp_path / 'invalid'
    capture, start = open_start(root)
    before = (root / 'checkpoint.json').read_bytes(), confirmed_bytes(capture, start)
    class NoInput:
        def __iter__(self):
            raise AssertionError('unexpected input iteration')

    invalid = (
        (b'overlap_minutes: 15', b'overlap_minutes: 0'),
        (b'overlap_minutes: 15', b'overlap_minutes: -1'),
        (b'overlap_minutes: 15', b'overlap_minutes: 1.5'),
        (b'overlap_minutes: 15', b'overlap_minutes: true'),
        (b'overlap_minutes: 15', b'overlap_minutes: [15]'),
        (b'overlap_minutes: 15', b'overlap_minutes: 15\n    overlap_minutes: 5'),
        (b'key: event_id', b'key: [event_id, id]'),
        (b'time: created_at', b'# no declared event time'),
        (b'capture: incremental', b'capture: cdc'),
    )
    with patch.object(capture, 'confirm', side_effect=AssertionError('unexpected collection')) as confirm:
        for old, new in invalid:
            bad = canonical.replace(old, new, 1)
            assert bad != canonical
            with pytest.raises(ValueError, match='^(source_(yaml|configuration)_invalid|incremental_declaration_unconfirmed)$'):
                confirm_incremental_from_yaml(capture, bad, table='app_events', visible=NoInput(), cut_us=cut)
        confirm.assert_not_called()
    # Even with valid YAML and a usable due time, a missing event time cannot confirm a batch.
    missing_time = {column: value for column, value in late.items() if column != 'created_at'}
    with pytest.raises(ValueError, match='^invalid_incremental_event$'):
        confirm_incremental_from_yaml(capture, canonical, table='app_events',
                                      visible=[repeated, missing_time], cut_us=cut)

    @contextmanager
    def fail_at_read_exit(backend, name, version):
        # Reuse the local capture readback-failure pattern: verify, then fail before pointer write.
        with open_raw_container(backend, name, version) as stream:
            yield stream
        raise RawIntegrityError('synthetic exit verification failure')

    failed_reports: list[LocalIncrementalRunReport] = []
    with patch('generalization.incremental_raw_confirmation.open_raw_container', side_effect=fail_at_read_exit):
        with pytest.raises(OSError, match='^incremental_raw_batch_mismatch$') as raw_failure:
            confirm_incremental_from_yaml(capture, canonical, table='app_events',
                                          visible=iter(visible), cut_us=cut, report=failed_reports.append)
    assert vars(raw_failure.value) == {}
    # Use a different candidate version: the failed readback can leave an unselected raw file.
    # Fail just the checkpoint replacement after the real raw write and readback.
    returns = []
    with refuse_checkpoint_replace(root) as attempts:
        with pytest.raises(OSError, match='^incremental_checkpoint_storage_failed$') as failure:
            returns.append(confirm_incremental_from_yaml(
                capture, canonical, table='app_events', visible=iter(visible), cut_us=cut + 2,
                report=failed_reports.append,
            ))
        assert attempts == [root / 'checkpoint.json']
    assert failed_reports == [] and returns == []
    assert vars(failure.value) == {
        'reason': 'incremental_checkpoint_storage_failed', 'last_confirmed_watermark_us': initial,
    }
    assert failure.value.__cause__ is None and failure.value.__context__ is None
    reopened = SyntheticIncrementalCapture.reopen(root)
    assert reopened.confirmed_rows() == (EventRow('seen', 25 * minute, data_origin='replay'),)
    assert reopened.watermark_us == initial and capture.watermark_us == initial
    assert ((root / 'checkpoint.json').read_bytes(), confirmed_bytes(reopened, start)) == before == starts[0]
    assert last_confirmed_capture_position_from_yaml(root, canonical, table='app_events').position == initial
    wrong_source = canonical.replace(b'source_id: shop_demo', b'source_id: other_demo', 1)
    with patch.object(storage, 'open_raw_container') as reader:
        with pytest.raises(ValueError, match='^incremental_store_binding_mismatch$'):
            last_confirmed_capture_position_from_yaml(root, wrong_source, table='app_events')
        reader.assert_not_called()

    # A committed legacy store is distinct from a missing checkpoint and is not certified by the query.
    legacy_root = tmp_path / 'legacy'
    legacy = SyntheticIncrementalCapture(legacy_root, watermark_us=initial)
    legacy.confirm([EventRow('seen', initial)], cut_us=initial, overlap_minutes=5)
    with patch.object(storage, 'open_raw_container') as reader:
        with pytest.raises(ValueError, match='^incremental_store_binding_unconfirmed$'):
            last_confirmed_capture_position_from_yaml(legacy_root, canonical, table='app_events')
        reader.assert_not_called()


def test_incremental_checkpoint_failure_without_prior_confirmation(tmp_path):
    root = tmp_path / 'first'
    initial = 60_000_000
    capture = SyntheticIncrementalCapture(root, watermark_us=initial)
    reports: list[LocalIncrementalRunReport] = []
    # A nonzero starting watermark is not evidence of an already saved checkpoint.
    with refuse_checkpoint_replace(root) as attempts:
        with pytest.raises(OSError, match='^incremental_checkpoint_storage_failed$') as failure:
            capture.confirm([EventRow('first', initial)], cut_us=initial, overlap_minutes=1, report=reports.append)
        assert attempts == [root / 'checkpoint.json']
    assert vars(failure.value) == {
        'reason': 'incremental_checkpoint_storage_failed', 'last_confirmed_watermark_us': None,
    }
    assert not reports and not (root / 'checkpoint.json').exists()
    # A locally initialized but unconfirmed store has no position to return.
    doc = (Path(__file__).resolve().parents[1] / 'docs/plan-detail/12-generic-db-mart.md').read_bytes()
    raw = doc.split(b'### 18.5 ', 1)[1].split(b'```yaml\n', 1)[1].split(b'```', 1)[0]
    with pytest.raises(OSError, match='^incremental_checkpoint_restore_failed$'):
        last_confirmed_capture_position_from_yaml(root, raw, table='app_events')
    assert capture.watermark_us == initial and capture.confirmed_rows() == ()
