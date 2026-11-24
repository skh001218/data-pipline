"""Prepare a bounded finite interval while retaining the public snapshot lease.

The byte cap counts the nine original strings encoded as UTF-8. It is a logical
payload limit, not a peak RSS guarantee. No service, clock or producer is created.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pyarrow.parquet as pq

from ingest.bronze_output import _BRONZE_SCHEMA, _ORIGINAL_FIELDS
from ingest.fault_identity import input_fingerprint
from ingest.identity import source_event_id
from ingest.silver import _event_timestamp
from ingest.stream_bronze import iter_bronze_replay_rows
from ingest.stream_checkpoint import _int64
from ingest.stream_manifest import _sha, _text
from lake_io.bronze_runs import (
    BronzeChecks, BronzeFile, BronzeOutput, BronzeRun, BronzeSnapshot,
    reading_bronze_snapshot,
)
from lake_io.local import _validate_file_entries
from lake_io.staging_reader import validate_staging_name

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _require(condition, message):
    if not condition:
        raise ValueError(message)


class _LeasedRows:
    def __init__(self, selection, records):
        self._selection = selection
        self._records = records

    def __iter__(self):
        self._selection._check()
        return _LeasedIterator(self._selection, iter(self._records))


class _LeasedIterator(Iterator):
    def __init__(self, selection, records):
        self._selection = selection
        self._records = records

    def __iter__(self):
        self._selection._check()
        return self

    def __next__(self):
        self._selection._check()
        return next(self._records).copy()


class _Selection:
    def __init__(self, source, manifest, dtos):
        self._active = True
        self._source = deepcopy(source)
        self._manifest = deepcopy(manifest)
        self._dtos = dtos
        self._events = tuple(dict(source_event_id=r["event_id"],
                                  original_us=r["original_us"]) for r in dtos)

    def _check(self):
        _require(self._active, "bronze selection lease is closed")

    @property
    def source_range(self):
        self._check()
        return deepcopy(self._source)

    @property
    def manifest_rows(self):
        self._check()
        return deepcopy(self._manifest)

    @property
    def rows(self):
        self._check()
        return _LeasedRows(self, self._dtos)

    @property
    def selected_events(self):
        self._check()
        return _LeasedRows(self, self._events)

    @property
    def t0_us(self):
        self._check()
        return self._dtos[0]["original_us"]

    def _close(self):
        self._active = False
        self._dtos.clear()
        self._events = ()


def _arguments(reader_id, source_file_id, bronze_run_id, bounds, versions,
               expected_input_fingerprint, max_selected_rows,
               max_selected_bytes, batch_rows):
    validate_staging_name(reader_id)
    validate_staging_name(bronze_run_id)
    _require(_sha(source_file_id) and _sha(expected_input_fingerprint),
             "expected lowercase SHA256")
    _require(type(bounds) is list and len(bounds) == 2
             and all(_int64(v) for v in bounds) and bounds[0] < bounds[1],
             "invalid source time range")
    for value in (max_selected_rows, max_selected_bytes, batch_rows):
        _require(type(value) is int and value > 0, "invalid positive resource cap or batch_rows")
    try:
        first = (_EPOCH + timedelta(microseconds=bounds[0])).date()
        last = (_EPOCH + timedelta(microseconds=bounds[1] - 1)).date()
    except OverflowError as exc:
        raise ValueError("source range exceeds calendar") from exc
    _require(type(versions) is dict and len(versions) == (last - first).days + 1,
             "partition date coverage differs")
    for partition, version in versions.items():
        _require(type(partition) is str and partition.startswith("event_date="),
                 "invalid date partition")
        try:
            day = date.fromisoformat(partition[11:])
        except ValueError as exc:
            raise ValueError("invalid date partition") from exc
        _require(partition == "event_date=" + day.isoformat() and first <= day <= last,
                 "partition date coverage differs")
        _require(_text(version), "invalid expected version")
        validate_staging_name(version)


def _outputs(snapshot, source_file_id, bronze_run_id, versions):
    _require(type(snapshot) is BronzeSnapshot and type(snapshot.run) is BronzeRun,
             "expected public bronze snapshot and run")
    run = snapshot.run
    _require(run.source_file_id == source_file_id and run.run_id == bronze_run_id,
             "bronze run or source differs")
    checks = run.checks
    _require(type(checks) is BronzeChecks and run.row_total_verified is True
             and type(checks.source_records) is int and checks.source_records >= 0
             and all(v is True for v in (checks.crc_ok, checks.csv_structure_ok,
                                        checks.header_ok, checks.event_ids_unique)),
             "bronze run checks incomplete")
    _require(type(run.outputs) is tuple and type(snapshot.files) is tuple
             and len(run.outputs) == len(snapshot.files), "snapshot output paths differ")
    seen = set()
    chosen = {}
    totals = {"bronze_real": 0, "quarantine_bronze_split": 0}
    for output, paths in zip(run.outputs, snapshot.files, strict=True):
        _require(type(output) is BronzeOutput and output.dataset in totals,
                 "invalid bronze output")
        key = (output.dataset, output.partition)
        _require(key not in seen and type(output.rows) is int and output.rows > 0,
                 "duplicate output or invalid rows")
        seen.add(key)
        totals[output.dataset] += output.rows
        _require(type(output.files) is tuple and type(paths) is tuple
                 and len(output.files) == len(paths), "snapshot file correspondence differs")
        _require(all(type(f) is BronzeFile for f in output.files), "invalid bronze files")
        _validate_file_entries([dict(path=f.path, bytes=f.bytes, sha256=f.sha256)
                                for f in output.files])
        for entry, path in zip(output.files, paths, strict=True):
            _require(isinstance(path, Path) and path.is_absolute()
                     and path.parts[-len(Path(entry.path).parts):] == Path(entry.path).parts,
                     "snapshot path correspondence differs")
        if output.dataset == "bronze_real" and output.partition in versions:
            _require(output.version == versions[output.partition], "bronze version differs")
            chosen[output.partition] = (output, paths)
    _require(set(chosen) == set(versions), "requested bronze partitions missing")
    _require(type(run.bronze_rows) is int and type(run.quarantine_rows) is int
             and run.bronze_rows == totals["bronze_real"]
             and run.quarantine_rows == totals["quarantine_bronze_split"]
             and sum(totals.values()) == checks.source_records, "bronze run totals differ")
    return [chosen[p] for p in sorted(chosen)]


@contextmanager
def prepare_bronze_interval(backend, *, reader_id, source_file_id, bronze_run_id,
                            time_range_original_us, expected_versions,
                            expected_input_fingerprint, max_selected_rows,
                            max_selected_bytes, batch_rows):
    """Validate every requested input to EOF before exposing any replay DTO.

    Only selected original rows are retained under caller caps. The caller must
    run its controller inside this context to keep the public read lease held.
    """
    _arguments(reader_id, source_file_id, bronze_run_id, time_range_original_us,
               expected_versions, expected_input_fingerprint, max_selected_rows,
               max_selected_bytes, batch_rows)
    bounds = time_range_original_us.copy()
    versions = expected_versions.copy()
    with reading_bronze_snapshot(backend, reader_id, source_file_id, verify=True) as snapshot:
        outputs = _outputs(snapshot, source_file_id, bronze_run_id, versions)
        manifest = [[o.dataset, o.partition, o.version, f.path, f.sha256]
                    for o, _ in outputs for f in o.files]
        fingerprint = input_fingerprint(manifest)
        _require(fingerprint == expected_input_fingerprint, "input fingerprint differs")
        selected = []
        selected_bytes = 0
        # IDs only, never unselected input payloads. All input duplicates fail.
        seen_ids = set()
        for output, paths in outputs:
            day = date.fromisoformat(output.partition[11:])
            count = 0
            for path in paths:
                with pq.ParquetFile(path) as parquet:
                    _require(parquet.schema_arrow.equals(_BRONZE_SCHEMA, check_metadata=False),
                             "bronze Parquet schema differs")
                    for batch in parquet.iter_batches(batch_size=batch_rows):
                        for raw in batch.to_pylist():
                            count += 1
                            _require(all(type(raw[n]) is str for n in _ORIGINAL_FIELDS),
                                     "bronze original values must be strings")
                            _require(raw["source_file_id"] == source_file_id
                                     and type(raw["source_file_id"]) is str
                                     and _int64(raw["source_record_no"]), "bronze source differs")
                            eid = source_event_id(source_file_id, raw["source_record_no"])
                            _require(type(raw["source_event_id"]) is str
                                     and raw["source_event_id"] == eid and eid not in seen_ids,
                                     "bronze event ID differs or duplicates")
                            seen_ids.add(eid)
                            timestamp = _event_timestamp(raw["event_time"])
                            _require(type(raw["event_date"]) is date
                                     and raw["event_date"] == day == timestamp.date(),
                                     "bronze row date differs")
                            delta = timestamp - _EPOCH
                            original_us = ((delta.days * 86400 + delta.seconds) * 1000000
                                           + delta.microseconds)
                            _require(_int64(original_us), "bronze timestamp exceeds I64")
                            if bounds[0] <= original_us < bounds[1]:
                                size = sum(len(raw[n].encode("utf-8")) for n in _ORIGINAL_FIELDS)
                                _require(len(selected) < max_selected_rows
                                         and size <= max_selected_bytes - selected_bytes,
                                         "selected rows or bytes cap exceeded")
                                selected.append((original_us, eid, raw))
                                selected_bytes += size
            _require(count == output.rows, "bronze output row count differs")
        _require(bool(selected), "empty selection cannot establish t0")
        selected.sort(key=lambda r: (r[0], r[1]))
        dtos = list(iter_bronze_replay_rows(
            (r[2] for r in selected), source_file_id=source_file_id,
            time_range_original_us=bounds))
        selected.clear()
        source = dict(source_file_id=source_file_id, bronze_run_id=bronze_run_id,
                      dataset="bronze_real", partitions=[
                          dict(partition=o.partition, version=o.version, rows=o.rows)
                          for o, _ in outputs], input_fingerprint=fingerprint,
                      time_range_original_us=bounds, order="original_us,source_event_id",
                      selected_count=len(dtos), selected_ids_sha256=sha256(
                          "\n".join(sorted(r["event_id"] for r in dtos)).encode("utf-8")).hexdigest())
        selection = _Selection(source, manifest, dtos)
        try:
            yield selection
        finally:
            selection._close()
