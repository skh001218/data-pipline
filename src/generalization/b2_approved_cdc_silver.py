"""Opt-in batch worker for separately approved Retail CDC input to linked Silver."""

from functools import partial
from hashlib import sha256
import json
from pathlib import Path
import stat

from pyiceberg.catalog.sql import SqlCatalog

from . import b2_cdc_ctl as cdc
from .b5_batch_ctl import DAG, make_linked_runtime
from .b5_batch_runtime import _local_entry


def _catalog(root):
    location = root / "iceberg"
    _local_entry(location.lstat(), stat.S_ISDIR, 0o700)
    database = location / "catalog.sqlite"
    entry = database.lstat()
    if not stat.S_ISREG(entry.st_mode) or entry.st_uid != location.stat().st_uid:
        raise ValueError("Owned CDC catalog must be a regular file owned by the worker")
    return SqlCatalog(
        "elp_b2_demo", uri=f"sqlite:///{database.as_uri()}?mode=ro&uri=true",
        warehouse=(location / "warehouse").as_uri(), init_catalog_tables="false",
        **{"py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO"},
    )


def _require_pin(settings, receipt, retail, dag_id, run_id):
    if dag_id != DAG or not isinstance(receipt, dict):
        raise ValueError("Approved Retail Silver requires a current owned CDC receipt")
    generation = "airflow:" + sha256(cdc.pgoutput.canonical([dag_id, run_id]).encode()).hexdigest()
    binding = ("source_id", "source_table", "source_config_sha256", "bronze_uuid")
    if (receipt.get("generation") != generation
            or (receipt.get("source_id"), receipt.get("source_table")) != (cdc.SOURCE, cdc.TABLE)
            or any(receipt.get(field) != settings[field] for field in binding)):
        raise ValueError("Owned CDC receipt differs from the current run or source binding")
    snapshot = receipt.get("bronze_snapshot_id")
    if (type(snapshot) is not int or snapshot <= 0 or retail != {
        "head": [receipt["bronze_uuid"], snapshot],
        "config_sha256": receipt["source_config_sha256"],
    } or type(retail["head"][1]) is not int):
        raise ValueError("Owned CDC receipt differs from the approved Retail pin")


def run_stage(stage, *, dag_id, run_id, data_interval_start, data_interval_end, previous,
              settings, receipt):
    """Require the independently approved pin before any REES46 stage can write."""
    binding = json.loads(settings)
    root = Path(binding["root"])
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise ValueError("Owned CDC root must be a canonical absolute path")
    runtime = make_linked_runtime(retail_catalog=partial(_catalog, root))
    runtime.approval()
    _require_pin(binding, receipt, runtime.retail, dag_id, run_id)
    return runtime.run_stage(stage, dag_id=dag_id, run_id=run_id,
                             data_interval_start=data_interval_start, data_interval_end=data_interval_end,
                             previous=previous)
