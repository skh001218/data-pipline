"""Seven-stage adapter for the existing B5 insert-only daily aggregate fixture."""

from datetime import UTC, datetime
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path

from .source_v2.daily_aggregate_candidate import prepare_daily_aggregate
from .source_v2.refresh_overlap import run_synthetic_refresh_once


MART = "daily_event_totals"
STAGES = (
    "extract", "commit_bronze", "refresh_silver", "compute_impact",
    "refresh_gold", "check_quality", "publish",
)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value):
    return sha256(_json(value).encode()).hexdigest()


def _instant(value):
    if value is None:
        return None
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("a timezone-aware batch interval is required")
    return value.astimezone(UTC).isoformat()


def _result(ref, record):
    result = {"ref": ref}
    if record["stage"] == "check_quality":
        result["passed"] = record["payload"]["passed"]
    return result


class BatchRefresh:
    def __init__(self, *, store, capture, config, config_sha256, revision, local_lock_root=None,
                 aggregate=prepare_daily_aggregate, before_publish_commit=None, approval=None):
        if (not isinstance(config_sha256, str) or len(config_sha256) != 64
                or any(c not in "0123456789abcdef" for c in config_sha256)
                or not isinstance(revision, str) or not revision.strip()):
            raise ValueError("B5 input version is required")
        self.store = store
        self.capture = capture
        self.config = json.loads(_json(config))
        self.config_sha256 = config_sha256
        self.input_version = _digest([MART, config_sha256, self.config, revision])
        self.local_lock_root = None if local_lock_root is None else Path(local_lock_root)
        self.aggregate = aggregate
        self.before_publish_commit = before_publish_commit
        self.approval = approval

    def run_stage(self, stage, *, dag_id, run_id, data_interval_start, data_interval_end, previous):
        if stage not in STAGES or any(type(key) is not str or not key.strip() for key in (dag_id, run_id)):
            raise ValueError("invalid B5 stage or run")
        start, end = _instant(data_interval_start), _instant(data_interval_end)
        if (start is None) != (end is None) or (start is not None and start > end):
            raise ValueError("invalid B5 interval")
        context = {"dag_id": dag_id, "run_id": run_id, "start": start, "end": end,
                   "input_version": self.input_version}
        if self.local_lock_root is None:
            return self._run(stage, context, previous)

        result = None

        def run():
            nonlocal result
            result = self._run(stage, context, previous)

        if run_synthetic_refresh_once(self.local_lock_root, MART, run) == "skipped_overlap":
            raise RuntimeError("B5 refresh stage already in progress")
        return result

    def _run(self, stage, context, previous):
        dag_id, run_id = context["dag_id"], context["run_id"]
        with self.store.transaction() as tx:
            history = {}
            parent = None
            for predecessor in STAGES[:STAGES.index(stage)]:
                stored = self._load(tx, context, predecessor, parent)
                if stored is None:
                    raise ValueError("missing B5 predecessor")
                parent, record = stored
                history[predecessor] = (parent, record["payload"])
            expected = None if not history else _result(parent, record)
            if (type(previous) is not type(expected) or previous != expected
                    or (stage == "publish" and previous.get("passed") is not True)):
                raise ValueError("invalid B5 predecessor result")
            stored = self._load(tx, context, stage, parent)
            if stored is not None:
                return _result(*stored)

            payload = self._execute(tx, stage, context, history)
            record = {"context": context, "stage": stage, "parent": parent, "payload": payload}
            ref = _digest(record)
            tx.save(dag_id, run_id, stage, ref, _json(record))
            if stage == "publish" and self.before_publish_commit is not None:
                self.before_publish_commit(tx)
            return _result(ref, record)

    @staticmethod
    def _load(tx, context, stage, parent):
        stored = tx.load(context["dag_id"], context["run_id"], stage)
        if stored is None:
            return None
        ref, body = stored
        record = json.loads(body)
        if (record["context"] != context or record["stage"] != stage or record["parent"] != parent
                or _digest(record) != ref):
            raise ValueError("B5 stage binding mismatch")
        return ref, record

    def _execute(self, tx, stage, context, history):
        def artifact(name):
            return history[name][1]

        if stage == "extract":
            return self.capture.extract(config_hash=self.config_sha256, capture_id=_digest(context))
        if stage == "commit_bronze":
            return self.capture.commit(artifact("extract"), config_hash=self.config_sha256,
                                       capture_id=_digest(context))
        if stage == "refresh_silver":
            return self._silver(artifact("commit_bronze"))
        if stage == "compute_impact":
            return self._impact(tx.published(), artifact("refresh_silver"))
        if stage == "refresh_gold":
            return self._candidate(artifact("refresh_silver"), artifact("compute_impact"))
        candidate_ref, candidate = history["refresh_gold"]
        if stage == "check_quality":
            return self._check(tx.published(), candidate_ref, candidate, artifact("refresh_silver"))

        quality = artifact("check_quality")
        if quality["passed"] is not True or quality["candidate_ref"] != candidate_ref:
            raise ValueError("B5 candidate lacks its passed quality receipt")
        tx.lock_targets()
        self._require_base(tx.published(), candidate["base"])
        approval = self.approval() if self.approval is not None else None
        tx.publish(candidate_ref, candidate["days"], candidate["rows"], candidate["pending"])
        result = {"version": candidate_ref}
        if approval is not None:
            result["approval_sha256"] = approval
        return result

    @staticmethod
    def _silver(bronze):
        events = []
        for row in bronze["rows"]:
            # The established daily B3 model accepts whole-second UTC strings.
            moment = datetime.fromisoformat(row["created_at"]).astimezone(UTC)
            stamp = moment.isoformat(timespec="seconds").replace("+00:00", "Z")
            events.append([row["event_id"], stamp, json.loads(row["payload"])["amount_minor"]])
        return {"bronze": bronze["head"], "events": events}

    @staticmethod
    def _impact(published, silver):
        keys = {key for key, _, _ in silver["events"]}
        applied = set(published["applied"])
        if len(keys) != len(silver["events"]) or not applied <= keys:
            raise ValueError("Bronze/applied identities disagree")
        pending = keys - applied
        days = sorted({stamp[:10] for key, stamp, _ in silver["events"] if key in pending})
        return {"base": _digest(published), "pending": sorted(pending), "days": days}

    def _candidate(self, silver, impact):
        days = set(impact["days"])
        scoped = tuple(tuple(event) for event in silver["events"] if event[1][:10] in days)
        result = self.aggregate(self.config, MART, scoped)
        return {**impact, "bronze": silver["bronze"], "status": result.status,
                "reason": result.reason, "rows": [list(row) for row in result.rows]}

    @staticmethod
    def _require_base(published, expected):
        if _digest(published) != expected:
            raise RuntimeError("B5 publication base changed")

    def _check(self, published, candidate_ref, candidate, silver):
        self._require_base(published, candidate["base"])
        receipt = {"candidate_ref": candidate_ref, "passed": False}
        if candidate["status"] != "ready_offline":
            return {**receipt, "reason": candidate["reason"]}
        if candidate["bronze"] != silver["bronze"]:
            raise ValueError("B5 candidate Bronze version differs from Silver")
        # Reuse B3's independent oracle on all pinned Silver. Check both the scoped
        # candidate and the unaffected Gold days that will stay in the serving table.
        full = self.aggregate(self.config, MART, tuple(tuple(event) for event in silver["events"]))
        days = set(candidate["days"])
        proposed = sorted(candidate["rows"] + [row for row in published["gold"] if row[0] not in days])
        if (full.status == "ready_offline" and proposed == [list(row) for row in full.rows]
                and {row[0] for row in candidate["rows"]} == days):
            receipt["passed"] = True
        else:
            receipt["reason"] = full.reason or "projected_gold_mismatch"
        return receipt


def run_stage(stage, *, dag_id, run_id, data_interval_start, data_interval_end, previous):
    """Airflow worker entry point. Only trusted worker configuration selects resources."""
    module, separator, factory = os.environ.get("ELP_BATCH_REFRESH_RUNTIME", "").partition(":")
    if not separator or not module or not factory:
        raise RuntimeError("ELP_BATCH_REFRESH_RUNTIME must name a module:factory")
    runtime = getattr(import_module(module), factory)()
    return runtime.run_stage(stage, dag_id=dag_id, run_id=run_id,
                             data_interval_start=data_interval_start, data_interval_end=data_interval_end,
                             previous=previous)
