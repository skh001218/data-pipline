"""Run the generated-metric check explicitly; default pytest discovery ignores it.

From the checkout with the pinned G3/G4 commit already in its local Git object store:
    python -B tests/check_generated_metric_preview.py --legacy-commit 1cd46b78c0a82c66bf851176551f903fbbb1d73b
"""
import argparse
import hashlib
from pathlib import Path
import subprocess
import sys
from types import ModuleType

_ROOT = Path(__file__).resolve().parents[1]
_LEGACY_COMMIT = "1cd46b78c0a82c66bf851176551f903fbbb1d73b"
# Order matters: the natural-language boundary imports the legacy catalog.
_PINS = {
    "catalog": "b400a66d37d8d99be3bddf03c06e2af49c29d741b521f7f0ed5ccdc6c91a4237",
    "slack_menu": "d71deed43944a1c2250ec5a7a2254d1a8c7f489d6947d2764e439509e9bbc99f",
    "slack_natural": "d5a70488b311e05ea5e35cf0bd8ea6b1ddba539bd8a676256a363c13e8119656",
}


def _load_pinned_legacy(commit):
    # A detached or shallow checkout must supply the exact objects locally. Never fetch.
    if commit != _LEGACY_COMMIT:
        raise ValueError("unsupported_legacy_commit")
    command = ["git", "--no-lazy-fetch", "--no-replace-objects", "-C", str(_ROOT), "cat-file"]
    blobs = {}
    try:
        for name, expected in _PINS.items():
            data = subprocess.run(
                [*command, "blob", f"{commit}:src/generalization/{name}.py"],
                capture_output=True, check=True, timeout=5,
            ).stdout
            if hashlib.sha256(data).hexdigest() != expected:
                raise ValueError(f"legacy_blob_mismatch:{name}")
            blobs[name] = data
    except (OSError, subprocess.SubprocessError):
        raise ValueError("pinned_legacy_objects_unavailable_locally") from None

    # Execute only verified blobs in the one-shot check process; write no module copies.
    for name, data in blobs.items():
        qualified = f"generalization.{name}"
        module = ModuleType(qualified)
        module.__package__ = "generalization"
        sys.modules[qualified] = module
        exec(compile(data, f"git:{commit}:{name}.py", "exec"), module.__dict__)


def _check():
    from generalization.catalog import validate_query
    from generalization.cli import _load
    from generalization.slack_menu import SlackController
    from generalization.slack_natural import NaturalBoundary
    from generalization.source_v2.generated_metric_preview import preview_generated_metric
    from test_synthetic_daily_aggregate import SYNTHETIC

    config = _load(SYNTHETIC)
    events = (("one", "2026-01-01T00:00:00Z", 5), ("two", "2026-01-01T01:00:00Z", 7))
    preview = preview_generated_metric(config, events)
    sid, mid = config["source_id"], "event_count"
    assert preview.catalog["sources"][sid]["schema"] == "synthetic_only"
    # Invalid configuration cannot create a registration.
    assert preview_generated_metric(dict(config, relationships=["invalid"]), events).catalog["sources"] == {}

    class Service:
        catalog = preview.catalog
        queries = []

        def validate(self, query):
            return validate_query(self.catalog, query)

        def run(self, normalized):
            self.queries.append(normalized)
            return {"kind": "result", "rows": preview.day_counts}

    class Controller(SlackController):
        # Keep the existing menu, submit, context and guard; replace only execution/render.
        def _execute(self, query):
            normalized = self.service.validate(query)
            self._guard(normalized)
            return self.service.run(normalized)

    service = Service()
    controller = Controller(service, allowed_channels=["C_TEST"], output_dir="unused")
    ctx = dict(channel_id="C_TEST", user_id="U_TEST")
    menu = controller.command("", **ctx)
    metric_block = next(block for block in menu["view"]["blocks"] if block["block_id"] == "metric")
    assert [item["value"] for item in metric_block["element"]["options"]] == [mid]
    query = dict(source_id=sid, metric=mid, grain="day", dimension_filters={},
                 **{"from": "2026-01-01", "to": "2026-01-01"})
    outputs = iter((query, dict(query, metric="unregistered_metric"),
                    dict(query, dimension_filters={"tier": "outside"})))

    resolver_calls = []

    def fake_resolver(payload):
        assert set(payload["sources"][sid]["metrics"]) == {mid}
        answer = next(outputs)
        resolver_calls.append(answer)
        return answer

    boundary = NaturalBoundary(controller, fake_resolver, llm_dimension_allowlist={})
    pending = boundary.interpret("일별 이벤트 수", **ctx)
    assert pending["kind"] == "confirmation" and service.queries == []
    assert boundary.confirm("unknown-token", action="g4_confirm", **ctx)["kind"] == "menu"
    for _ in range(2):
        assert boundary.interpret("일별 이벤트 수", **ctx)["kind"] == "menu"
    assert service.queries == []
    assert len(resolver_calls) == 3
    confirmed = boundary.confirm(pending["token"], action="g4_confirm", **ctx)
    assert confirmed == {"kind": "result", "rows": (("2026-01-01", 2),)}
    assert boundary.confirm(pending["token"], action="g4_confirm", **ctx)["kind"] == "menu"
    assert service.queries == [query]
    assert preview.publication_allowed is False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-commit", required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("assertions_required")
    sys.path.insert(0, str(_ROOT / "src"))
    try:
        _load_pinned_legacy(args.legacy_commit)
    except ValueError as exc:
        parser.error(str(exc))
    _check()
    print("PASS: generated metric appears; blocked queries=0; confirmed queries=1; count=2")


if __name__ == "__main__":
    main()
