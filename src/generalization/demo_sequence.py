"""G-13 serial, local-only caller; external effects require owned adapters."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from time import monotonic_ns


# Source order and representative, inclusive query dates come from the demo plan.
_CASES = (
    ('rees46', 'active_users', '2019-10-01', '2019-10-03', {}),
    ('nasa_http', 'action_ratio', '1995-07-01', '1995-07-07', {'action': '404'}),
    ('online_retail_ii', 'net_amount', '2009-12-01', '2009-12-07', {}),
)


@dataclass(frozen=True)
class DemoInput:
    path: Path
    contract: dict
    sha256: str


@dataclass(frozen=True)
class DemoMarts:
    """Context result: tested owned marts, an exact lake lock factory and local query service."""
    test_nodes: list
    expected_test_ids: tuple
    partition_lock: object
    query_service: object


def local_menu_result(service, query, output):
    """Use the real menu-B/PNG path without Bolt, a Socket or an outbound API."""
    from .slack_menu import SlackController

    channel = 'LOCAL_FIXTURE'
    user = 'g13_local'
    controller = SlackController(service, allowed_channels=[channel], output_dir=output)
    response = controller.command('', channel_id=channel, user_id=user)
    if response.get('kind') != 'menu':
        raise ValueError('demo: local menu not available')
    token = response['view']['private_metadata']
    controller.menu_view(token, query, channel_id=channel, user_id=user)
    result = controller.submit(dict(query, _menu_token=token), channel_id=channel, user_id=user)
    if result.get('kind') != 'result':
        raise ValueError('demo: local query failed')
    return result


def run_local_demo(*, output_root, run_id, inputs, open_marts, render_local=local_menu_result):
    """Run once in a fresh WSL root; context exit must confirm cleanup or raise.

    The future real adapter must create only run-owned objects, expose a query
    service bound to those marts, and preserve the existing G0 comparison guard.
    A context's normal exit is its assertion of closure; real cleanup is not
    performed by this coordinator. No launch or credential lookup is implicit.
    """
    from .demo_runner import run_demo_source
    from .request_pipeline import publish_request_run

    if set(inputs) != {'nasa_http', 'online_retail_ii'}:
        raise ValueError('demo: exactly two raw input bindings required; REES46 uses retained snapshot')
    root = Path(output_root)
    if not root.is_absolute() or root.name in ('', '..'):
        raise ValueError('demo: a new absolute output path is required')
    root = root.parent.resolve(strict=True) / root.name
    if root.is_relative_to('/mnt'):
        raise ValueError('demo: output requires the WSL filesystem')
    root.mkdir(mode=0o700, exist_ok=False)
    with (root / 'timing.jsonl').open('x', encoding='utf-8') as journal:
        start = monotonic_ns()
        source_id = None
        phase = 'start'

        def mark(event, **facts):
            # Both clocks share one origin; the offline route has no user wait.
            elapsed = monotonic_ns() - start
            journal.write(json.dumps(dict(event=event, source_id=source_id, run_id=run_id,
                                          utc=datetime.now(timezone.utc).isoformat(), elapsed_ns=elapsed,
                                          slack_wait_ns=0, **facts)) + '\n')
            journal.flush()
            return elapsed

        def consume(backend, staged):
            nonlocal phase, final_result_ns
            phase = 'copy_dbt'
            result_completed = False
            with open_marts(source_id=source_id, output=output, backend=backend, staged=staged) as marts:
                mark('dbt_finished')
                phase = 'publish'
                if backend is not None:
                    # Keep the existing exact PASS test-set gate and partition lock.
                    with marts.partition_lock() as lock:
                        publish_request_run(backend, source_id, run_id, test_nodes=marts.test_nodes,
                                            expected_test_ids=marts.expected_test_ids, lock=lock)
                    mark('isolated_lake_published')
                else:
                    # G0 did not publish lake data; its candidate marts must pass the same exact-set check.
                    nodes = [n.get('unique_id') for n in marts.test_nodes]
                    if (not nodes or len(nodes) != len(set(nodes)) or set(nodes) != set(marts.expected_test_ids)
                            or any(n.get('status') != 'pass' for n in marts.test_nodes)):
                        raise ValueError('demo: REES46 dbt checks did not all pass')
                phase = 'local_result'
                chart_dir = output / 'charts'
                chart_dir.mkdir(mode=0o700, exist_ok=False)
                result = render_local(marts.query_service, query, chart_dir)
                if not result.get('png_path') or not result.get('summary'):
                    raise ValueError('demo: local chart or summary missing')
                png = Path(result['png_path']).resolve(strict=True)
                if png.parent != chart_dir or not png.is_file() or not png.stat().st_size:
                    raise ValueError('demo: chart must be a nonempty file inside this source output')
                with (chart_dir / 'summary.txt').open('x', encoding='utf-8') as stream:
                    stream.write(result['summary'] + '\n')
                final_result_ns = mark('local_result', metric=query['metric'],
                                       **{'from': query['from'], 'to': query['to']})
                phase = 'cleanup'
                result_completed = True
            if not result_completed:
                # An adapter that swallowed an exception must not advance the run.
                raise RuntimeError('demo: downstream failure was suppressed')
            mark('source_closed')

        final_result_ns = None
        mark('start')
        try:
            for source_id, metric, first, last, filters in _CASES:
                output = root / source_id
                query = {'source_id': source_id, 'metric': metric, 'grain': 'day',
                         'from': first, 'to': last, 'dimension_filters': dict(filters)}
                phase = 'prepare'
                mark('source_start')
                if source_id == 'rees46':
                    output.mkdir(mode=0o700, exist_ok=False)
                    consume(None, None)
                else:
                    raw = inputs[source_id]
                    run_demo_source(source_id=source_id, source_path=raw.path, contract=raw.contract,
                                    expected_sha256=raw.sha256, run_id=run_id, output_root=output,
                                    utc_start=first, utc_end=(date.fromisoformat(last) + timedelta(days=1)).isoformat(),
                                    downstream=consume)
        except BaseException as exc:
            # Keep partial evidence for recovery; do not retry or remove unknown state.
            mark('failed', phase=phase, error_type=type(exc).__name__)
            raise
        source_id = None
        # End-to-end excludes only cleanup after the final local response; record that separately.
        mark('complete', local_end_to_end_ns=final_result_ns)
    return root / 'timing.jsonl'
