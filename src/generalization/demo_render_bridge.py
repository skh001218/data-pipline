"""Offline G3 process boundary; bind as demo_sequence's render_local callback.

Only the approved result and selected public menu metadata cross stdin/stdout.
No #139 source is vendored into #144. Pins must be verified independently at
G3_HEAD; local file identity alone is never evidence of upstream provenance.
"""
from copy import deepcopy
from datetime import date
from decimal import Decimal
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import selectors
import subprocess
import tempfile
import time

G3_HEAD = '7ce5c86203e5ff77a4a46768a0ec69e890716680'
G3_ROOT = Path('/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/g3-slack-live-002/src')
G3_PYTHON = Path('/home/skh/.hermes/profiles/ub370-ube0c/paseo-team/dev-lead/generalization-g3-slack-candidate/.venv/bin/python')
G3_SITE = G3_PYTHON.parent.parent / 'lib/python3.13/site-packages'
PYTHON_TARGET = Path('/home/skh/.local/share/uv/python/cpython-3.13.18-linux-x86_64-gnu/bin/python3.13')
PYTHON_SHA256 = '318659dbea813cd6c0fc7f5f6b5599611e3138fa9002fb58f8beb19cc3973ecf'
# Parent independently compared immutable #139 contents at G3_HEAD with this
# existing snapshot (2026-11-27). Only these two modules execute in the child;
# the package initializer, QueryService and MetricFlow are deliberately not loaded.
MODULE_SHA256 = {
    'slack_menu': 'd71deed43944a1c2250ec5a7a2254d1a8c7f489d6947d2764e439509e9bbc99f',
    'slack_chart': '8947abba9468062cb70f9dbed4b319a445dd1645adbc95a084725566f611b677',
}
MAX_INPUT = 256 * 1024
MAX_OUTPUT = 8 * 1024 * 1024
DEADLINE_SECONDS = 30
QUERY_KEYS = {'source_id', 'metric', 'dimension_filters', 'grain', 'from', 'to'}
METRIC_KEYS = ('label', 'description', 'unit', 'version', 'grains', 'dimensions')


class RenderBridgeError(ValueError):
    """Fixed failure surface: never expose child stderr, SQL or credentials."""


def _pins():
    if set(MODULE_SHA256) != {'slack_menu', 'slack_chart'}:
        raise RenderBridgeError('render bridge: upstream pins unavailable')
    if G3_ROOT.resolve(strict=True) != G3_ROOT:
        raise RenderBridgeError('render bridge: source root changed')
    if (G3_PYTHON.resolve(strict=True) != PYTHON_TARGET
            or hashlib.sha256(G3_PYTHON.read_bytes()).hexdigest() != PYTHON_SHA256):
        raise RenderBridgeError('render bridge: interpreter changed')
    for name, expected in MODULE_SHA256.items():
        path = G3_ROOT / 'generalization' / (name + '.py')
        if path.resolve(strict=True) != path or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise RenderBridgeError('render bridge: source changed')


def _payload(service, query):
    normalized = service.validate(deepcopy(query))
    if not isinstance(normalized, dict) or set(normalized) != QUERY_KEYS:
        raise ValueError('normalized query shape')
    source_id, metric_id = normalized['source_id'], normalized['metric']
    source = service.catalog['sources'][source_id]
    metric = source['metrics'][metric_id]
    # Explicit projection excludes schema, tables, SQL and unrelated sources.
    public = {key: deepcopy(source[key]) for key in
              ('date_from', 'date_to', 'contract_version')}
    public['metrics'] = {metric_id: {key: deepcopy(metric[key]) for key in METRIC_KEYS}}
    public['dimension_values'] = {key: deepcopy(source['dimension_values'][key])
                                  for key in metric['dimensions']}
    result = service.run(deepcopy(normalized))  # Exactly one parent-side execution; no retry.
    if (result['query'] != normalized or result['data_origin'] != 'local'
            or result['data_from'] != public['date_from'] or result['data_to'] != public['date_to']
            or result['contract_version'] != public['contract_version']
            or not re.fullmatch('[0-9a-f]{64}', result['query_hash'])):
        raise ValueError('result identity')
    if not isinstance(result['rows'], list) or len(result['rows']) > 1000:
        raise ValueError('row limit')
    rows = []
    for row in result['rows']:
        day = row['event_date']
        day = day.isoformat() if type(day) is date else day
        date.fromisoformat(day)
        value = row['value']
        if value is None:
            wire = None
        elif type(value) is int:
            wire = ['int', str(value)]
        elif type(value) is Decimal and value.is_finite():
            wire = ['decimal', str(value)]
        else:
            raise ValueError('unsupported value')
        rows.append({'event_date': day, 'value': wire})
    return {'query': normalized, 'catalog': {'sources': {source_id: public}},
            'result': {'query': normalized, 'rows': rows, 'data_origin': 'local',
                       'data_from': result['data_from'], 'data_to': result['data_to'],
                       'contract_version': result['contract_version'], 'query_hash': result['query_hash']}}


# Isolated interpreter loads only the two hash-checked modules from the snapshot.
# A synthetic package avoids executing unrelated package initializers or DB code.
_CHILD = r'''
import sys, os, json, hashlib, types, base64, resource
from pathlib import Path
from decimal import Decimal
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
resource.setrlimit(resource.RLIMIT_FSIZE, (8*1024*1024, 8*1024*1024))
resource.setrlimit(resource.RLIMIT_CPU, (25, 25))
def guard(event, args):
    if event.startswith(('socket.', 'subprocess.', 'os.exec', 'os.spawn')) or event == 'os.system':
        # Matplotlib catches OSError and falls back to bundled fonts when
        # fontconfig discovery is denied; no helper process is launched.
        raise PermissionError('offline child')
    if event == 'import' and args[0].split('.')[0] in {'psycopg', 'psycopg2', 'slack_bolt', 'slack_sdk'}:
        raise RuntimeError('offline import')
sys.addaudithook(guard)
# -S skips site startup and executable .pth files in the existing environment.
sys.path.append(sys.argv[3])
root = Path(sys.argv[1])
pins = json.loads(sys.argv[2])
package = types.ModuleType('generalization')
package.__path__ = []
sys.modules['generalization'] = package
for name, digest in pins.items():
    path = root / 'generalization' / (name + '.py')
    raw = path.read_bytes()
    if path.resolve() != path or hashlib.sha256(raw).hexdigest() != digest:
        raise RuntimeError('source pin')
    module = types.ModuleType('generalization.' + name)
    module.__file__ = str(path)
    module.__package__ = 'generalization'
    sys.modules[module.__name__] = module
    exec(compile(raw, str(path), 'exec'), module.__dict__)
packet = json.loads(sys.stdin.buffer.read(256*1024+1))
query, result = packet['query'], packet['result']
for row in result['rows']:
    value = row['value']
    row['value'] = None if value is None else (Decimal(value[1]) if value[0] == 'decimal' else int(value[1]))
class ApprovedResult:
    catalog = packet['catalog']
    used = False
    def validate(self, selected):
        if selected != query:
            raise ValueError('query mismatch')
        return query.copy()
    def run(self, selected):
        self.validate(selected)
        if self.used:
            raise ValueError('result already consumed')
        self.used = True
        return result
from generalization.slack_menu import SlackController
service = ApprovedResult()
controller = SlackController(service, allowed_channels=['LOCAL_FIXTURE'], output_dir=Path.cwd())
token = controller.command('', channel_id='LOCAL_FIXTURE', user_id='g13_local')['view']['private_metadata']
controller.menu_view(token, query, channel_id='LOCAL_FIXTURE', user_id='g13_local')
response = controller.submit(dict(query, _menu_token=token), channel_id='LOCAL_FIXTURE', user_id='g13_local')
if response.get('kind') != 'result' or not service.used or not response.get('png_path'):
    raise RuntimeError('render failed')
image = Path(response.pop('png_path'))
if image.resolve().parent != Path.cwd() or image.stat().st_size > 5*1024*1024:
    raise RuntimeError('image boundary')
response['png_base64'] = base64.b64encode(image.read_bytes()).decode('ascii')
sys.stdout.write(json.dumps(response, ensure_ascii=False))
'''


def _exchange(packet, directory):
    """Bound both pipes while running; communicate() alone has no output bound."""
    command = [str(G3_PYTHON), '-I', '-B', '-S', '-c', _CHILD, str(G3_ROOT),
               json.dumps(MODULE_SHA256), str(G3_SITE)]
    env = {'LANG': 'C.UTF-8', 'MPLCONFIGDIR': str(directory)}
    with subprocess.Popen(command, cwd=directory, env=env, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, close_fds=True) as process:
        try:
            with selectors.DefaultSelector() as selector:
                for stream, event in ((process.stdin, selectors.EVENT_WRITE),
                                      (process.stdout, selectors.EVENT_READ),
                                      (process.stderr, selectors.EVENT_READ)):
                    os.set_blocking(stream.fileno(), False)
                    selector.register(stream, event)
                sent = 0
                stdout = bytearray()
                total = 0
                end = time.monotonic() + DEADLINE_SECONDS
                while selector.get_map():
                    left = end - time.monotonic()
                    if left <= 0:
                        raise TimeoutError
                    for key, _ in selector.select(min(left, 0.1)):
                        stream = key.fileobj
                        if stream is process.stdin:
                            sent += os.write(stream.fileno(), packet[sent:sent+65536])
                            if sent == len(packet):
                                selector.unregister(stream)
                                stream.close()
                        else:
                            chunk = os.read(stream.fileno(), 65536)
                            if not chunk:
                                selector.unregister(stream)
                            total += len(chunk)
                            if total > MAX_OUTPUT:
                                raise ValueError('output limit')
                            if stream is process.stdout:
                                stdout.extend(chunk)
                if process.wait(timeout=max(0.001, end-time.monotonic())) != 0:
                    raise ValueError('child failure')
                return bytes(stdout)
        except BaseException:
            process.kill()
            process.wait()
            raise


def render_local(service, query, output):
    """demo_sequence callback: parent QueryService -> isolated menu-B -> PNG.

    Failure is terminal, with no automatic retry. This process boundary and audit
    guard are for trusted pinned source, not an OS sandbox for hostile code.
    """
    try:
        _pins()
        output = Path(output)
        if not output.is_absolute() or output.resolve(strict=True) != output or not output.is_dir():
            raise ValueError('output boundary')
        image_path = output / 'g3-local.png'
        if image_path.exists() or image_path.is_symlink():
            raise ValueError('output already used')
        payload = json.dumps(_payload(service, query), ensure_ascii=False, allow_nan=False).encode()
        if len(payload) > MAX_INPUT:
            raise ValueError('input limit')
        with tempfile.TemporaryDirectory(prefix='.g3-render-', dir=output) as directory:
            response = json.loads(_exchange(payload, directory))
        if (set(response) != {'kind', 'summary', 'definition', 'blocks', 'png_base64'}
                or response['kind'] != 'result' or not isinstance(response['summary'], str)
                or not response['summary'] or not isinstance(response['definition'], str)
                or not isinstance(response['blocks'], list)):
            raise ValueError('response shape')
        png = base64.b64decode(response.pop('png_base64'), validate=True)
        if not png.startswith(b'\x89PNG\r\n\x1a\n') or len(png) > 5*1024*1024:
            raise ValueError('PNG invalid')
        path = image_path
        with path.open('xb') as stream:
            stream.write(png)
        return dict(response, png_path=str(path))
    except Exception:
        raise RenderBridgeError('render bridge: refused or failed; no retry') from None
