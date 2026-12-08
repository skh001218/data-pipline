from types import SimpleNamespace

import pytest

from db_explorer.admission import Rejected
from db_explorer.catalog_read import build_reader
from db_explorer.pg_catalog import CatalogRequestError
from db_explorer.runtime_auth import _country_bindings
from db_explorer.targets import TargetRegistry


@pytest.fixture
def registry():
    return TargetRegistry([
        dict(id='mart', name='Retail mart', engine='postgresql', tab='mart',
             host='pg.example.test', port=5432, database='elp_mart', tls='verify-full'),
        dict(id='ops', name='Retail ops', engine='postgresql', tab='operational',
             host='pg.example.test', port=5432, database='elp_ops', tls='verify-full'),
    ])


@pytest.fixture
def install():
    return {'connection': 'mart', 'version': 1,
            'ref': 'postgres:gold_retail_slack.country_daily_sales:v1', 'checksum': 'a' * 64}


def test_country_binding_artifacts_are_install_only_and_preview_dispatch_is_explicit(registry, install, tmp_path, monkeypatch):
    from db_explorer import country_mart_catalog

    (tmp_path / 'lineage.json').write_bytes(b'{"read_only": true}')
    (tmp_path / 'build.sql').write_bytes(b'\nSELECT 1\n')
    bindings = _country_bindings(registry, [{**install, 'lineage_artifact': 'lineage.json',
                                             'sql_artifact': 'build.sql'}], tmp_path)
    calls = []

    class Catalog:
        def __init__(self, connection, *, receipt, sql_bytes):
            calls.append((connection, receipt, sql_bytes))

        def list_marts(self):
            return {'status': 'ok', 'marts': ['country_daily_sales']}

        def preview(self, **args):
            return args

        def simple_preview(self, **args):
            if args.get('sort_by') == 'net_amount':
                raise CatalogRequestError('invalid_sort')
            return args

    monkeypatch.setattr(country_mart_catalog, 'CountryMartCatalog', Catalog)
    target = registry.resolve('mart')
    lease = SimpleNamespace(connection=object())
    read = build_reader(registry, [{'connection': 'mart', 'schema': 'gold_retail_slack',
                                   'table': 'country_daily_sales', 'columns': ['net_amount']}],
                        country_bindings=bindings)
    assert read(target, lease, 'batch.list', {}) == {'status': 'ok', 'marts': ['country_daily_sales']}
    connection, receipt, sql_bytes = calls.pop()
    assert connection is lease.connection
    assert receipt.version == 1 and receipt.checksum == 'a' * 64
    assert receipt.comparison == {'read_only': True} and sql_bytes == b'\nSELECT 1\n'
    selector = {'binding_id': 'v1', 'mart_id': 'country_daily_sales'}
    assert read(target, lease, 'batch.structure', selector) == {'status': 'unsupported'}
    assert calls == []
    assert read(target, lease, 'batch.preview', {**selector, 'limit': 5}) == {
        **selector, 'limit': 5, 'masked_columns': {'net_amount'}}
    assert read(target, lease, 'batch.simple_preview', {**selector, 'offset': 0, 'search': 'United'}) == {
        **selector, 'offset': 0, 'search': 'United', 'masked_columns': {'net_amount'}}
    with pytest.raises(Rejected, match='^invalid_sort$'):
        read(target, lease, 'batch.simple_preview', {**selector, 'offset': 0, 'search': '', 'sort_by': 'net_amount'})
    with pytest.raises(Rejected, match='^invalid_request$'):
        read(target, lease, 'batch.preview', {**selector, 'relation': 'other.secret'})


@pytest.mark.parametrize('override', [
    {'connection': 'ops'}, {'version': True}, {'version': 2}, {'checksum': 'A' * 64},
    {'sql_artifact': '../secret'}, {'lineage_artifact': '/absolute.json'},
])
def test_invalid_country_installation_binding_is_rejected(registry, install, tmp_path, override):
    with pytest.raises(ValueError):
        _country_bindings(registry, [{**install, **override}], tmp_path)


def test_country_installation_keeps_missing_and_invalid_evidence_separate(registry, install, tmp_path):
    (tmp_path / 'lineage.json').write_bytes(b'{"g": 1, "g": 2}')
    (tmp_path / 'link.sql').symlink_to(tmp_path / 'not-an-artifact')
    receipt, evidence = _country_bindings(registry, [{**install, 'lineage_artifact': 'lineage.json',
                                                      'sql_artifact': 'link.sql'}], tmp_path)[registry.resolve('mart')]
    assert receipt.comparison == {} and evidence is None
    with pytest.raises(ValueError, match='mount'):
        _country_bindings(registry, [{**install, 'sql_artifact': 'build.sql'}], None)
