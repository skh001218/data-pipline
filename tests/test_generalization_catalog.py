"""외부 데이터 없이 지표 허용 경계와 일별 의미를 검증한다."""
import pytest
from generalization.catalog import build_catalog, parse_command, validate_query


def catalog_fixture():
    contracts = [dict(source_id=s, contract_version=1, log_type=t, marts=m,
                      description='Europe/London 가정; 원부호 금액') for s,t,m in [
        ('rees46','event',['mart_daily_kpi']),
        ('nasa_http','request',['daily_activity','action_ratio','top_objects']),
        ('online_retail_ii','transaction',['daily_revenue','daily_activity','customer_summary'])]]
    publications = {c['source_id']:dict(schema='published',date_from='1995-07-01',
        date_to='1995-07-31',tables=c['marts'],dimension_values={'action':['200','404']})
        for c in contracts}
    return build_catalog(contracts, publications)


def test_catalog_and_relative_command():
    c = catalog_fixture()
    assert len(c['patterns']) == 7
    assert all(len(s['metrics']) >= 2 for s in c['sources'].values())
    assert 'top_objects' not in c['sources']['nasa_http']['metrics']
    q = parse_command(c,'nasa_http action_ratio action=404 grain=day from=last_7_days')
    assert (q['from'],q['to']) == ('1995-07-25','1995-07-31')
    assert q['relative_period']['anchor'] == '1995-07-31'
    assert c['sources']['rees46']['metrics']['active_users']['grains'] == ['day']


@pytest.mark.parametrize('text',[
    'nasa_http action_ratio grain=day from=1995-07-01 to=1995-07-02',
    'nasa_http event_count grain=month from=1995-07-01 to=1995-07-02',
    'nasa_http event_count action=404 from=1995-07-01 to=1995-07-02',
    'nasa_http event_count grain=day grain=day from=1995-07-01 to=1995-07-02',
    'nasa_http event_count from=1995-07-03 to=1995-07-01',
    'nasa_http action_ratio action=500 from=1995-07-01 to=1995-07-02',
    'nasa_http event_count sql=drop from=1995-07-01 to=1995-07-02',
])
def test_required_rejections(text):
    with pytest.raises(ValueError):
        parse_command(catalog_fixture(),text)


def test_menu_rejects_extra_payload():
    with pytest.raises(ValueError):
        validate_query(catalog_fixture(),dict(source_id='nasa_http',metric='event_count',
            dimension_filters={},grain='day',**{'from':'1995-07-01','to':'1995-07-02','sql':'select 1'}))
