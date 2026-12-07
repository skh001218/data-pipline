"""Compare the offline R6 natural-language confirmation flow with ClickHouse SQL."""
import argparse
import json

from serving.realtime_query import METRICS, MenuSelection
from serving.realtime_slack import RealtimeSlack
from verify_query import CAPS, _endpoint, _fetcher, _iso, _utc


def verify(fetch, start, end, expected_statuses):
    calls = []

    def traced(sql, params, timeout):
        calls.append(sql)
        return fetch(sql, params, timeout)

    picks = {}
    router = RealtimeSlack(fetch=traced, allowed_channels=('C_TEST',), allowed_users=('U_TEST',),
                           resolver=lambda text: picks.get(text))
    statuses = set()
    channel, user = 'C_TEST', 'U_TEST'
    for metric, spec in METRICS.items():
        selection = MenuSelection(metric, _utc(start), _utc(end), spec.window_minutes)
        question = f'{_iso(start)}부터 {_iso(end)}까지 {spec.name} 보여줘'
        # Stand in for Hermes interpretation, not for ClickHouse or confirmation.
        picks[question] = selection
        count = len(calls)
        assert router.mention('C_OTHER', user, question) is None
        pending = router.mention(channel, user, question)
        assert pending is not None and pending.data is None
        [action] = [element for block in pending.message['blocks'] if block['type'] == 'actions'
                    for element in block['elements']]
        assert action['action_id'] == 'rt_confirm'
        token = action['value']
        denied = router.confirm(channel, 'U_OTHER', token)
        assert denied is None or denied.data is None
        assert len(calls) == count
        resolved = router.confirm(channel, user, token)
        assert resolved and resolved.data and len(calls) == count + 1
        replay = router.confirm(channel, user, token)
        assert replay is not None and replay.data is None and len(calls) == count + 1
        assert '다시' in replay.message['text'] and not replay.message.get('blocks')
        raw = list(fetch('SELECT window_start, window_end, dimension, revision, result, status, updated_at '
                         'FROM rt.window_revisions FINAL WHERE metric={metric:String} '
                         'AND window_start >= {start:UInt64} AND window_start < {end:UInt64} '
                         'ORDER BY window_start, dimension LIMIT 1000 ' + CAPS,
                         {'metric': metric.removeprefix('rt.'), 'start': start, 'end': end}, 10))
        expected = [(_iso(int(r['window_start'])), _iso(int(r['window_end'])),
                     (r['dimension'] if spec.dimension else None), int(r['revision']), json.loads(r['result']),
                     r['status'], _iso(int(r['updated_at']))) for r in raw]
        actual = [(r['window_start'], r['window_end'], r['dimension_value'], r['revision'],
                   r['result'], r['status'], r['updated_at']) for r in resolved.data['rows']]
        assert expected and actual == expected, (metric, actual, expected)
        assert resolved.data['data_as_of'] == max(r[-1] for r in expected)
        for row in resolved.data['rows']:
            assert row['status_label'] == {'provisional': '잠정', 'final': '확정'}[row['status']]
            statuses.add(row['status'])
        print(f'PASS {metric}: confirmed natural-language request matched direct SQL; {len(raw)} rows')
    count = len(calls)
    unsupported = router.mention(channel, user, '목록에 없는 지표를 보여줘')
    assert unsupported and unsupported.data is None and '다시' in unsupported.message['text']
    assert '메뉴' not in unsupported.message['text'] and not unsupported.message.get('blocks')
    assert len(calls) == count
    assert statuses == expected_statuses, (statuses, expected_statuses)
    print(f'PASS D-25: labels {sorted(statuses)}, timestamp, allowlist, one-use confirmation, retry without menu')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoint', required=True, type=_endpoint)
    parser.add_argument('--user', required=True)
    parser.add_argument('--start-ms', required=True, type=int)
    parser.add_argument('--end-ms', required=True, type=int)
    parser.add_argument('--final-only', action='store_true',
                        help='compare a closed R5 date, rather than the mixed-status fixture')
    args = parser.parse_args()
    expected_statuses = {'final'} if args.final_only else {'provisional', 'final'}
    verify(_fetcher(args.endpoint, args.user, ''), args.start_ms, args.end_ms, expected_statuses)


if __name__ == '__main__':
    main()
