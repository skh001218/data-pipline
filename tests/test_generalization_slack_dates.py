"""Exercise real Bolt dispatch and Slack's documented input preservation with a local double."""
from copy import deepcopy
from queue import Queue

from generalization.slack_app import create_bolt_app
from generalization.slack_menu import SlackController
from test_generalization_slack import Service


def test_source_switch_resets_dates_and_stale_submit_never_queries(tmp_path, monkeypatch):
    # Don't import Bolt during collection; the original suite checks lazy imports.
    from slack_bolt.request import BoltRequest
    from slack_sdk import WebClient
    from slack_sdk.web import SlackResponse

    client = WebClient(token='offline-fixture-only')
    updates, messages = Queue(), Queue()
    # Double only Slack APIs, not the actual listeners or controller.
    def reply(self, **kwargs):
        return SlackResponse(client=self, http_verb='POST', api_url='offline', req_args={},
                             data={'ok':True, 'team_id':'TEAM1', 'user_id':'BOT_USER', 'bot_id':'BOT1'},
                             headers={}, status_code=200)
    def update(self, **kwargs):
        updates.put(kwargs['view']); return reply(self)
    def ephemeral(self, **kwargs):
        messages.put(kwargs['text']); return reply(self)
    monkeypatch.setattr(WebClient, 'auth_test', reply)
    monkeypatch.setattr(WebClient, 'views_update', update)
    monkeypatch.setattr(WebClient, 'chat_postEphemeral', ephemeral)
    service=Service()
    nasa=deepcopy(service.catalog['sources']['nasa_http']); nasa['date_to']='1995-07-28'
    nasa['metrics']['event_count']=dict(nasa['metrics']['action_ratio'],dimensions=[])
    rees=dict(deepcopy(nasa),date_from='2019-10-01',date_to='2019-10-03')
    service.catalog={'sources':{'rees46':rees,'nasa_http':nasa}}
    controller=SlackController(service,allowed_channels=['C1'],output_dir=tmp_path)
    app=create_bolt_app(controller,token='offline-fixture-only',client=client)
    view=controller.command('',channel_id='C1',user_id='U1')['view']

    def input_state(view, prior=None):
        # Slack retains prior input when both its block and action IDs match.
        values={}
        for block in view['blocks']:
            b=block['block_id']; e=block['element']; a=e['action_id']
            prev=(prior or {}).get(b,{}).get(a)
            val={'selected_date':e['initial_date']} if e['type']=='datepicker' else {'selected_option':e.get('initial_option')}
            values[b]={a:deepcopy(prev if prev is not None else val)}
        return values

    def dates(view, state):
        return [(b['block_id'],b['element']['action_id'],state[b['block_id']][b['element']['action_id']])
                for b in view['blocks'] if b['element']['type']=='datepicker']

    def dispatch(view, state, action=None):
        body={'type':'block_actions' if action else 'view_submission', 'team':{'id':'TEAM1'},
              'user':{'id':'U1'}, 'api_app_id':'APP1',
              'view':dict(view, id='V1', hash='opaque-fixture', state={'values':state})}
        if action:
            key,value=action
            body['actions']=[{'type':'static_select','action_id':key,'block_id':key,'selected_option':{'value':value}}]
        assert app.dispatch(BoltRequest(body=body, mode='socket_mode')).status==200

    state=input_state(view)
    assert [v['selected_date'] for _,_,v in dates(view,state)]==['2019-10-01','2019-10-03']
    dispatch(view,state,('source_id','nasa_http')); nasa_view=updates.get(timeout=3)
    fresh=input_state(nasa_view,state)
    # Selection of the source itself is the new value from the user's action.
    fresh['source_id']['source_id']['selected_option']={'value':'nasa_http'}
    assert [v['selected_date'] for _,_,v in dates(nasa_view,fresh)]==['1995-07-01','1995-07-28']
    for (_,_,v),value in zip(dates(nasa_view,fresh),['1995-07-05','1995-07-08']):
        v['selected_date']=value
    dispatch(nasa_view,fresh,('metric','event_count')); metric_view=updates.get(timeout=3)
    submitted=input_state(metric_view,fresh)
    submitted['metric']['metric']['selected_option']={'value':'event_count'}
    assert [v['selected_date'] for _,_,v in dates(metric_view,submitted)]==['1995-07-05','1995-07-08']
    stale=deepcopy(submitted)
    for (_,_,v),value in zip(dates(metric_view,stale),['2019-10-01','2019-10-03']): v['selected_date']=value
    dispatch(metric_view,stale); messages.get(timeout=3)
    assert service.calls==[]
    dispatch(metric_view,submitted); messages.get(timeout=3)
    assert len(service.calls)==1
    q=service.calls[0]
    assert (q['source_id'],q['metric'],q['from'],q['to'])==('nasa_http','event_count','1995-07-05','1995-07-08')
