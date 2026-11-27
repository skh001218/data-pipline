"""Socket Mode 전용 Bolt 어댑터. import 시 환경·SDK·네트워크에 접근하지 않는다."""


def _selection(view):
    selected = {}
    filters = {}
    source_dates = {}
    for block_id, actions in view.get('state', {}).get('values', {}).items():
        date_name, separator, source_id = block_id.partition('__')
        if separator and date_name in ('from', 'to'):
            # A date control belongs to the source that rendered it, not the current dropdown alone.
            chosen = actions.get(date_name, {}).get('selected_date')
            if chosen is not None:
                source_dates.setdefault(source_id, {})[date_name] = chosen
            continue
        value = actions.get(block_id, {})
        if block_id in ('from', 'to'):
            chosen = value.get('selected_date')
        else:
            chosen = (value.get('selected_option') or {}).get('value')
        if chosen is None:
            continue
        if block_id.startswith('dimension__'):
            filters[block_id[len('dimension__'):]] = chosen
        else:
            selected[block_id] = chosen
    selected.update(source_dates.get(selected.get('source_id'), {}))
    selected['dimension_filters'] = filters
    return selected


def create_bolt_app(controller, *, token, client=None):
    """명시적으로 주어진 토큰/클라이언트만 사용한다. HTTP 수신기로 사용하지 않는다."""
    from slack_bolt import App
    def bind_client(context, next):
        # Bolt 1.30은 요청별 client를 새로 만든다. 명시적 주입은 인증 이전부터 보존한다.
        context['client'] = client
        return next()

    app = App(token=token, client=client, signing_secret='socket-mode-only',
              token_verification_enabled=False, request_verification_enabled=False,
              before_authorize=bind_client if client is not None else None)

    def deliver(result, channel, user, slack_client):
        if result['kind'] == 'ignored':
            return
        if result['kind'] == 'result' and result['png_path']:
            slack_client.files_upload_v2(channel=channel, file=result['png_path'], title='Local mart chart')
        slack_client.chat_postEphemeral(channel=channel, user=user,
                                        text=result.get('summary', result.get('text', '요청을 확인해 주세요.')),
                                        **({'blocks': result['blocks']} if 'blocks' in result else {}))

    @app.command('/mart')
    def command(ack, body, client):
        ack()
        channel, user = body.get('channel_id'), body.get('user_id')
        result = controller.command(body.get('text', ''), channel_id=channel, user_id=user)
        if result['kind'] == 'menu':
            client.views_open(trigger_id=body['trigger_id'], view=result['view'])
        else:
            deliver(result, channel, user, client)

    def context(body):
        view = body['view']
        user = body['user']['id']
        token = view['private_metadata']
        channel = controller.context_channel(token, user_id=user)
        # 임의 channel 필드가 붙은 payload도 서버 채널과 다르면 거부한다.
        supplied = body.get('channel', {}).get('id')
        if supplied is not None and supplied != channel:
            raise ValueError('채널 문맥 불일치')
        return token, channel, user

    @app.action('source_id')
    @app.action('metric')
    def update_menu(ack, body, client):
        ack()
        try:
            token, channel, user = context(body)
            if not controller._allowed(channel, user):
                return
            selected = _selection(body['view'])
            action = body['actions'][0]
            name = action['action_id']
            selected[name] = action['selected_option']['value']
            if name == 'source_id':
                selected = {'source_id': selected['source_id']}
            else:
                # Keep user dates on metric changes within the current source.
                selected = {key: selected[key] for key in ('source_id', 'metric', 'from', 'to') if key in selected}
            view = controller.menu_view(token, selected, channel_id=channel, user_id=user)
            client.views_update(view_id=body['view']['id'], hash=body['view']['hash'], view=view)
        except (ValueError, KeyError, TypeError, StopIteration):
            return

    @app.view('mart_menu')
    def submit_menu(ack, body, client):
        try:
            token, channel, user = context(body)
        except (ValueError, KeyError, TypeError):
            ack()
            return
        ack()
        selected = _selection(body['view'])
        selected['_menu_token'] = token
        deliver(controller.submit(selected, channel_id=channel, user_id=user), channel, user, client)

    return app


def start_socket_mode(app, *, app_token):
    """사용자가 토큰을 준비한 별도 단계에서만 호출한다. 이 함수는 실제 연결한다."""
    from slack_bolt.adapter.socket_mode import SocketModeHandler
    handler = SocketModeHandler(app, app_token)
    handler.start()
    return handler
