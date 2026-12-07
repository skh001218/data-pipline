"""Fixed HTTP contract for the installation's shared Slack registry."""

import sqlite3

from .slack_registry import SlackRegistry, SlackRegistryError


class SlackUsersAPI:
    def __init__(self, registry: SlackRegistry):
        self._registry = registry

    def __call__(self, method, route, actor_email, payload):
        try:
            return self._dispatch(method, route, actor_email, payload)
        except SlackRegistryError as error:
            code = str(error)
            status = {'user_not_found': 404, 'directory_unavailable': 503}.get(code, 400)
            if code in ('user_not_found', 'ineligible_user'):
                code = 'unverified_user'
            return status, {'error': code}
        except sqlite3.Error:
            return 503, {'error': 'registry_unavailable'}

    def _dispatch(self, method, route, actor_email, payload):
        registry = self._registry
        if method == 'GET' and route == '/api/slack-users':
            return 200, {'users': registry.list_users(), 'changes': registry.list_changes(), 'usage': registry.list_usage()}
        if method != 'POST' or type(payload) is not dict or any(type(value) is not str for value in payload.values()):
            return 400, {'error': 'invalid_request'}
        if route == '/api/slack-users/lookup':
            if payload.keys() != {'user_id'}:
                return 400, {'error': 'invalid_request'}
            return 200, {'user': registry.lookup_user(payload['user_id'])}
        if route != '/api/slack-users':
            return 404, {'error': 'not_found'}
        action = payload.get('action')
        requires_permission = action in ('register', 'change')
        fields = {'user_id', 'action', 'permission'} if requires_permission else {'user_id', 'action'}
        if payload.keys() != fields:
            return 400, {'error': 'invalid_request'}
        user_id = payload['user_id']
        if action == 'register':
            changed = registry.register_user(actor_email, user_id, payload['permission'])
        elif action in ('change', 'suspend', 'resume', 'delete'):
            changed = registry.change_user(actor_email, user_id, action, permission=payload.get('permission'))
        else:
            return 400, {'error': 'invalid_action'}
        if not changed:
            return 409, {'error': 'already_registered' if action == 'register' else 'not_changed'}
        return 200, {'status': 'ok'}
