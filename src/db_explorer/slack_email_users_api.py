"""Manage Slack email membership for the web enrollment resolved by AuthAPI."""

import sqlite3

from .slack_registry import SlackRegistryError


class SlackEmailUsersAPI:
    def __init__(self, registry):
        self._registry = registry

    def __call__(self, method, subject, payload):
        try:
            if method == 'GET':
                return 200, {'users': self._registry.list_emails(subject)}
            if (method != 'POST' or type(payload) is not dict or payload.keys() != {'action', 'email'}
                    or type(payload['email']) is not str):
                return 400, {'error': 'invalid_request'}
            if payload['action'] == 'register':
                self._registry.register_email(subject, payload['email'])
            elif payload['action'] == 'revoke':
                self._registry.revoke_email(subject, payload['email'])
            else:
                return 400, {'error': 'invalid_request'}
            # Idempotent completion avoids disclosing another owner's registration.
            return 200, {'status': 'ok'}
        except SlackRegistryError as error:
            code = str(error)
            if code == 'invalid_email':
                return 400, {'error': code}
            return 400, {'error': 'invalid_request'}
        except sqlite3.Error:
            return 503, {'error': 'registry_unavailable'}
