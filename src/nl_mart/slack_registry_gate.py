"""Use Explorer's installation SQLite membership for application-layer Slack work."""

from db_explorer.slack_registry import SlackRegistry

from .slack_user_gate import CurrentPermission, DenialReason, Permission, SlackUserGate, UsageRecord


def registry_gate(registry: SlackRegistry, *, event_workspace_id: str, allowed_channels) -> SlackUserGate:
    """Bind a gate to verified Slack event metadata, never message text.

    The event adapter must supply the workspace from verified event context.
    A wrong workspace is treated as unregistered by the pinned registry.
    """
    def read(user_id):
        current = registry.read_permission(user_id, workspace_id=event_workspace_id)
        return None if current is None else CurrentPermission(Permission(current['permission']), current['active'])

    def audit(record: UsageRecord):
        # The stored schema intentionally categorizes actor mismatches and
        # unavailable permission checks as authorization denials, not text.
        reason = record.reason
        if reason in (DenialReason.NOT_REQUESTER, DenialReason.PERMISSION_UNAVAILABLE):
            reason = DenialReason.NO_PERMISSION
        registry.record_usage(record.user_id, record.channel_id, record.kind.value,
                              reason.value if reason is not None else 'processed')

    return SlackUserGate(allowed_channels=allowed_channels, read_permission=read, write_usage=audit)
