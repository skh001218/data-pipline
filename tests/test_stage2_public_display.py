import json
import logging
from dataclasses import asdict, replace
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

from db_explorer.stage2_source import SourceProvenance
from generalization.source_v2.stage2_daily_aggregate import Stage2Measure
from nl_mart import stage2_service
from nl_mart.approval import Action, Actor, Status
from nl_mart.data_pipline_design import DesignTurn
from nl_mart.local_publication import MartTarget
from nl_mart.offline_adapter import RawResponse, ScriptedAdapter
from nl_mart.planning import ApprovalCardInput
from nl_mart.slack_user_gate import CurrentPermission, Permission, SlackUserGate
from nl_mart.stage2_design import Stage2ApprovedPlan
from nl_mart.stage2_gold_store import PublicationVersion, Stage2GoldStore
from nl_mart.stage2_publication_binding import (
    PublicationBinding, PublicationContext, PublicationEnrollment, PublicationSource, ValidatedPublicationDraft,
)
from nl_mart.stage2_query import QueryStatus, SlackQueryContext
from nl_mart.stage2_service import Stage2CreateCard, Stage2QueryCard, Stage2Service


def test_create_payload_uses_only_allowlisted_fields():
    card = Stage2CreateCard(
        token='private-token', source_id='internal-source', source_version=17,
        gold_schema='gold_internal_source', relation='silver.shipments', mart_name='daily_shipments',
        date_column='arrived_at', measure_column=None, timezone='Asia/Seoul',
        interpretation='Use internal-source on the private connection.', synthetic_examples=('Example row',),
        filter_column='state', filter_value='sent', filter_choices=('sent', 'pending'),
        measures=(Stage2Measure('shipment_count', 'count'), Stage2Measure('carriers', 'count_distinct', 'carrier')),
    )

    assert card.public_payload() == {
        'relation': 'silver.shipments',
        'mart_name': 'daily_shipments',
        'date_column': 'arrived_at',
        'measure_column': None,
        'timezone': 'Asia/Seoul',
        'filter_column': 'state',
        'filter_value': 'sent',
        'filter_choices': ('sent', 'pending'),
        'measures': (
            {'name': 'shipment_count', 'operation': 'count', 'column': None},
            {'name': 'carriers', 'operation': 'count_distinct', 'column': 'carrier'},
        ),
    }


def test_create_audit_keeps_bound_draft_and_release_without_rows(caplog, monkeypatch):
    context = PublicationContext(Actor('C1', 'U1'), 'thread-1')
    source = PublicationSource('shipment-feed', 17, 'silver.shipments', 'private-silver-identity')
    enrollment = PublicationEnrollment(source, 'gold_shipment-feed')
    draft = ValidatedPublicationDraft('private-draft-id', source, 'd' * 64)
    binding = PublicationBinding(enrollment, draft)
    provenance = SourceProvenance(source.source_id, source.version, 'a' * 64, 'object-id', source.relation)
    target = MartTarget(source.source_id, 'daily_total')
    plan = Stage2ApprovedPlan(provenance, target.name, 'day', 'total', draft.digest)
    turn = DesignTurn(ApprovalCardInput('Shipments', '{}', (), (), ('Synthetic example',)))
    release = PublicationVersion(5, 'private-release-ref', 'e' * 64)
    gold = Mock(spec=Stage2GoldStore)
    gold.publish_and_register.return_value = gold.read_committed.return_value = gold.read_registered.return_value = release
    gate = SlackUserGate(
        allowed_channels=[context.actor.channel_id],
        read_permission=lambda user: CurrentPermission(Permission.QUERY_CREATE, True),
        write_usage=lambda record: None,
    )
    service = Stage2Service(
        jobs=Mock(), gate=gate, target=target, metric_id='shipments.daily_total', relation=source.relation,
        date_column='day', measure_column='total', gold_schema=enrollment.gold_target,
        open_gold=lambda enrollment: gold, model=ScriptedAdapter([]), send_rows=Mock(),
    )
    current = SimpleNamespace(enrollment=enrollment, source=SimpleNamespace(
        provenance=provenance, metadata=SimpleNamespace(tables={'shipments': {'columns': {}}}),
    ))
    monkeypatch.setattr(service, '_input', lambda: current)
    service._reviews[context] = stage2_service._Review(turn, plan, binding)
    monkeypatch.setattr(stage2_service, '_prepare_rows', lambda *args: ['private-row-value'])

    with caplog.at_level(logging.INFO, logger=stage2_service.__name__):
        card = service.prepare_create(turn, context)
        assert isinstance(card, Stage2CreateCard)
        assert service.create(card.token, context, Action.CREATE).status is Status.PUBLISHED

    prepared, published = caplog.records
    assert prepared.event == 'stage2_create_card_prepared'
    assert published.event == 'stage2_publication_release_recorded'
    for record in (prepared, published):
        assert (record.draft_id, record.draft_digest) == (draft.draft_id, draft.digest)
        assert (record.source_id, record.source_version, record.gold_schema) == (
            source.source_id, source.version, enrollment.gold_target,
        )
        assert record.model_replay is True
        assert 'private-row-value' not in repr(vars(record))
        assert card.token not in repr(vars(record))
    assert (published.release_version, published.release_ref, published.release_checksum) == (
        release.version, release.ref, release.checksum,
    )


def test_scripted_query_logs_adapter_and_sends_only_confirmed_rows(caplog, monkeypatch):
    context = SlackQueryContext('U1', 'C1', 'thread-1')
    metric = 'shipments.daily_total'
    day = date(2026, 1, 1)
    release = PublicationVersion(1, 'server-owned-release', 'a' * 64)
    rows = [{'day': day, 'total': 14}]
    gold = Mock(spec=Stage2GoldStore)
    gold.read_registered.return_value = gold.read_committed.return_value = release
    gold.read_rows.return_value = rows
    model = ScriptedAdapter([RawResponse(json.dumps({
        'metric': metric, 'start': day.isoformat(), 'end': day.isoformat(),
    }))])
    gate = SlackUserGate(
        allowed_channels=[context.channel_id],
        read_permission=lambda user: CurrentPermission(Permission.QUERY, True),
        write_usage=lambda record: None,
    )
    send_rows = Mock()
    with caplog.at_level(logging.INFO, logger='nl_mart.stage2_service'):
        service = Stage2Service(
            jobs=Mock(), gate=gate, target=MartTarget('shipments', 'daily_total'),
            metric_id=metric, relation='silver.shipments', date_column='day', measure_column='total',
            gold_schema='gold_shipments', open_gold=Mock(), model=model, send_rows=send_rows,
            timezone='Asia/Seoul',
        )
    (record,) = caplog.records
    assert (record.event, record.model_adapter, record.model_replay) == (
        'stage2_model_adapter_configured', 'scripted', True,
    )
    monkeypatch.setattr(service, '_gold', lambda: gold)

    card = service.start_query('Show shipment totals for 2026-01-01', context)
    assert isinstance(card, Stage2QueryCard)
    assert asdict(card) == {
        'token': card.token, 'metric': metric, 'start': day, 'end': day, 'timezone': 'Asia/Seoul',
    }
    assert service.view(card.token, replace(context, thread_id='thread-2')) == QueryStatus.UNCONFIRMED
    gold.read_rows.assert_not_called()
    send_rows.assert_not_called()

    with caplog.at_level(logging.INFO, logger='nl_mart.stage2_service'):
        assert service.view(card.token, context) == QueryStatus.SENT
    assert service.view(card.token, context) == QueryStatus.UNCONFIRMED
    gold.read_rows.assert_called_once_with(release, day, day)
    send_rows.assert_called_once_with(context, rows)
    read_event = caplog.records[-1]
    assert read_event.event == 'stage2_query_release_read'
    assert (read_event.release_version, read_event.release_ref, read_event.release_checksum) == (
        release.version, release.ref, release.checksum,
    )
    assert read_event.model_replay is True
    assert repr(rows) not in repr(vars(read_event))
