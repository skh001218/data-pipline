"""기획 §9.4 캡처구간의 한 번 분류 및 ACK 별도 대조만 확인한다."""
import importlib.util
import pytest
def gate(**kwargs):
    assert importlib.util.find_spec('ingest.stream_capture') is not None, 'captured offset/ACK gate missing'
    from ingest.stream_capture import validate_captured_offsets
    return validate_captured_offsets(**kwargs)
def test_capture_complete_and_ack_manifest_compared_separately():
    assert gate(start_offset=7,end_offset_exclusive=9,classified_offsets=[8,7],acknowledged_offsets=[7,7]) == dict(captured_record_count=2,classified_record_count=2,ack_event_count=2,acked_record_count=1,stored_without_ack=1)
@pytest.mark.parametrize('classified',[[7],[7,7],[7,9],[True,8]])
def test_missing_overlap_outside_or_bool_classified_offset_rejected(classified):
    with pytest.raises(ValueError):gate(start_offset=7,end_offset_exclusive=9,classified_offsets=classified,acknowledged_offsets=[])
def test_outside_ack_rejected_not_reclassified_as_loss():
    with pytest.raises(ValueError):gate(start_offset=7,end_offset_exclusive=9,classified_offsets=[7,8],acknowledged_offsets=[9])
def test_empty_interval_at_int64_max_does_not_expand_range():
    maximum=(1<<63)-1
    result=gate(start_offset=maximum,end_offset_exclusive=maximum,classified_offsets=iter(()),acknowledged_offsets=iter(()))
    assert all(v==0 for v in result.values())
