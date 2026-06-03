from __future__ import annotations

import pytest

from simctl.analyze import StackSummaryError, normalize_stack_summary


def _base_events() -> list[dict]:
    common = {
        "message_id": "12:4:0xabc",
        "slot": 12,
        "subnet": 3,
        "committee_index": 4,
        "beacon_block_root": "0xabc",
        "boundary_label": "stack_internal_broadcast",
        "mode": "stack",
    }
    return [
        {**common, "marker": "stack_broadcast_attempt", "at_ms": 100},
        {**common, "marker": "stack_internal_broadcast_begin", "begin_ms": 100},
        {**common, "marker": "stack_internal_broadcast_end", "begin_ms": 100, "end_ms": 125, "elapsed_ms": 25},
    ]


def test_normalize_stack_summary_emits_contract_shape() -> None:
    summary = normalize_stack_summary(
        _base_events(),
        run_id="unit-stack",
        mode="stack",
        batching={
            "enabled": False,
            "max_delay_ms": 0,
            "max_messages": 64,
            "max_payload_bytes": 1350,
            "padding_mode": "none",
            "reorder_mode": "off",
            "reorder_scope": "none",
        },
    )

    assert summary["schema_version"] == "stack.summary.v1"
    assert summary["runtime_family"] == "stack"
    assert summary["transport"] == "direct"
    assert summary["evidence_level"] == "integration-backed"
    assert summary["boundary_label"] == "stack_internal_broadcast"
    assert summary["boundary_labels"] == ["stack_internal_broadcast"]
    assert summary["metrics"]["latency"]["broadcaster_seam_ms"]["p50"] == 25.0
    assert summary["event_summary"]["stack_boundary_markers"]["required_markers"] == [
        "stack_broadcast_attempt",
        "stack_internal_broadcast_begin",
        "stack_internal_broadcast_end",
    ]


def test_normalize_stack_summary_rejects_missing_marker() -> None:
    events = [event for event in _base_events() if event["marker"] != "stack_internal_broadcast_end"]

    with pytest.raises(StackSummaryError, match="missing required stack markers"):
        normalize_stack_summary(events, run_id="unit-stack", mode="stack")


def test_normalize_stack_summary_rejects_inconsistent_boundary() -> None:
    events = _base_events()
    events[-1] = {**events[-1], "boundary_label": "sidecar_beacon2_publish"}

    with pytest.raises(StackSummaryError, match="boundary_label"):
        normalize_stack_summary(events, run_id="unit-stack", mode="stack")


def test_normalize_stack_batching_summary_uses_eip_boundary_markers_only() -> None:
    base = [{**event, "mode": "stack+batching"} for event in _base_events()]

    summary = normalize_stack_summary(
        base,
        run_id="unit-stack-batching",
        mode="stack+batching",
    )

    assert summary["batching"]["enabled"] is True
    assert summary["batching"]["padding_mode"] == "packing_only"
    assert summary["metrics"]["batching"] == {}
    assert "native_batch_markers" not in summary["event_summary"]


def test_normalize_stack_batching_summary_rejects_legacy_native_batch_markers() -> None:
    base = [{**event, "mode": "stack+batching"} for event in _base_events()]
    legacy_marker = {
        **base[0],
        "marker": "stack_native_attestation_batch",
        "batch_id": "batch-1",
    }

    with pytest.raises(StackSummaryError, match="unsupported stack marker"):
        normalize_stack_summary(base + [legacy_marker], run_id="unit-stack-batching", mode="stack+batching")
