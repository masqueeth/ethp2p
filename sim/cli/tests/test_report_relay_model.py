from __future__ import annotations

import gzip
import json
from dataclasses import asdict
from pathlib import Path

import pytest
import yaml

from simctl.analyze import analyze_relay_model_run
from simctl.report_relay_model import (
    ReportBundle,
    build_relay_model_report_bundle,
    build_relay_model_sweep_report_bundle,
    load_reference_index,
)


DEFAULT_ROLES = {
    "source": 0,
    "hop1": 1,
    "hop2": 2,
    "beacon2_boundary": 3,
    "observer": [4],
}

REPO_ROOT = Path(__file__).resolve().parents[4]
PINNED_REFERENCE_DIR = REPO_ROOT / "artifacts" / "benchmarks" / "multiregion" / "reference"


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def _write_yaml(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")


def _percentiles(p50: float, *, count: int = 1) -> dict:
    return {
        "p50": p50,
        "p75": p50,
        "p90": p50,
        "p95": p50,
        "p99": p50,
        "count": count,
    }


def _topology_fixture() -> dict:
    return {
        "nodes": [
            {"num": 0, "upload_bw_mbps": 100, "download_bw_mbps": 100},
            {"num": 1, "upload_bw_mbps": 100, "download_bw_mbps": 100},
            {"num": 2, "upload_bw_mbps": 100, "download_bw_mbps": 100},
            {"num": 3, "upload_bw_mbps": 100, "download_bw_mbps": 100},
            {"num": 4, "upload_bw_mbps": 100, "download_bw_mbps": 100},
        ],
        "edges": [
            {"source": 0, "target": 1, "latency_ms": 10},
            {"source": 1, "target": 2, "latency_ms": 10},
            {"source": 2, "target": 3, "latency_ms": 10},
            {"source": 3, "target": 4, "latency_ms": 10},
        ],
    }


def _run_config(strategy_name: str, path_class: str, topology_path: Path, *, num_messages: int = 1) -> dict:
    return {
        "simulation": {
            "driver": "simnet",
            "log_level": "info",
            "trace_file": "trace.bctrace",
        },
        "strategy": {"name": strategy_name},
        "workload": {
            "num_messages": num_messages,
            "message_size": 100000,
            "publish_wait_seconds": 0.1,
            "stop_time_minutes": 1.0,
        },
        "topology": {"file": str(topology_path)},
        "relay_model": {
            "path_class": path_class,
            "roles": DEFAULT_ROLES,
        },
    }


def _trace_header(strategy_name: str, path_class: str, *, with_path_class: bool = True) -> dict:
    header = {
        "v": 1,
        "t0": "2026-04-03T00:00:00Z",
        "nodes": ["n0", "n1", "n2", "n3", "n4"],
        "topology": _topology_fixture(),
        "config": {"strategy": {"name": strategy_name}},
        "strategy": strategy_name,
        "relay_roles": DEFAULT_ROLES,
    }
    if with_path_class:
        header["path_class"] = path_class
    return header


def _write_trace(trace_path: Path, header: dict, events: list[list]) -> None:
    trace_path.parent.mkdir(parents=True, exist_ok=True)
    footer = {"end": True, "duration": max((row[0] for row in events), default=0)}
    with gzip.open(trace_path, "wt", encoding="utf-8") as f:
        f.write(json.dumps(header) + "\n")
        for row in events:
            f.write(json.dumps(row) + "\n")
        f.write(json.dumps(footer) + "\n")


def _write_run(
    tmp_path: Path,
    *,
    strategy_name: str,
    path_class: str,
    events: list[list],
    with_path_class: bool = True,
) -> Path:
    run_dir = tmp_path / f"run-{strategy_name}-{path_class.lower()}"
    strategy_dir = run_dir / "strategies" / strategy_name
    strategy_dir.mkdir(parents=True, exist_ok=True)

    topology_path = run_dir / "topology.json"
    _write_json(topology_path, _topology_fixture())
    _write_yaml(strategy_dir / "run.yaml", _run_config(strategy_name, path_class, topology_path))
    _write_json(
        run_dir / "manifest.json",
        {
            "schema_version": 1,
            "kind": "run",
            "status": "completed",
            "mode": "simnet",
            "paths": {"run_dir": str(run_dir)},
            "strategies": [
                {
                    "strategy_name": strategy_name,
                    "strategy_dir": f"strategies/{strategy_name}",
                    "exit_code": 0,
                }
            ],
        },
    )
    _write_trace(
        run_dir / "traces" / f"{strategy_name}.trace.bctrace.gz",
        _trace_header(strategy_name, path_class, with_path_class=with_path_class),
        events,
    )
    return run_dir


def _write_reference_summary(reference_dir: Path, name: str, data: dict) -> Path:
    path = reference_dir / name / "summary.json"
    _write_json(path, data)
    return path


def _latency_metrics(*, relay_ms: float | None, downstream_ms: float, end_to_end_ms: float, count: int = 1) -> dict:
    return {
        "relay_cell_overhead_ms": None if relay_ms is None else _percentiles(relay_ms, count=count),
        "downstream_mesh_ms": _percentiles(downstream_ms, count=count),
        "end_to_end_ms": _percentiles(end_to_end_ms, count=count),
    }


def _complete_metrics(*, relay_ms: float | None, downstream_ms: float, end_to_end_ms: float, count: int = 1) -> dict:
    return {
        "latency": _latency_metrics(
            relay_ms=relay_ms,
            downstream_ms=downstream_ms,
            end_to_end_ms=end_to_end_ms,
            count=count,
        ),
        "delivery": {
            "observer_receipt_rate": 1.0,
            "all_observers_receipt_rate": 1.0,
            "end_to_end_success_rate": 1.0,
            "seen_before_deadline_ratio": 1.0,
            "partial_receipt_rate": 0.0,
            "drop_rate": 0.0,
            "late_receipt_rate": 0.0,
        },
        "failures": {
            "source_send_failed": 0,
            "relay_path_failed_before_beacon2": 0,
            "beacon2_accepted_but_unobserved": 0,
            "partially_observed": 0,
            "fully_observed": count,
            "observed_after_deadline": 0,
            "total_emitted": count,
            "total_dropped": 0,
        },
    }


def _write_complete_reference_set(reference_dir: Path) -> None:
    _write_reference_summary(
        reference_dir,
        "direct-all",
        {
            "run_id": "direct-all",
            "scenario": "direct",
            "path_class": "all",
            "topology": {"regions": 3, "hosts": 15, "path_class": "all", "observer_count": 1},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": _complete_metrics(relay_ms=None, downstream_ms=32.0, end_to_end_ms=32.0, count=3),
            "by_path_class": {
                "A": {"metrics": _complete_metrics(relay_ms=None, downstream_ms=12.0, end_to_end_ms=12.0)},
                "B": {"metrics": _complete_metrics(relay_ms=None, downstream_ms=28.0, end_to_end_ms=28.0)},
                "C": {"metrics": _complete_metrics(relay_ms=None, downstream_ms=56.0, end_to_end_ms=56.0)},
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 3,
                "matched_messages": 3,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 3, "total_observer_receipts": 3, "total_merged_events": 6},
        },
    )
    _write_reference_summary(
        reference_dir,
        "ohttp-all",
        {
            "run_id": "ohttp-all",
            "scenario": "ohttp",
            "path_class": "all",
            "topology": {"regions": 3, "hosts": 15, "path_class": "all", "observer_count": 1},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": _complete_metrics(relay_ms=47.0, downstream_ms=24.0, end_to_end_ms=71.0, count=3),
            "by_path_class": {
                "A": {"metrics": _complete_metrics(relay_ms=18.0, downstream_ms=12.0, end_to_end_ms=30.0)},
                "B": {"metrics": _complete_metrics(relay_ms=42.0, downstream_ms=20.0, end_to_end_ms=62.0)},
                "C": {"metrics": _complete_metrics(relay_ms=80.0, downstream_ms=35.0, end_to_end_ms=115.0)},
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 3,
                "matched_messages": 3,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 3, "total_observer_receipts": 3, "total_merged_events": 12},
        },
    )
    _write_reference_summary(
        reference_dir,
        "masque-all",
        {
            "run_id": "masque-all",
            "scenario": "masque",
            "path_class": "all",
            "topology": {"regions": 3, "hosts": 15, "path_class": "all", "observer_count": 1},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": _complete_metrics(relay_ms=26.0, downstream_ms=22.0, end_to_end_ms=48.0, count=3),
            "by_path_class": {
                "A": {"metrics": _complete_metrics(relay_ms=10.0, downstream_ms=12.0, end_to_end_ms=22.0)},
                "B": {"metrics": _complete_metrics(relay_ms=25.0, downstream_ms=20.0, end_to_end_ms=45.0)},
                "C": {"metrics": _complete_metrics(relay_ms=50.0, downstream_ms=35.0, end_to_end_ms=85.0)},
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 3,
                "matched_messages": 3,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 3, "total_observer_receipts": 3, "total_merged_events": 12},
        },
    )


def _relay_events(strategy_name: str, path_class: str) -> list[list]:
    if strategy_name == "direct":
        direct_latencies = {"A": 12_000, "B": 28_000, "C": 56_000}
        return [
            [0, 0, "rm", f"msg-{path_class.lower()}", "source", "source_emit"],
            [direct_latencies[path_class], 4, "rm", f"msg-{path_class.lower()}", "observer", "observer_first_seen"],
        ]

    relay_timings = {
        "ohttp-relay-model": {
            "A": (18_000, 30_000),
            "B": (42_000, 62_000),
            "C": (80_000, 115_000),
        },
        "masque-relay-model": {
            "A": (10_000, 22_000),
            "B": (25_000, 45_000),
            "C": (50_000, 85_000),
        },
    }
    relay_ms, end_to_end_ms = relay_timings[strategy_name][path_class]
    downstream_ms = end_to_end_ms - relay_ms
    msg_id = f"msg-{strategy_name}-{path_class.lower()}"
    hop1_ms = max(relay_ms // 3, 1)
    hop2_ms = max((relay_ms * 2) // 3, hop1_ms + 1)
    return [
        [0, 0, "rm", msg_id, "source", "source_emit"],
        [hop1_ms, 1, "rm", msg_id, "hop1", "hop1_ingress"],
        [hop2_ms, 2, "rm", msg_id, "hop2", "hop2_ingress"],
        [relay_ms, 3, "rm", msg_id, "beacon2_boundary", "beacon2_boundary_accept"],
        [relay_ms + downstream_ms, 4, "rm", msg_id, "observer", "observer_first_seen"],
    ]


def _write_multi_strategy_run(run_dir: Path, *, path_class: str, strategy_names: list[str]) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    topology_path = run_dir / "topology.json"
    _write_json(topology_path, _topology_fixture())

    strategies = []
    for strategy_name in strategy_names:
        strategy_dir = run_dir / "strategies" / strategy_name
        strategy_dir.mkdir(parents=True, exist_ok=True)
        _write_yaml(strategy_dir / "run.yaml", _run_config(strategy_name, path_class, topology_path))
        _write_trace(
            run_dir / "traces" / f"{strategy_name}.trace.bctrace.gz",
            _trace_header(strategy_name, path_class),
            _relay_events(strategy_name, path_class),
        )
        strategies.append(
            {
                "strategy_name": strategy_name,
                "strategy_dir": f"strategies/{strategy_name}",
                "exit_code": 0,
            }
        )

    _write_json(
        run_dir / "manifest.json",
        {
            "schema_version": 1,
            "kind": "run",
            "status": "completed",
            "mode": "simnet",
            "paths": {"run_dir": str(run_dir)},
            "strategies": strategies,
        },
    )
    return run_dir


def test_analyze_relay_model_run_keeps_direct_relay_latency_null_and_uses_baseline_downstream_semantics(tmp_path: Path) -> None:
    run_dir = _write_run(
        tmp_path,
        strategy_name="direct",
        path_class="A",
        events=[
            [0, 0, "rm", "msg-0", "source", "source_emit"],
            [12_000, 4, "rm", "msg-0", "observer", "observer_first_seen"],
        ],
    )

    summaries = analyze_relay_model_run(run_dir)

    assert len(summaries) == 1
    summary = summaries[0]
    assert summary["scenario"] == "direct"
    assert summary["path_class"] == "A"
    assert summary["metrics"]["latency"]["relay_cell_overhead_ms"] == {
        "p50": None,
        "p75": None,
        "p90": None,
        "p95": None,
        "p99": None,
        "count": 0,
    }
    assert summary["metrics"]["latency"]["downstream_mesh_ms"]["p50"] == 12.0
    assert summary["metrics"]["latency"]["end_to_end_ms"]["p50"] == 12.0
    assert summary["metrics"]["delivery"]["observer_receipt_rate"] == 1.0
    assert summary["metrics"]["delivery"]["drop_rate"] == 0.0


def test_analyze_relay_model_run_rejects_missing_path_class_in_trace_header(tmp_path: Path) -> None:
    run_dir = _write_run(
        tmp_path,
        strategy_name="ohttp-relay-model",
        path_class="B",
        with_path_class=False,
        events=[
            [0, 0, "rm", "msg-0", "source", "source_emit"],
            [10_000, 1, "rm", "msg-0", "hop1", "hop1_ingress"],
            [20_000, 2, "rm", "msg-0", "hop2", "hop2_ingress"],
            [50_000, 3, "rm", "msg-0", "beacon2_boundary", "beacon2_boundary_accept"],
            [90_000, 4, "rm", "msg-0", "observer", "observer_first_seen"],
        ],
    )

    with pytest.raises(ValueError, match="path_class"):
        analyze_relay_model_run(run_dir)


def test_load_reference_index_rejects_missing_reference_directory(tmp_path: Path) -> None:
    missing_dir = tmp_path / "missing-reference"

    with pytest.raises(ValueError, match="reference"):
        load_reference_index(missing_dir)


def test_load_reference_index_normalizes_single_class_and_by_path_class_metrics(tmp_path: Path) -> None:
    reference_dir = tmp_path / "reference"
    _write_reference_summary(
        reference_dir,
        "direct-a",
        {
            "run_id": "direct-a",
            "scenario": "direct",
            "path_class": "A",
            "topology": {"regions": 1, "hosts": 5, "path_class": "A", "observer_count": 1},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": {
                "latency": {
                    "relay_cell_overhead_ms": None,
                    "downstream_mesh_ms": _percentiles(11.0),
                    "end_to_end_ms": _percentiles(11.0),
                },
                "delivery": {"observer_receipt_rate": 1.0, "drop_rate": 0.0},
                "failures": {"total_emitted": 1, "total_dropped": 0},
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 1,
                "matched_messages": 1,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 1, "total_observer_receipts": 1, "total_merged_events": 2},
        },
    )
    _write_reference_summary(
        reference_dir,
        "ohttp-all",
        {
            "run_id": "ohttp-all",
            "scenario": "ohttp",
            "path_class": "all",
            "topology": {"regions": 3, "hosts": 21, "path_class": "all", "observer_count": 8},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": {
                "latency": {
                    "relay_cell_overhead_ms": _percentiles(999.0),
                    "downstream_mesh_ms": _percentiles(999.0),
                    "end_to_end_ms": _percentiles(999.0),
                },
                "delivery": {"observer_receipt_rate": 0.0, "drop_rate": 1.0},
                "failures": {"total_emitted": 1, "total_dropped": 1},
            },
            "by_path_class": {
                "B": {
                    "metrics": {
                        "latency": {
                            "relay_cell_overhead_ms": _percentiles(40.0),
                            "downstream_mesh_ms": _percentiles(30.0),
                            "end_to_end_ms": _percentiles(70.0),
                        },
                        "delivery": {"observer_receipt_rate": 1.0, "drop_rate": 0.0},
                        "failures": {"total_emitted": 1, "total_dropped": 0},
                    }
                }
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 1,
                "matched_messages": 1,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 1, "total_observer_receipts": 1, "total_merged_events": 2},
        },
    )

    index = load_reference_index(reference_dir)

    assert index[("direct", "A")]["metrics"]["latency"]["end_to_end_ms"]["p50"] == 11.0
    assert index[("ohttp", "B")]["metrics"]["latency"]["end_to_end_ms"]["p50"] == 70.0
    assert index[("ohttp", "B")]["context"]["path_class"] == "all"


def test_build_relay_model_report_bundle_adds_reference_deltas_and_modeled_only_caveats(tmp_path: Path) -> None:
    run_dir = _write_run(
        tmp_path,
        strategy_name="ohttp-relay-model",
        path_class="B",
        events=[
            [0, 0, "rm", "msg-0", "source", "source_emit"],
            [10_000, 1, "rm", "msg-0", "hop1", "hop1_ingress"],
            [20_000, 2, "rm", "msg-0", "hop2", "hop2_ingress"],
            [50_000, 3, "rm", "msg-0", "beacon2_boundary", "beacon2_boundary_accept"],
            [90_000, 4, "rm", "msg-0", "observer", "observer_first_seen"],
        ],
    )
    reference_dir = tmp_path / "reference"
    _write_reference_summary(
        reference_dir,
        "ohttp-b",
        {
            "run_id": "ohttp-b",
            "scenario": "ohttp",
            "path_class": "B",
            "topology": {"regions": 3, "hosts": 21, "path_class": "B", "observer_count": 8},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": {
                "latency": {
                    "relay_cell_overhead_ms": _percentiles(40.0),
                    "downstream_mesh_ms": _percentiles(30.0),
                    "end_to_end_ms": _percentiles(70.0),
                },
                "delivery": {
                    "observer_receipt_rate": 1.0,
                    "all_observers_receipt_rate": 1.0,
                    "end_to_end_success_rate": 1.0,
                    "seen_before_deadline_ratio": 1.0,
                    "partial_receipt_rate": 0.0,
                    "drop_rate": 0.0,
                    "late_receipt_rate": 0.0,
                },
                "failures": {
                    "source_send_failed": 0,
                    "relay_path_failed_before_beacon2": 0,
                    "beacon2_accepted_but_unobserved": 0,
                    "partially_observed": 0,
                    "fully_observed": 1,
                    "observed_after_deadline": 0,
                    "total_emitted": 1,
                    "total_dropped": 0,
                },
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 1,
                "matched_messages": 1,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 1, "total_observer_receipts": 1, "total_merged_events": 2},
        },
    )

    bundle = build_relay_model_report_bundle(run_dir, reference_dir)

    assert isinstance(bundle, ReportBundle)
    summary = bundle.summary
    assert summary["comparison"]["reference_source"]["kind"] == "synthesized"
    assert summary["comparison"]["modeled_mode"] == "ohttp-relay-model"
    assert summary["comparison"]["modeled_vs_measured"]["latency"]["end_to_end_ms"]["p50"]["delta_ms"] == 20.0
    assert "Reference vs Modeled" in bundle.report_md
    assert "modeled-only" in bundle.report_md


def test_build_relay_model_report_bundle_rejects_missing_reference_pair_for_modeled_run(tmp_path: Path) -> None:
    run_dir = _write_run(
        tmp_path,
        strategy_name="masque-relay-model",
        path_class="C",
        events=[
            [0, 0, "rm", "msg-0", "source", "source_emit"],
            [10_000, 1, "rm", "msg-0", "hop1", "hop1_ingress"],
            [20_000, 2, "rm", "msg-0", "hop2", "hop2_ingress"],
            [50_000, 3, "rm", "msg-0", "beacon2_boundary", "beacon2_boundary_accept"],
            [80_000, 4, "rm", "msg-0", "observer", "observer_first_seen"],
        ],
    )
    reference_dir = tmp_path / "reference"
    _write_reference_summary(
        reference_dir,
        "direct-a",
        {
            "run_id": "direct-a",
            "scenario": "direct",
            "path_class": "A",
            "topology": {"regions": 1, "hosts": 5, "path_class": "A", "observer_count": 1},
            "config": {"deadline_ms": 12000, "seconds_per_slot": 12, "duration_s": 60},
            "clock_sync": None,
            "metrics": {
                "latency": {
                    "relay_cell_overhead_ms": None,
                    "downstream_mesh_ms": _percentiles(11.0),
                    "end_to_end_ms": _percentiles(11.0),
                },
                "delivery": {"observer_receipt_rate": 1.0, "drop_rate": 0.0},
                "failures": {"total_emitted": 1, "total_dropped": 0},
            },
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": 1,
                "matched_messages": 1,
                "receipt_files": [],
            },
            "event_summary": {"total_source_events": 1, "total_observer_receipts": 1, "total_merged_events": 2},
        },
    )

    with pytest.raises(ValueError, match="masque.*C"):
        build_relay_model_report_bundle(run_dir, reference_dir)


@pytest.mark.skipif(
    not PINNED_REFERENCE_DIR.exists(),
    reason="pinned reference artifacts not available in a standalone checkout",
)
def test_pinned_reference_fixture_covers_all_required_relay_model_pairs() -> None:
    index = load_reference_index(PINNED_REFERENCE_DIR)

    expected_pairs = {
        (scenario, path_class)
        for scenario in ["direct", "ohttp", "masque"]
        for path_class in ["A", "B", "C"]
    }
    assert set(index) == expected_pairs



def test_build_relay_model_sweep_report_bundle_aggregates_class_a_b_c_runs(tmp_path: Path) -> None:
    sweep_root = tmp_path / "relay-model"
    _write_multi_strategy_run(
        sweep_root / "class-a" / "run-20260403t000001z",
        path_class="A",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-b" / "run-20260403t000002z",
        path_class="B",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-c" / "run-20260403t000003z",
        path_class="C",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    reference_dir = tmp_path / "reference"
    _write_complete_reference_set(reference_dir)

    bundle = build_relay_model_sweep_report_bundle(sweep_root, reference_dir)

    assert isinstance(bundle, ReportBundle)
    assert bundle.summary["kind"] == "relay-model-latest-precursor-bundle"
    assert bundle.summary["coverage"]["pair_count"] == 9
    assert bundle.summary["reference_source"]["kind"] == "synthesized"
    assert [entry["pair"] for entry in bundle.summary["pairs"]] == [
        "direct/A",
        "ohttp/A",
        "masque/A",
        "direct/B",
        "ohttp/B",
        "masque/B",
        "direct/C",
        "ohttp/C",
        "masque/C",
    ]
    masque_c = next(entry for entry in bundle.summary["pairs"] if entry["pair"] == "masque/C")
    assert masque_c["summary"]["comparison"]["modeled_vs_measured"]["latency"]["end_to_end_ms"]["p50"]["delta_ms"] == 0.0
    assert "Pair coverage: `9/9`" in bundle.report_md
    assert "Pinned reference source: `synthesized`" in bundle.report_md
    assert "## Pair Results" in bundle.report_md



def test_build_relay_model_sweep_report_bundle_rejects_incomplete_modeled_pair_coverage(tmp_path: Path) -> None:
    sweep_root = tmp_path / "relay-model"
    _write_multi_strategy_run(
        sweep_root / "class-a" / "run-20260403t000001z",
        path_class="A",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-b" / "run-20260403t000002z",
        path_class="B",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-c" / "run-20260403t000003z",
        path_class="C",
        strategy_names=["direct", "ohttp-relay-model"],
    )
    reference_dir = tmp_path / "reference"
    _write_complete_reference_set(reference_dir)

    with pytest.raises(ValueError, match=r"incomplete modeled pair coverage.*masque/C"):
        build_relay_model_sweep_report_bundle(sweep_root, reference_dir)



def test_build_relay_model_sweep_report_bundle_rejects_incomplete_reference_coverage(tmp_path: Path) -> None:
    sweep_root = tmp_path / "relay-model"
    _write_multi_strategy_run(
        sweep_root / "class-a" / "run-20260403t000001z",
        path_class="A",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-b" / "run-20260403t000002z",
        path_class="B",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    _write_multi_strategy_run(
        sweep_root / "class-c" / "run-20260403t000003z",
        path_class="C",
        strategy_names=["direct", "ohttp-relay-model", "masque-relay-model"],
    )
    reference_dir = tmp_path / "reference"
    _write_complete_reference_set(reference_dir)
    (reference_dir / "masque-all" / "summary.json").unlink()

    with pytest.raises(ValueError, match=r"incomplete pinned reference coverage.*masque/C"):
        build_relay_model_sweep_report_bundle(sweep_root, reference_dir)
