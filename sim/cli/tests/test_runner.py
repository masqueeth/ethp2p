from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from simctl.analyze import analyze_relay_model_run
from simctl.config import load_config
from simctl.runner import run_simulation


RELAY_ROLES = {
    "source": 0,
    "hop1": 1,
    "hop2": 2,
    "beacon2_boundary": 3,
    "observer": [4],
}

REPO_ROOT = Path(__file__).resolve().parents[4]
ETHP2P_ROOT = Path(__file__).resolve().parents[3]


def test_run_simulation_supports_simnet_relay_model(tmp_path: Path) -> None:
    config_path = tmp_path / "relay-model-simnet.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "relay-model-simnet-smoke",
                "simulation": {
                    "driver": "simnet",
                    "log_level": "info",
                    "trace_file": "trace.bctrace",
                },
                "strategies": [
                    {"name": "direct"},
                    {"name": "ohttp-relay-model"},
                    {"name": "masque-relay-model"},
                ],
                "relay_model": {
                    "path_class": "A",
                    "roles": RELAY_ROLES,
                },
                "workload": {
                    "num_messages": 1,
                    "message_size": 1024,
                    "publish_wait_seconds": 0.005,
                    "stop_time_minutes": 0.05,
                },
                "topology": {
                    "generate": {
                        "num_nodes": 5,
                        "degree": 2,
                        "type": "ring",
                        "seed": 42,
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    config = load_config(config_path)
    result = run_simulation(config, tmp_path / "runs")

    assert result.all_successful
    assert result.run_dir.exists()
    assert (result.run_dir / "manifest.json").is_file()
    trace_names = {path.name for path in (result.run_dir / "traces").glob("*.trace.bctrace.gz")}
    assert trace_names == {
        "direct-n5-1024.trace.bctrace.gz",
        "ohttp-relay-model-n5-1024.trace.bctrace.gz",
        "masque-relay-model-n5-1024.trace.bctrace.gz",
    }

    summaries = analyze_relay_model_run(result.run_dir)
    assert {(summary["scenario"], summary["path_class"]) for summary in summaries} == {
        ("direct", "A"),
        ("ohttp", "A"),
        ("masque", "A"),
    }
    for summary in summaries:
        assert summary["topology"]["path_class"] == "A"
        assert summary["metrics"]["delivery"]["observer_receipt_rate"] is not None
        assert summary["metrics"]["latency"]["end_to_end_ms"]["p99"] is not None


def test_run_simulation_supports_relative_output_dir_for_simnet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_path = tmp_path / "relay-model-simnet.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "name": "relay-model-simnet-relative",
                "simulation": {
                    "driver": "simnet",
                    "log_level": "info",
                    "trace_file": "trace.bctrace",
                },
                "strategies": [
                    {"name": "direct"},
                    {"name": "ohttp-relay-model"},
                    {"name": "masque-relay-model"},
                ],
                "relay_model": {
                    "path_class": "B",
                    "roles": RELAY_ROLES,
                },
                "workload": {
                    "num_messages": 1,
                    "message_size": 1024,
                    "publish_wait_seconds": 0.005,
                    "stop_time_minutes": 0.05,
                },
                "topology": {
                    "generate": {
                        "num_nodes": 5,
                        "degree": 2,
                        "type": "ring",
                        "seed": 42,
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    config = load_config(config_path)
    monkeypatch.chdir(tmp_path)

    result = run_simulation(config, Path("runs"))

    assert result.all_successful
    summaries = analyze_relay_model_run(result.run_dir)
    assert {(summary["scenario"], summary["path_class"]) for summary in summaries} == {
        ("direct", "B"),
        ("ohttp", "B"),
        ("masque", "B"),
    }


def test_checked_in_class_fixture_produces_analyzable_run(tmp_path: Path) -> None:
    fixture_path = ETHP2P_ROOT / "sim" / "configs" / "relay-model-class-a.yaml"
    fixture = yaml.safe_load(fixture_path.read_text(encoding="utf-8"))
    fixture["name"] = "relay-model-class-a-smoke"
    fixture["workload"] = {
        "num_messages": 1,
        "message_size": 1024,
        "publish_wait_seconds": 0.005,
        "stop_time_minutes": 0.05,
    }

    config_path = tmp_path / "relay-model-class-a.yaml"
    config_path.write_text(yaml.safe_dump(fixture, sort_keys=False), encoding="utf-8")

    config = load_config(config_path)
    result = run_simulation(config, tmp_path / "runs")

    assert result.all_successful
    summaries = analyze_relay_model_run(result.run_dir)
    assert {(summary["scenario"], summary["path_class"]) for summary in summaries} == {
        ("direct", "A"),
        ("ohttp", "A"),
        ("masque", "A"),
    }
