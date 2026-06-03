from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from simctl.config import load_config, resolve_for_go


def write_config(tmp_path: Path, data: dict) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return path


def write_topology_file(tmp_path: Path, node_ids: list[int]) -> Path:
    topology_path = tmp_path / "topology.json"
    topology_path.write_text(
        json.dumps(
            {
                "nodes": [
                    {
                        "num": node_id,
                        "upload_bw_mbps": 100,
                        "download_bw_mbps": 100,
                        "country": "united states",
                    }
                    for node_id in node_ids
                ],
                "edges": [],
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    return topology_path


def relay_model_block(path_class: str = "A") -> dict:
    return {
        "path_class": path_class,
        "roles": {
            "source": 0,
            "hop1": 1,
            "hop2": 2,
            "beacon2_boundary": 3,
            "observer": [4],
        },
    }


def test_load_config_accepts_reference_artifact_metadata(tmp_path: Path) -> None:
    reference_dir = tmp_path / "reference"
    reference_dir.mkdir()

    data = base_config(["direct"])
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["reference_artifact"] = {
        "kind": "synthesized",
        "path": str(reference_dir),
    }

    config = load_config(write_config(tmp_path, data))

    assert config.relay_model is not None
    assert config.relay_model.reference_artifact is not None
    assert config.relay_model.reference_artifact.kind == "synthesized"
    assert config.relay_model.reference_artifact.path == str(reference_dir)


def test_load_config_resolves_relative_reference_artifact_path_against_config_dir(tmp_path: Path) -> None:
    reference_dir = tmp_path / "reference"
    reference_dir.mkdir()

    data = base_config(["direct"])
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["reference_artifact"] = {
        "kind": "synthesized",
        "path": "reference",
    }

    config = load_config(write_config(tmp_path, data))

    assert config.relay_model is not None
    assert config.relay_model.reference_artifact is not None
    assert config.relay_model.reference_artifact.path == str(reference_dir)


def test_load_config_resolves_relative_topology_file_against_config_dir(tmp_path: Path) -> None:
    write_topology_file(tmp_path, [0, 2, 4, 6, 8])
    data = base_config(["direct"])
    data["topology"] = {"file": "topology.json"}
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["roles"]["hop1"] = 2
    data["relay_model"]["roles"]["hop2"] = 4
    data["relay_model"]["roles"]["beacon2_boundary"] = 6
    data["relay_model"]["roles"]["observer"] = [8]

    config = load_config(write_config(tmp_path, data))

    assert config.topology.file == "topology.json"
    assert config.relay_model is not None
    assert config.relay_model.roles.observer == [8]


def base_config(strategy_names: list[str]) -> dict:
    return {
        "simulation": {"driver": "simnet", "log_level": "info"},
        "strategies": [{"name": name} for name in strategy_names],
        "workload": {
            "num_messages": 1,
            "message_size": 100000,
            "publish_wait_seconds": 5.0,
            "stop_time_minutes": 30.0,
        },
        "topology": {
            "generate": {
                "num_nodes": 5,
                "degree": 2,
                "type": "ring",
                "seed": 42,
            }
        },
    }


@pytest.mark.parametrize("strategy_name", ["direct", "ohttp-relay-model", "masque-relay-model"])
def test_load_config_accepts_relay_model_strategies(tmp_path: Path, strategy_name: str) -> None:
    data = base_config([strategy_name])
    data["relay_model"] = relay_model_block("A")

    config = load_config(write_config(tmp_path, data))

    assert [strategy.name for strategy in config.strategies] == [strategy_name]
    assert config.relay_model is not None
    assert config.relay_model.path_class == "A"
    assert config.relay_model.roles.source == 0
    assert config.relay_model.roles.hop1 == 1
    assert config.relay_model.roles.hop2 == 2
    assert config.relay_model.roles.beacon2_boundary == 3
    assert config.relay_model.roles.observer == [4]


@pytest.mark.parametrize(
    ("label", "mutator", "expected"),
    [
        (
            "missing hop2",
            lambda data: data["relay_model"]["roles"].pop("hop2"),
            "hop2",
        ),
        (
            "duplicate singleton role",
            lambda data: data["relay_model"]["roles"].__setitem__("hop1", 0),
            "source and hop1 both use node 0",
        ),
        (
            "invalid path class",
            lambda data: data["relay_model"].__setitem__("path_class", "Z"),
            "path_class",
        ),
    ],
)
def test_load_config_rejects_invalid_relay_model(tmp_path: Path, label: str, mutator, expected: str) -> None:
    data = base_config(["direct"])
    data["relay_model"] = relay_model_block("A")
    mutator(data)

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert expected in str(exc_info.value)


def test_load_config_rejects_missing_reference_artifact_path(tmp_path: Path) -> None:
    data = base_config(["direct"])
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["reference_artifact"] = {
        "kind": "synthesized",
        "path": str(tmp_path / "missing-reference"),
    }

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "reference_artifact" in str(exc_info.value)
    assert "does not exist" in str(exc_info.value)


def test_load_config_rejects_missing_topology_file_for_relay_model(tmp_path: Path) -> None:
    data = base_config(["direct"])
    data["topology"] = {"file": "missing-topology.json"}
    data["relay_model"] = relay_model_block("A")

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "topology.file" in str(exc_info.value)
    assert "missing-topology.json" in str(exc_info.value)



def test_load_config_rejects_unreadable_topology_file_for_relay_model(tmp_path: Path) -> None:
    topology_path = tmp_path / "topology.json"
    topology_path.write_text("{}", encoding="utf-8")
    topology_path.chmod(0)

    data = base_config(["direct"])
    data["topology"] = {"file": str(topology_path)}
    data["relay_model"] = relay_model_block("A")

    try:
        with pytest.raises(Exception) as exc_info:
            load_config(write_config(tmp_path, data))
    finally:
        topology_path.chmod(0o644)

    assert "topology.file" in str(exc_info.value)
    assert str(topology_path) in str(exc_info.value)


def test_load_config_rejects_out_of_range_relay_role_for_generated_topology(tmp_path: Path) -> None:
    data = base_config(["direct"])
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["roles"]["observer"] = [5]

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "observer[0]" in str(exc_info.value)
    assert "unknown topology node 5" in str(exc_info.value)


def test_load_config_rejects_unknown_strategy(tmp_path: Path) -> None:
    data = base_config(["unknown-relay-model"])
    data["relay_model"] = relay_model_block("A")

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "strategies" in str(exc_info.value)
    assert "unknown-relay-model" in str(exc_info.value)


def test_load_config_requires_relay_model_for_relay_strategies(tmp_path: Path) -> None:
    data = base_config(["direct", "ohttp-relay-model", "masque-relay-model"])

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "relay_model" in str(exc_info.value)


def test_load_config_rejects_unknown_topology_node_for_file_topology(tmp_path: Path) -> None:
    topology_path = write_topology_file(tmp_path, [0, 2, 4, 6, 8])
    data = base_config(["direct"])
    data["topology"] = {"file": str(topology_path)}
    data["relay_model"] = relay_model_block("A")
    data["relay_model"]["roles"]["hop1"] = 2
    data["relay_model"]["roles"]["hop2"] = 4
    data["relay_model"]["roles"]["beacon2_boundary"] = 6
    data["relay_model"]["roles"]["observer"] = [1]

    with pytest.raises(Exception) as exc_info:
        load_config(write_config(tmp_path, data))

    assert "observer[0]" in str(exc_info.value)
    assert "unknown topology node 1" in str(exc_info.value)


def test_resolve_for_go_preserves_relay_model() -> None:
    config = load_config(Path(__file__).resolve().parent.parent.parent / "configs" / "relay-model-class-a.yaml")

    resolved = resolve_for_go(config, config.strategies[1])

    assert resolved["strategy"]["name"] == "ohttp-relay-model"
    assert resolved["relay_model"]["path_class"] == "A"
    assert resolved["relay_model"]["roles"]["source"] == 0
    assert resolved["relay_model"]["roles"]["observer"] == [4]


@pytest.mark.parametrize(
    ("fixture_name", "path_class"),
    [
        ("relay-model-class-a.yaml", "A"),
        ("relay-model-class-b.yaml", "B"),
        ("relay-model-class-c.yaml", "C"),
    ],
)
def test_relay_model_fixtures_load_with_all_three_strategies(fixture_name: str, path_class: str) -> None:
    config_path = Path(__file__).resolve().parent.parent.parent / "configs" / fixture_name

    config = load_config(config_path)

    assert [strategy.name for strategy in config.strategies] == [
        "direct",
        "ohttp-relay-model",
        "masque-relay-model",
    ]
    assert config.relay_model is not None
    assert config.relay_model.path_class == path_class
    assert config.relay_model.roles.source == 0
    assert config.relay_model.roles.hop1 == 1
    assert config.relay_model.roles.hop2 == 2
    assert config.relay_model.roles.beacon2_boundary == 3
    assert config.relay_model.roles.observer == [4]


def test_existing_non_relay_config_still_loads() -> None:
    config_path = Path(__file__).resolve().parent.parent.parent / "configs" / "4n-100kb-rs-rlnc-gossipsub.yaml"

    config = load_config(config_path)

    assert [strategy.name for strategy in config.strategies] == ["RS", "gossipsub"]
    assert config.relay_model is None
