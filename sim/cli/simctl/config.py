"""Configuration schema and validation."""

from __future__ import annotations

import json
from enum import Enum
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, model_validator


class StrategyName(str, Enum):
    """Supported simulation strategy names."""

    RS = "RS"
    RS_CHUNK_LEN = "RS-ChunkLen"
    GOSSIPSUB = "gossipsub"
    DIRECT = "direct"
    OHTTP_RELAY_MODEL = "ohttp-relay-model"
    MASQUE_RELAY_MODEL = "masque-relay-model"

    @property
    def uses_rs_params(self) -> bool:
        return self in {StrategyName.RS, StrategyName.RS_CHUNK_LEN}

    @property
    def uses_chunk_len(self) -> bool:
        return self is StrategyName.RS_CHUNK_LEN

    @property
    def is_relay_model(self) -> bool:
        return self in {
            StrategyName.DIRECT,
            StrategyName.OHTTP_RELAY_MODEL,
            StrategyName.MASQUE_RELAY_MODEL,
        }


class SimulationConfig(BaseModel):
    """Runtime/infrastructure settings."""

    driver: Literal["shadow", "simnet"] = "shadow"
    log_level: Literal["debug", "info", "warn", "error"] = "info"
    bandwidth_log_frequency_ms: int = 100
    trace_file: str | None = None


class StrategyConfig(BaseModel):
    """Strategy-specific configuration."""

    name: StrategyName

    # RS options
    data_shards: int = 16
    parity_shards: int = 16

    # Chunk options (RS-ChunkLen)
    chunk_len: int | None = None

    # Forward multiplier (RS relays)
    forward_multiplier: int = 4

    # Bitmap options
    enable_bitmaps: bool = True
    bitmap_threshold: int = 100

    # Per-strategy override for publish wait (optional, used in experiments)
    publish_wait_seconds: float | None = None


class WorkloadConfig(BaseModel):
    """What to publish: message count, size, pacing, duration."""

    num_messages: int = 1
    message_size: int = 100_000
    publish_wait_seconds: float = 10.0
    stop_time_minutes: float = 30.0


class TopologyGenerate(BaseModel):
    """Parameters for Python-side topology generation."""

    num_nodes: int = 10
    degree: int = 4
    origin_degree: int = 0  # 0 means same as degree
    type: Literal["random", "ring", "realistic"] = "random"
    origin_country: str = "united states"
    seed: int = 42
    super_node_fraction: float = 0.0


class TopologyConfig(BaseModel):
    """Topology configuration with two mutually exclusive modes."""

    file: str | None = None
    generate: TopologyGenerate | None = None


class RelayModelRoles(BaseModel):
    """Required relay-role assignments for the relay-model."""

    source: int
    hop1: int
    hop2: int
    beacon2_boundary: int
    observer: list[int]

    @model_validator(mode="after")
    def validate_distinct_roles(self) -> "RelayModelRoles":
        assigned: dict[int, str] = {}
        required_roles = [
            ("source", self.source),
            ("hop1", self.hop1),
            ("hop2", self.hop2),
            ("beacon2_boundary", self.beacon2_boundary),
        ]

        for role_name, node_id in required_roles:
            if node_id in assigned:
                previous_role = assigned[node_id]
                raise ValueError(
                    f"relay_model.roles must map to distinct nodes: {previous_role} and {role_name} both use node {node_id}"
                )
            assigned[node_id] = role_name

        if not self.observer:
            raise ValueError("relay_model.roles.observer is required")

        for index, node_id in enumerate(self.observer):
            role_name = f"observer[{index}]"
            if node_id in assigned:
                previous_role = assigned[node_id]
                raise ValueError(
                    f"relay_model.roles must map to distinct nodes: {previous_role} and {role_name} both use node {node_id}"
                )
            assigned[node_id] = role_name

        return self


class ReferenceArtifactConfig(BaseModel):
    """Optional pinned reference metadata for later relay-model comparison work."""

    kind: Literal["synthesized", "measured"]
    path: str

    @model_validator(mode="after")
    def validate_existing_path(self) -> "ReferenceArtifactConfig":
        if not self.path:
            raise ValueError("relay_model.reference_artifact.path is required")
        if not Path(self.path).exists():
            raise ValueError(f"relay_model.reference_artifact.path does not exist: {self.path}")
        return self


class RelayModelConfig(BaseModel):
    """Relay-aware metadata shared across the three modeled strategies."""

    path_class: Literal["A", "B", "C"]
    roles: RelayModelRoles
    reference_artifact: ReferenceArtifactConfig | None = None


class Config(BaseModel):
    """Root configuration for a simulation run."""

    name: str = ""
    description: str = ""
    simulation: SimulationConfig = SimulationConfig()
    strategies: list[StrategyConfig]
    workload: WorkloadConfig = WorkloadConfig()
    topology: TopologyConfig
    relay_model: RelayModelConfig | None = None

    @model_validator(mode="after")
    def validate_relay_model_requirements(self) -> "Config":
        uses_relay_model = any(strategy.name.is_relay_model for strategy in self.strategies)
        if uses_relay_model and self.relay_model is None:
            raise ValueError(
                "relay_model is required when using direct, ohttp-relay-model, or masque-relay-model strategies"
            )
        return self


def _relay_model_node_bindings(config: Config) -> list[tuple[str, int]]:
    assert config.relay_model is not None
    roles = config.relay_model.roles
    bindings = [
        ("source", roles.source),
        ("hop1", roles.hop1),
        ("hop2", roles.hop2),
        ("beacon2_boundary", roles.beacon2_boundary),
    ]
    bindings.extend((f"observer[{index}]", node_id) for index, node_id in enumerate(roles.observer))
    return bindings


def _load_topology_node_ids(topology_file: str, config_path: Path) -> set[int] | None:
    topology_path = Path(topology_file)
    if not topology_path.is_absolute():
        topology_path = config_path.parent / topology_path

    try:
        raw = topology_path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ValueError(f"topology.file does not exist: {topology_path}") from exc
    except OSError as exc:
        raise ValueError(f"topology.file could not be read: {topology_path}: {exc}") from exc

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"topology.file is not valid JSON: {topology_path}: {exc.msg}") from exc

    nodes = data.get("nodes")
    if not isinstance(nodes, list):
        raise ValueError(f"topology.file is missing a nodes array: {topology_path}")

    node_ids: set[int] = set()
    for index, node in enumerate(nodes):
        if not isinstance(node, dict) or not isinstance(node.get("num"), int):
            raise ValueError(f"topology.file node at index {index} is missing an integer num: {topology_path}")
        node_ids.add(node["num"])

    return node_ids


def _validate_relay_model_topology_bindings(config: Config, config_path: Path) -> None:
    if config.relay_model is None:
        return
    if not any(strategy.name.is_relay_model for strategy in config.strategies):
        return

    valid_node_ids: set[int] | None = None
    if config.topology.generate is not None:
        valid_node_ids = set(range(config.topology.generate.num_nodes))
    elif config.topology.file:
        valid_node_ids = _load_topology_node_ids(config.topology.file, config_path)

    if valid_node_ids is None:
        return

    for role_name, node_id in _relay_model_node_bindings(config):
        if node_id not in valid_node_ids:
            raise ValueError(f"relay_model.roles.{role_name} references unknown topology node {node_id}")


def _resolve_reference_artifact_path(data: dict, config_path: Path) -> None:
    relay_model = data.get("relay_model")
    if not isinstance(relay_model, dict):
        return

    reference_artifact = relay_model.get("reference_artifact")
    if not isinstance(reference_artifact, dict):
        return

    raw_path = reference_artifact.get("path")
    if not isinstance(raw_path, str) or not raw_path:
        return

    reference_path = Path(raw_path)
    if reference_path.is_absolute():
        return

    reference_artifact["path"] = str(config_path.parent / reference_path)


def load_config(path: Path) -> Config:
    """Load and validate configuration from YAML file."""
    import yaml

    with open(path) as f:
        data = yaml.safe_load(f)
    if "strategy" in data and "strategies" not in data:
        data["strategies"] = [data.pop("strategy")]
    _resolve_reference_artifact_path(data, path)
    config = Config(**data)
    _validate_relay_model_topology_bindings(config, path)
    return config


def save_config(config: Config, path: Path) -> None:
    """Save configuration to YAML file."""
    import yaml

    with open(path, "w") as f:
        yaml.dump(config.model_dump(mode="json", exclude_none=True), f, default_flow_style=False)


def get_strategy_dir_name(strat: StrategyConfig, num_nodes: int, msg_size: int) -> str:
    """Generate a compact directory name for a strategy run."""
    parts = [strat.name.value]

    if strat.name.uses_rs_params:
        parts.append(f"d{strat.data_shards}")
        parts.append(f"p{strat.parity_shards}")

    if strat.name.uses_chunk_len and strat.chunk_len is not None:
        parts.append(f"cl{strat.chunk_len}")

    if strat.name.uses_rs_params:
        parts.append(f"bm{int(strat.enable_bitmaps)}")
        parts.append(f"t{strat.bitmap_threshold}")

    parts.append(f"n{num_nodes}")
    parts.append(str(msg_size))

    return "-".join(parts)


def resolve_for_go(config: Config, strat: StrategyConfig) -> dict:
    """Resolve a unified config into a Go-consumable dict with singular strategy."""
    d = config.model_dump(mode="json", exclude_none=True)
    d.pop("strategies", None)
    d.pop("name", None)
    d.pop("description", None)
    d["strategy"] = strat.model_dump(mode="json", exclude_none=True)
    return d
