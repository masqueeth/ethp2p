"""Parse Shadow/simnet run results and print comparison tables."""

from __future__ import annotations

import gzip
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class MessageStats:
    """Per-message stats for a single strategy run."""

    delivered: int = 0
    latencies_ms: list[float] = field(default_factory=list)

    # Per-relay bandwidth for this message (sorted).
    relay_sent_vals: list[int] = field(default_factory=list)
    relay_recv_vals: list[int] = field(default_factory=list)
    origin_sent: int = 0
    origin_received: int = 0

    # verdict_name → sorted per-relay values (order preserved from log)
    relay_verdicts: dict[str, list[int]] = field(default_factory=dict)


@dataclass
class RunStats:
    """Parsed stats from a single simulation run."""

    name: str
    num_nodes: int = 0
    message_size: int = 0
    expected: int = 0

    # msg_idx → per-message stats
    messages: dict[int, MessageStats] = field(default_factory=dict)


_PUB_RE = re.compile(
    r'msg="Published Message" node-num=\d+ message-id=(\S+) at=(\d+)'
)
_RECV_RE = re.compile(
    r'msg="Received Message" node-num=(\d+) message-id=(\S+) at=(\d+)'
)
_MSG_STATS_RE = re.compile(
    r'msg="message stats" node-num=(\d+) message-id=(\S+)\s+(.*)'
)
_KV_RE = re.compile(r"(\S+?)=(\d+)")


def _msg_idx(message_id: str) -> int:
    return int(message_id.removeprefix("msg-"))


def parse_shadow_run(run_dir: Path, name: str, message_size: int) -> RunStats:
    """Parse a Shadow run directory for bandwidth, latency, and chunk stats."""
    hosts_dir = run_dir / "shadow.data" / "hosts"
    if not hosts_dir.exists():
        return RunStats(name=name)

    node_dirs = sorted(
        hosts_dir.iterdir(),
        key=lambda p: int(p.name.removeprefix("node")),
    )

    publish_times: dict[int, int] = {}
    receive_times: dict[int, dict[int, int]] = {}
    # msg_idx → node_num → {key: value} from "message stats" lines
    msg_stats: dict[int, dict[int, dict[str, int]]] = {}

    for node_dir in node_dirs:
        stderr_file = node_dir / "simnode.1000.stderr"
        if not stderr_file.exists():
            continue

        for line in stderr_file.read_text().splitlines():
            if m := _PUB_RE.search(line):
                idx = _msg_idx(m.group(1))
                publish_times[idx] = int(m.group(2))
            elif m := _RECV_RE.search(line):
                nn = int(m.group(1))
                idx = _msg_idx(m.group(2))
                receive_times.setdefault(idx, {})[nn] = int(m.group(3))
            elif m := _MSG_STATS_RE.search(line):
                nn = int(m.group(1))
                idx = _msg_idx(m.group(2))
                kvs: dict[str, int] = {}
                for kv in _KV_RE.finditer(m.group(3)):
                    kvs[kv.group(1)] = int(kv.group(2))
                msg_stats.setdefault(idx, {})[nn] = kvs

    num_nodes = len(node_dirs)
    expected = num_nodes - 1

    # Known bandwidth keys emitted by logMessageStats; everything else
    # is a verdict name. Collect verdict names preserving first-seen order.
    bw_keys = {"sentBytesTotal", "receivedBytesTotal"}
    verdict_order: list[str] = []
    verdict_seen: set[str] = set()
    for idx in sorted(msg_stats):
        for nn in sorted(msg_stats[idx]):
            for k in msg_stats[idx][nn]:
                if k not in bw_keys and k not in verdict_seen:
                    verdict_seen.add(k)
                    verdict_order.append(k)

    messages: dict[int, MessageStats] = {}
    for idx in sorted(publish_times):
        pub_t = publish_times[idx]
        lats = sorted(
            rt - pub_t for _, rt in sorted(receive_times.get(idx, {}).items())
        )

        per_node = msg_stats.get(idx, {})
        relay_nodes = sorted(k for k in per_node if k != 0)

        relay_sent = sorted(per_node.get(k, {}).get("sentBytesTotal", 0) for k in relay_nodes)
        relay_recv = sorted(per_node.get(k, {}).get("receivedBytesTotal", 0) for k in relay_nodes)
        origin_kv = per_node.get(0, {})

        relay_verdicts: dict[str, list[int]] = {}
        for vname in verdict_order:
            relay_verdicts[vname] = sorted(
                per_node.get(k, {}).get(vname, 0) for k in relay_nodes
            )

        messages[idx] = MessageStats(
            delivered=len(receive_times.get(idx, {})),
            latencies_ms=lats,
            relay_sent_vals=relay_sent,
            relay_recv_vals=relay_recv,
            origin_sent=origin_kv.get("sentBytesTotal", 0),
            origin_received=origin_kv.get("receivedBytesTotal", 0),
            relay_verdicts=relay_verdicts,
        )

    return RunStats(
        name=name,
        num_nodes=num_nodes,
        message_size=message_size,
        expected=expected,
        messages=messages,
    )


def parse_run(run_dir: Path) -> list[RunStats]:
    """Parse all strategy results in a run directory.

    Detects three layouts:
    - strategies/ subdir (new unified layout)
    - runs/ subdir (legacy experiment layout)
    - shadow.data directly in run_dir (legacy single run)
    """
    import yaml

    strategies_dir = run_dir / "strategies"
    if strategies_dir.exists():
        results: list[RunStats] = []
        for strat_dir in sorted(strategies_dir.iterdir()):
            if not strat_dir.is_dir():
                continue
            config_path = strat_dir / "run.yaml"
            if not config_path.exists():
                config_path = strat_dir / "config.yaml"
            if not config_path.exists():
                continue
            with open(config_path) as f:
                cfg = yaml.safe_load(f)
            strat_name = cfg.get("strategy", {}).get("name", "unknown")
            msg_size = cfg.get("workload", {}).get("message_size", 0)
            results.append(parse_shadow_run(strat_dir, strat_name, msg_size))
        return results

    runs_dir = run_dir / "runs"
    if runs_dir.exists():
        results = []
        for rd in sorted(runs_dir.iterdir()):
            if not rd.is_dir():
                continue
            config_path = rd / "config.yaml"
            if not config_path.exists():
                continue
            with open(config_path) as f:
                cfg = yaml.safe_load(f)
            strat_name = cfg.get("strategy", {}).get("name", "unknown")
            msg_size = cfg.get("workload", {}).get("message_size", 0)
            results.append(parse_shadow_run(rd, strat_name, msg_size))
        return results

    if (run_dir / "shadow.data").exists():
        config_path = run_dir / "config.yaml"
        if not config_path.exists():
            raise FileNotFoundError(f"No config.yaml in {run_dir}")
        with open(config_path) as f:
            cfg = yaml.safe_load(f)
        strat_name = cfg.get("strategy", {}).get("name", "unknown")
        msg_size = cfg.get("workload", {}).get("message_size", 0)
        return [parse_shadow_run(run_dir, strat_name, msg_size)]

    raise FileNotFoundError(f"Cannot find strategies/, runs/, or shadow.data in {run_dir}")


def _pct(sorted_vals: list, p: float) -> float:
    if not sorted_vals:
        return 0.0
    return sorted_vals[min(int(len(sorted_vals) * p), len(sorted_vals) - 1)]


def _human_bytes(b: float) -> str:
    b = int(b)
    if b >= 1 << 30:
        return f"{b / (1 << 30):.1f} GiB"
    if b >= 1 << 20:
        return f"{b / (1 << 20):.1f} MiB"
    if b >= 1 << 10:
        return f"{b / (1 << 10):.1f} KiB"
    return f"{b} B"


def _ms(v: float) -> str:
    return f"{v:.0f} ms"


def _int_str(v: float) -> str:
    return str(int(v))


def _empty_msg() -> MessageStats:
    return MessageStats()


def _get_msg(r: RunStats, idx: int) -> MessageStats:
    return r.messages.get(idx, _empty_msg())


def _sanity_checks(results: list[RunStats], msg_size: int) -> list[tuple[bool, str]]:
    """Run sanity checks across all results, returning (passed, label) pairs."""
    checks: list[tuple[bool, str]] = []

    for r in results:
        if r.expected <= 0:
            continue
        multi = len(r.messages) > 1
        for idx in sorted(r.messages):
            ms = r.messages[idx]
            ok = ms.delivered >= r.expected
            suffix = f" [{idx}]" if multi else ""
            checks.append((ok, (
                f"Full delivery: {r.name}{suffix} "
                f"delivered {ms.delivered}/{r.expected}"
            )))

    return checks


def _msg_indices(results: list[RunStats]) -> list[int]:
    """Return the sorted union of message indices across all results."""
    indices: set[int] = set()
    for r in results:
        indices.update(r.messages)
    return sorted(indices)


def print_table(results: list[RunStats]) -> None:
    """Print the comparison table for one or more runs."""
    if not results:
        return

    r0 = results[0]
    msg_size = r0.message_size or 1

    print(f"\n{'=' * 80}")
    print(f"  {r0.num_nodes} nodes, {_human_bytes(msg_size)} payload")
    print(f"{'=' * 80}")

    pcts = [0.5, 0.8, 0.95, 0.99]
    pct_labels = ["p50", "p80", "p95", "p99"]
    lw = 22

    msg_indices = _msg_indices(results)
    multi_msg = len(msg_indices) > 1

    # One column per (strategy, msg_idx). All rows use this layout.
    cols: list[tuple[RunStats, int]] = []
    names: list[str] = []
    for r in results:
        for idx in msg_indices:
            cols.append((r, idx))
            names.append(f"{r.name} [{idx}]" if multi_msg else r.name)

    col_w = max(max((len(n) for n in names), default=10) + 2, 12)

    def hdr() -> str:
        return f"{'':>{lw}}" + "".join(f"{n:>{col_w}}" for n in names)

    def sep() -> str:
        return f"{'─' * lw}" + "".join(f" {'─' * (col_w - 1)}" for _ in names)

    def row(label: str, vals: list[str]) -> str:
        return f"{label:>{lw}}" + "".join(f"{v:>{col_w}}" for v in vals)

    def ms(r: RunStats, idx: int) -> MessageStats:
        return _get_msg(r, idx)

    print(f"\n{hdr()}")
    print(sep())

    print(row("delivery", [
        f"{ms(r, idx).delivered}/{r.expected}" for r, idx in cols
    ]))
    print(row("multiplier", [
        f"{(ms(r, idx).origin_sent + sum(ms(r, idx).relay_sent_vals)) / msg_size:.0f}x"
        for r, idx in cols
    ]))

    print(sep())
    for i, pl in enumerate(pct_labels):
        print(row(f"latency {pl}", [
            _ms(_pct(ms(r, idx).latencies_ms, pcts[i]))
            for r, idx in cols
        ]))

    print(sep())
    print(row("origin upload", [
        _human_bytes(ms(r, idx).origin_sent) for r, idx in cols
    ]))
    print(row("origin download", [
        _human_bytes(ms(r, idx).origin_received) for r, idx in cols
    ]))

    print(sep())
    for i, pl in enumerate(pct_labels):
        print(row(f"relay upload {pl}", [
            _human_bytes(_pct(ms(r, idx).relay_sent_vals, pcts[i]))
            for r, idx in cols
        ]))

    print(sep())
    for i, pl in enumerate(pct_labels):
        print(row(f"relay download {pl}", [
            _human_bytes(_pct(ms(r, idx).relay_recv_vals, pcts[i]))
            for r, idx in cols
        ]))

    print(sep())
    for i, pl in enumerate(pct_labels):
        print(row(f"relay up mult {pl}", [
            f"{_pct(ms(r, idx).relay_sent_vals, pcts[i]) / msg_size:.1f}x"
            for r, idx in cols
        ]))

    print(sep())
    for i, pl in enumerate(pct_labels):
        print(row(f"relay down mult {pl}", [
            f"{_pct(ms(r, idx).relay_recv_vals, pcts[i]) / msg_size:.1f}x"
            for r, idx in cols
        ]))

    all_verdict_names: list[str] = []
    seen: set[str] = set()
    for r in results:
        for m in r.messages.values():
            for vname in m.relay_verdicts:
                if vname not in seen:
                    seen.add(vname)
                    all_verdict_names.append(vname)

    for vname in all_verdict_names:
        print(sep())
        for i, pl in enumerate(pct_labels):
            vvals = [ms(r, idx).relay_verdicts.get(vname, []) for r, idx in cols]
            print(row(f"chunks {vname} {pl}", [
                _int_str(_pct(v, pcts[i])) if v else "n/a" for v in vvals
            ]))

    checks = _sanity_checks(results, msg_size)
    if checks:
        print(f"\n{'─' * 80}")
        print("  Sanity checks")
        print(f"{'─' * 80}")
        for passed, label in checks:
            mark = "v" if passed else "x"
            print(f"  [{mark}]  {label}")

    print()


RELAY_MODEL_SECONDS_PER_SLOT = 12
RELAY_MODEL_DEADLINE_MS = 12_000
RELAY_MODEL_DIRECT_MODE_CAVEAT = (
    "modeled-only: direct mode keeps relay_cell_overhead_ms null and reuses "
    "downstream_mesh_ms as the full source-to-observer baseline span because no "
    "real beacon2 boundary exists"
)
_REFERENCE_SCENARIO_BY_MODE = {
    "direct": "direct",
    "ohttp-relay-model": "ohttp",
    "masque-relay-model": "masque",
}


class RelayModelAnalysisError(ValueError):
    """Raised when a relay-aware run cannot be normalized into relay-model metrics."""


def _null_percentiles() -> dict[str, Any]:
    return {"p50": None, "p75": None, "p90": None, "p95": None, "p99": None, "count": 0}


def _percentile_set(values: list[float]) -> dict[str, Any]:
    if not values:
        return _null_percentiles()

    ordered = sorted(values)

    def pick(p: float) -> float:
        idx = min(int(len(ordered) * p), len(ordered) - 1)
        return round(float(ordered[idx]), 3)

    return {
        "p50": pick(0.50),
        "p75": pick(0.75),
        "p90": pick(0.90),
        "p95": pick(0.95),
        "p99": pick(0.99),
        "min": round(float(ordered[0]), 3),
        "max": round(float(ordered[-1]), 3),
        "count": len(ordered),
    }


STACK_BOUNDARY = "stack_internal_broadcast"
STACK_REQUIRED_MARKERS = [
    "stack_broadcast_attempt",
    "stack_internal_broadcast_begin",
    "stack_internal_broadcast_end",
]
STACK_REQUIRED_FIELDS = [
    "message_id",
    "slot",
    "subnet",
    "committee_index",
    "beacon_block_root",
    "boundary_label",
    "mode",
]

class StackSummaryError(ValueError):
    """Raised when stack broadcaster markers cannot produce a stack-summary."""


def _default_stack_batching(mode: str) -> dict[str, Any]:
    enabled = mode.endswith("+batching")
    return {
        "enabled": enabled,
        "max_delay_ms": 25 if enabled else 0,
        "max_messages": 64,
        "max_payload_bytes": 1350,
        "padding_mode": "packing_only" if enabled else "none",
        "reorder_mode": "same_slot_random" if enabled else "off",
        "reorder_scope": "same_slot_only" if enabled else "none",
    }


def _validate_stack_event(event: dict[str, Any], mode: str) -> None:
    missing = [field for field in STACK_REQUIRED_FIELDS if field not in event]
    if missing:
        raise StackSummaryError(f"stack marker is missing required fields: {', '.join(missing)}")
    marker = event.get("marker")
    if marker not in STACK_REQUIRED_MARKERS:
        raise StackSummaryError(f"unsupported stack marker: {marker!r}")
    if event["boundary_label"] != STACK_BOUNDARY:
        raise StackSummaryError(f"boundary_label must be {STACK_BOUNDARY}")
    if event["mode"] != mode:
        raise StackSummaryError(f"stack marker mode {event['mode']!r} does not match summary mode {mode!r}")


def normalize_stack_summary(
    events: list[dict[str, Any]],
    *,
    run_id: str,
    mode: str = "stack",
    batching: dict[str, Any] | None = None,
    topology: dict[str, Any] | None = None,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Normalize Prysm stack broadcaster markers into the stack-summary contract."""
    if mode not in {"stack", "stack+batching"}:
        raise StackSummaryError(f"unsupported stack mode: {mode}")

    by_message: dict[str, dict[str, dict[str, Any]]] = {}
    for event in events:
        if not isinstance(event, dict):
            raise StackSummaryError("stack marker event must be an object")
        marker = event.get("marker")
        _validate_stack_event(event, mode)
        by_message.setdefault(str(event["message_id"]), {})[str(marker)] = event

    if not by_message:
        raise StackSummaryError("no stack markers found")

    elapsed_ms: list[float] = []
    for message_id, markers in sorted(by_message.items()):
        missing = [name for name in STACK_REQUIRED_MARKERS if name not in markers]
        if missing:
            raise StackSummaryError(
                f"message {message_id} missing required stack markers: {', '.join(missing)}"
            )
        begin = markers["stack_internal_broadcast_begin"]
        end = markers["stack_internal_broadcast_end"]
        begin_ms = float(begin.get("begin_ms", begin.get("at_ms", -1)))
        end_ms = float(end.get("end_ms", -1))
        if begin_ms < 0 or end_ms < 0:
            raise StackSummaryError(f"message {message_id} missing begin_ms or end_ms")
        if end_ms < begin_ms:
            raise StackSummaryError(f"message {message_id} has reversed stack marker ordering")
        elapsed_ms.append(round(end_ms - begin_ms, 3))

    marker_dictionary = {
        "required_markers": STACK_REQUIRED_MARKERS,
        "required_fields": STACK_REQUIRED_FIELDS,
        "boundary_label": STACK_BOUNDARY,
        "mode": mode,
        "ordering": {
            "begin_before_end": True,
            "missing_markers_rejected": True,
            "reversed_sequences_rejected": True,
        },
        "message_count": len(by_message),
    }
    return {
        "schema_version": "stack.summary.v1",
        "run_id": run_id,
        "mode": mode,
        "runtime_family": "stack",
        "transport": "direct",
        "evidence_level": "integration-backed",
        "boundary_label": STACK_BOUNDARY,
        "boundary_labels": [STACK_BOUNDARY],
        "batching": batching or _default_stack_batching(mode),
        "normalized_policy": {
            "proof_note": "Internal broadcaster boundary; beacon2 /relay/publish and observer receipt are outside this proof claim.",
            "reorder_note": "Repeated-run statistical comparison only; no seed replay contract.",
        },
        "topology": topology or {"regions": 1, "hosts": 1, "path_class": "local", "observer_count": 0},
        "config": config or {"deadline_ms": RELAY_MODEL_DEADLINE_MS, "seconds_per_slot": RELAY_MODEL_SECONDS_PER_SLOT, "duration_s": 0},
        "metrics": {
            "latency": {"broadcaster_seam_ms": _percentile_set(elapsed_ms)},
            "delivery": {},
            "failures": {},
            "batching": {},
        },
        "receipts": {
            "observer_backed": False,
            "observer_regions": [],
            "total_receipts": 0,
            "matched_messages": 0,
            "receipt_files": [],
        },
        "event_summary": {
            "total_source_events": len(by_message),
            "total_observer_receipts": 0,
            "total_merged_events": len(events),
            "stack_boundary_markers": marker_dictionary,
        },
    }


def _load_yaml(path: Path) -> dict[str, Any]:
    import yaml

    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise RelayModelAnalysisError(f"expected YAML object in {path}")
    return data


def _read_json(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise RelayModelAnalysisError(f"expected JSON object in {path}")
    return data


def _open_trace_text(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return open(path, encoding="utf-8")


def _read_trace(path: Path) -> tuple[dict[str, Any], list[list[Any]]]:
    with _open_trace_text(path) as f:
        lines = [line.strip() for line in f if line.strip()]
    if len(lines) < 2:
        raise RelayModelAnalysisError(f"trace file is incomplete: {path}")

    header = json.loads(lines[0])
    if not isinstance(header, dict):
        raise RelayModelAnalysisError(f"trace header must be a JSON object: {path}")

    events: list[list[Any]] = []
    for line in lines[1:-1]:
        row = json.loads(line)
        if not isinstance(row, list):
            raise RelayModelAnalysisError(f"trace event must be a JSON array: {path}")
        events.append(row)

    return header, events


def _locate_trace(run_dir: Path, strategy_dir: Path, trace_name: str = "trace.bctrace") -> Path:
    candidates = [
        run_dir / "traces" / f"{strategy_dir.name}.{trace_name}.gz",
        run_dir / "traces" / f"{strategy_dir.name}.{trace_name}",
        strategy_dir / f"{trace_name}.gz",
        strategy_dir / trace_name,
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise RelayModelAnalysisError(
        f"trace file not found for strategy {strategy_dir.name}: expected one of {[str(c) for c in candidates]}"
    )


def _collect_relay_markers(events: list[list[Any]]) -> tuple[dict[str, dict[str, Any]], int]:
    markers: dict[str, dict[str, Any]] = {}
    relay_event_count = 0
    for row in events:
        if len(row) < 6 or row[2] != "rm":
            continue
        relay_event_count += 1
        ts_us = float(row[0])
        node = int(row[1])
        message_id = str(row[3])
        boundary = str(row[5])
        msg = markers.setdefault(message_id, {"observer_nodes": set()})
        ts_ms = ts_us / 1000.0
        msg[boundary] = ts_ms
        if boundary == "observer_first_seen":
            msg["observer_nodes"].add(node)
    return markers, relay_event_count


def _relay_model_strategy_to_scenario(strategy_name: str) -> str:
    scenario = _REFERENCE_SCENARIO_BY_MODE.get(strategy_name)
    if scenario is None:
        raise RelayModelAnalysisError(f"unsupported relay-model strategy for relay-model reporting: {strategy_name}")
    return scenario


def _build_topology_block(header: dict[str, Any], path_class: str) -> dict[str, Any]:
    topology = header.get("topology")
    if not isinstance(topology, dict):
        raise RelayModelAnalysisError("trace header is missing topology")
    roles = header.get("relay_roles")
    if not isinstance(roles, dict):
        raise RelayModelAnalysisError("trace header is missing relay_roles")

    source = roles.get("source")
    hop1 = roles.get("hop1")
    hop2 = roles.get("hop2")
    beacon2 = roles.get("beacon2_boundary")
    observers = roles.get("observer") or []
    nodes = topology.get("nodes") or []

    return {
        "regions": 0,
        "hosts": len(nodes) if isinstance(nodes, list) else 0,
        "path_class": path_class,
        "paths": [
            {
                "source": f"node{source}" if source is not None else "—",
                "hop1": f"node{hop1}" if hop1 is not None else "—",
                "hop2_beacon2": (
                    f"node{hop2}->node{beacon2}"
                    if hop2 is not None and beacon2 is not None
                    else "—"
                ),
                "label": path_class,
            }
        ],
        "observer_count": len(observers) if isinstance(observers, list) else 0,
        "observer_regions": [],
    }


def _build_delivery_and_failures(
    strategy_name: str,
    markers: dict[str, dict[str, Any]],
    total_emitted: int,
    expected_observers: int,
    deadline_ms: int,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    relay_cell_vals: list[float] = []
    downstream_vals: list[float] = []
    end_to_end_vals: list[float] = []

    observed_any = 0
    observed_all = 0
    seen_before_deadline = 0
    partial_observed = 0
    late_observed = 0
    relay_failed_before_beacon2 = 0
    beacon2_unobserved = 0
    source_send_failed = max(total_emitted - len(markers), 0)

    total_receipts = 0
    total_source_events = 0
    for marker in markers.values():
        source_emit = marker.get("source_emit")
        beacon2 = marker.get("beacon2_boundary_accept")
        observer = marker.get("observer_first_seen")
        observer_nodes = marker.get("observer_nodes", set())
        if source_emit is not None:
            total_source_events += 1
        total_receipts += len(observer_nodes)

        if source_emit is not None and observer is not None:
            span = round(float(observer - source_emit), 3)
            end_to_end_vals.append(span)
            if strategy_name == "direct":
                downstream_vals.append(span)
            elif beacon2 is not None:
                downstream_vals.append(round(float(observer - beacon2), 3))
        if strategy_name != "direct" and source_emit is not None and beacon2 is not None:
            relay_cell_vals.append(round(float(beacon2 - source_emit), 3))

        has_observer = bool(observer_nodes)
        all_observers = expected_observers > 0 and len(observer_nodes) >= expected_observers
        if has_observer:
            observed_any += 1
            if all_observers:
                observed_all += 1
            else:
                partial_observed += 1
            if source_emit is not None and observer is not None and observer-source_emit <= deadline_ms:
                seen_before_deadline += 1
            elif source_emit is not None and observer is not None:
                late_observed += 1
        elif strategy_name != "direct" and beacon2 is not None:
            beacon2_unobserved += 1
        elif strategy_name != "direct" and source_emit is not None:
            relay_failed_before_beacon2 += 1

    denom = total_emitted or 1
    delivery = {
        "observer_receipt_rate": observed_any / denom,
        "all_observers_receipt_rate": observed_all / denom,
        "end_to_end_success_rate": observed_any / denom,
        "seen_before_deadline_ratio": seen_before_deadline / denom,
        "partial_receipt_rate": partial_observed / denom,
        "drop_rate": max(total_emitted - observed_any, 0) / denom,
        "late_receipt_rate": late_observed / denom,
    }
    failures = {
        "source_send_failed": source_send_failed,
        "relay_path_failed_before_beacon2": relay_failed_before_beacon2,
        "beacon2_accepted_but_unobserved": beacon2_unobserved,
        "partially_observed": partial_observed,
        "fully_observed": observed_all,
        "observed_after_deadline": late_observed,
        "total_emitted": total_emitted,
        "total_dropped": max(total_emitted - observed_any, 0),
    }
    event_summary = {
        "total_source_events": total_source_events,
        "total_observer_receipts": total_receipts,
    }
    metrics = {
        "latency": {
            "relay_cell_overhead_ms": _null_percentiles() if strategy_name == "direct" else _percentile_set(relay_cell_vals),
            "downstream_mesh_ms": _percentile_set(downstream_vals),
            "end_to_end_ms": _percentile_set(end_to_end_vals),
        },
        "delivery": delivery,
        "failures": failures,
    }
    return metrics, failures, event_summary


def analyze_relay_model_run(run_dir: Path) -> list[dict[str, Any]]:
    """Analyze one relay-aware simctl run directory into per-strategy relay-model summaries."""
    run_dir = Path(run_dir)
    manifest = _read_json(run_dir / "manifest.json")
    strategy_root = run_dir / "strategies"
    if not strategy_root.exists():
        raise RelayModelAnalysisError(f"strategies directory not found: {strategy_root}")

    summaries: list[dict[str, Any]] = []
    for strategy_dir in sorted(p for p in strategy_root.iterdir() if p.is_dir()):
        run_yaml = strategy_dir / "run.yaml"
        if not run_yaml.exists():
            continue
        cfg = _load_yaml(run_yaml)
        strategy = cfg.get("strategy") or {}
        strategy_name = strategy.get("name")
        if not isinstance(strategy_name, str) or strategy_name not in _REFERENCE_SCENARIO_BY_MODE:
            continue

        trace_name = str(((cfg.get("simulation") or {}).get("trace_file") or "trace.bctrace"))
        trace_path = _locate_trace(run_dir, strategy_dir, trace_name=trace_name)
        header, events = _read_trace(trace_path)
        path_class = header.get("path_class")
        if not isinstance(path_class, str) or not path_class:
            raise RelayModelAnalysisError(f"trace header missing path_class for strategy {strategy_name}")

        workload = cfg.get("workload") or {}
        total_emitted = int(workload.get("num_messages") or 0)
        duration_s = int(round(float(workload.get("stop_time_minutes") or 0) * 60))
        roles = (cfg.get("relay_model") or {}).get("roles") or {}
        observer_nodes = roles.get("observer") or []
        expected_observers = len(observer_nodes) if isinstance(observer_nodes, list) else 0
        markers, relay_event_count = _collect_relay_markers(events)
        metrics, failures, event_summary = _build_delivery_and_failures(
            strategy_name,
            markers,
            total_emitted=total_emitted,
            expected_observers=expected_observers,
            deadline_ms=RELAY_MODEL_DEADLINE_MS,
        )
        event_summary["total_merged_events"] = relay_event_count
        scenario = _relay_model_strategy_to_scenario(strategy_name)

        summary = {
            "run_id": f"{run_dir.name}-{strategy_name}",
            "scenario": scenario,
            "path_class": path_class,
            "timestamp": manifest.get("completed_at") or manifest.get("started_at"),
            "topology": _build_topology_block(header, path_class),
            "config": {
                "deadline_ms": RELAY_MODEL_DEADLINE_MS,
                "seconds_per_slot": RELAY_MODEL_SECONDS_PER_SLOT,
                "duration_s": duration_s,
                "run_count": total_emitted,
            },
            "clock_sync": None,
            "metrics": metrics,
            "receipts": {
                "observer_backed": True,
                "observer_regions": [],
                "total_receipts": event_summary["total_observer_receipts"],
                "matched_messages": int(metrics["delivery"]["observer_receipt_rate"] * total_emitted),
                "receipt_files": [],
            },
            "event_summary": event_summary,
            "dry_run": False,
            "comparison": {
                "modeled_mode": strategy_name,
                "modeled_only": True,
                "caveats": [RELAY_MODEL_DIRECT_MODE_CAVEAT] if strategy_name == "direct" else ["modeled-only: relay-aware simulation, not real relay runtime evidence"],
            },
        }
        summaries.append(summary)

    if not summaries:
        raise RelayModelAnalysisError(f"no relay-model strategies found in {run_dir}")
    return summaries
