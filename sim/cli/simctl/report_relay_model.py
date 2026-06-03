"""Generate relay-model summary.json and report.md artifacts from relay-aware simctl runs."""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from simctl.analyze import RelayModelAnalysisError, analyze_relay_model_run
from simctl.manifest import write_json_atomic

MODELED_MODE_ORDER = ["direct", "ohttp-relay-model", "masque-relay-model"]
REFERENCE_SCENARIO_BY_MODE = {
    "direct": "direct",
    "ohttp-relay-model": "ohttp",
    "masque-relay-model": "masque",
}
REFERENCE_SCENARIO_ORDER = [REFERENCE_SCENARIO_BY_MODE[mode] for mode in MODELED_MODE_ORDER]
PATH_CLASS_ORDER = ["A", "B", "C"]
SWEEP_BUNDLE_KIND = "relay-model-latest-precursor-bundle"
MODELED_ONLY_CAVEAT = "modeled-only: relay-aware simulation, not real relay runtime evidence"
PINNED_REFERENCE_CAVEAT = "pinned synthesized reference set"


@dataclass
class ReportBundle:
    summary: dict[str, Any]
    report_md: str


def load_reference_index(reference_dir: Path) -> dict[tuple[str, str], dict[str, Any]]:
    reference_dir = Path(reference_dir)
    if not reference_dir.exists() or not reference_dir.is_dir():
        raise ValueError(f"pinned reference directory is missing: {reference_dir}")

    summary_files = sorted(reference_dir.rglob("summary.json"))
    if not summary_files:
        raise ValueError(f"pinned reference directory has no summary.json files: {reference_dir}")

    index: dict[tuple[str, str], dict[str, Any]] = {}
    for summary_path in summary_files:
        with open(summary_path, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            raise ValueError(f"reference summary must be a JSON object: {summary_path}")

        scenario = data.get("scenario")
        path_class = data.get("path_class")
        if not isinstance(scenario, str) or not isinstance(path_class, str):
            raise ValueError(f"reference summary missing scenario/path_class: {summary_path}")

        context = {
            "scenario": scenario,
            "path_class": path_class,
            "topology": data.get("topology"),
            "config": data.get("config"),
            "source_path": str(summary_path),
        }

        by_path_class = data.get("by_path_class")
        if path_class == "all":
            if not isinstance(by_path_class, dict) or not by_path_class:
                raise ValueError(
                    f"reference summary with path_class=all must expose by_path_class metrics: {summary_path}"
                )
            for cls, entry in by_path_class.items():
                if not isinstance(entry, dict) or not isinstance(entry.get("metrics"), dict):
                    raise ValueError(f"reference summary missing by_path_class.{cls}.metrics: {summary_path}")
                key = (scenario, cls)
                if key in index:
                    raise ValueError(f"duplicate reference summary for {scenario}/{cls}: {summary_path}")
                index[key] = {"metrics": entry["metrics"], "context": context}
            continue

        metrics = data.get("metrics")
        if not isinstance(metrics, dict):
            raise ValueError(f"reference summary missing top-level metrics: {summary_path}")
        key = (scenario, path_class)
        if key in index:
            raise ValueError(f"duplicate reference summary for {scenario}/{path_class}: {summary_path}")
        index[key] = {"metrics": metrics, "context": context}

    if not index:
        raise ValueError(f"pinned reference directory produced no normalized scenario/path_class entries: {reference_dir}")
    return index


def _delta_triplet(modeled: Any, reference: Any, unit_key: str) -> dict[str, Any]:
    if modeled is None or reference is None:
        return {"modeled": modeled, "reference": reference, unit_key: None}
    return {"modeled": modeled, "reference": reference, unit_key: round(float(modeled) - float(reference), 3)}


def _compare_percentile_family(modeled: Any, reference: Any) -> dict[str, Any]:
    modeled = modeled or {}
    reference = reference or {}
    out: dict[str, Any] = {}
    for key in ["p50", "p75", "p90", "p95", "p99"]:
        out[key] = _delta_triplet(modeled.get(key), reference.get(key), "delta_ms")
    out["count"] = {
        "modeled": modeled.get("count"),
        "reference": reference.get("count"),
        "delta": (modeled.get("count") or 0) - (reference.get("count") or 0),
    }
    return out


def _build_comparison(summary: dict[str, Any], reference_entry: dict[str, Any]) -> dict[str, Any]:
    modeled_metrics = summary["metrics"]
    reference_metrics = reference_entry["metrics"]

    latency = {
        family: _compare_percentile_family(
            modeled_metrics.get("latency", {}).get(family),
            reference_metrics.get("latency", {}).get(family),
        )
        for family in ["relay_cell_overhead_ms", "downstream_mesh_ms", "end_to_end_ms"]
    }

    delivery = {
        key: _delta_triplet(
            modeled_metrics.get("delivery", {}).get(key),
            reference_metrics.get("delivery", {}).get(key),
            "delta_rate",
        )
        for key in [
            "observer_receipt_rate",
            "all_observers_receipt_rate",
            "end_to_end_success_rate",
            "seen_before_deadline_ratio",
            "partial_receipt_rate",
            "drop_rate",
            "late_receipt_rate",
        ]
    }

    failures = {
        key: {
            "modeled": modeled_metrics.get("failures", {}).get(key),
            "reference": reference_metrics.get("failures", {}).get(key),
            "delta": (modeled_metrics.get("failures", {}).get(key) or 0)
            - (reference_metrics.get("failures", {}).get(key) or 0),
        }
        for key in [
            "source_send_failed",
            "relay_path_failed_before_beacon2",
            "beacon2_accepted_but_unobserved",
            "partially_observed",
            "fully_observed",
            "observed_after_deadline",
            "total_emitted",
            "total_dropped",
        ]
    }

    return {
        "reference_source": {
            "kind": "synthesized",
            "path": reference_entry["context"]["source_path"],
        },
        "modeled_mode": summary["comparison"]["modeled_mode"],
        "modeled_only": True,
        "caveats": list(summary["comparison"].get("caveats", [])),
        "reference_lookup": {
            "scenario": summary["scenario"],
            "path_class": summary["path_class"],
        },
        "modeled_vs_measured": {
            "latency": latency,
            "delivery": delivery,
            "failures": failures,
        },
    }


def _render_percentile_delta_rows(family: str, family_delta: dict[str, Any]) -> list[str]:
    label = family.replace("_ms", "").replace("_", " ").title()
    rows = []
    for pct in ["p50", "p75", "p90", "p95", "p99"]:
        data = family_delta[pct]
        rows.append(
            f"| {label} {pct} | {data['modeled']} | {data['reference']} | {data['delta_ms']} |"
        )
    return rows


def render_report(summary: dict[str, Any]) -> str:
    comparison = summary.get("comparison") or {}
    lines = [
        f"# Relay-Model Report: {summary['run_id']}",
        "",
        f"- Scenario: `{summary['scenario']}`",
        f"- Path class: `{summary['path_class']}`",
        f"- Modeled mode: `{comparison.get('modeled_mode', 'unknown')}`",
        "",
        "## Caveats",
        "",
    ]
    for caveat in comparison.get("caveats", []):
        lines.append(f"- {caveat}")
    if not comparison.get("caveats"):
        lines.append("- modeled-only")

    lines.extend(
        [
            "",
            "## Aggregate Metrics",
            "",
            f"- observer_receipt_rate: {summary['metrics']['delivery']['observer_receipt_rate']}",
            f"- drop_rate: {summary['metrics']['delivery']['drop_rate']}",
            f"- end_to_end_ms.p50: {summary['metrics']['latency']['end_to_end_ms']['p50']}",
        ]
    )

    if comparison.get("modeled_vs_measured"):
        lines.extend(
            [
                "",
                "## Reference vs Modeled",
                "",
                f"Reference source: `{comparison['reference_source']['kind']}` — `{comparison['reference_source']['path']}`",
                "",
                "### Latency deltas",
                "",
                "| Metric | Modeled | Reference | Delta |",
                "|--------|---------|-----------|-------|",
            ]
        )
        for family, family_delta in comparison["modeled_vs_measured"]["latency"].items():
            lines.extend(_render_percentile_delta_rows(family, family_delta))

    return "\n".join(lines) + "\n"


def _required_reference_pairs() -> list[tuple[str, str, str]]:
    return [
        (REFERENCE_SCENARIO_BY_MODE[modeled_mode], path_class, modeled_mode)
        for path_class in PATH_CLASS_ORDER
        for modeled_mode in MODELED_MODE_ORDER
    ]


def _validate_reference_coverage(reference_index: dict[tuple[str, str], dict[str, Any]]) -> None:
    missing_pairs = [
        f"{scenario}/{path_class}"
        for scenario, path_class, _ in _required_reference_pairs()
        if (scenario, path_class) not in reference_index
    ]
    if missing_pairs:
        raise ValueError(
            "incomplete pinned reference coverage: missing " + ", ".join(missing_pairs)
        )


def _discover_sweep_run_dirs(sweep_root: Path) -> list[Path]:
    sweep_root = Path(sweep_root)
    run_dirs: list[Path] = []
    for path_class in PATH_CLASS_ORDER:
        class_dir = sweep_root / f"class-{path_class.lower()}"
        if not class_dir.exists() or not class_dir.is_dir():
            raise ValueError(f"sweep root missing class directory: {class_dir}")
        class_run_dirs = sorted(
            path
            for path in class_dir.iterdir()
            if path.is_dir() and (path / "manifest.json").exists()
        )
        if not class_run_dirs:
            raise ValueError(f"class directory has no run directories: {class_dir}")
        run_dirs.extend(class_run_dirs)
    return run_dirs


def _ordered_pair_entries(pair_entries: dict[tuple[str, str], dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        pair_entries[(scenario, path_class)]
        for path_class in PATH_CLASS_ORDER
        for scenario in REFERENCE_SCENARIO_ORDER
    ]


def render_sweep_report(summary: dict[str, Any]) -> str:
    comparison = summary.get("comparison") or {}
    coverage = summary.get("coverage") or {}
    lines = [
        "# Relay-Model Sweep Report",
        "",
        f"- Sweep root: `{summary['sweep_root']}`",
        f"- Pinned reference source: `{summary['reference_source']['kind']}` — `{summary['reference_source']['path']}`",
        f"- Pair coverage: `{coverage.get('pair_count', 0)}/{coverage.get('required_pair_count', 0)}`",
        "",
        "## Caveats",
        "",
    ]
    for caveat in comparison.get("caveats", []):
        lines.append(f"- {caveat}")
    if not comparison.get("caveats"):
        lines.append("- modeled-only")

    lines.extend(
        [
            "",
            "## Pair Results",
            "",
            "| Pair | Modeled mode | Run ID | End-to-end p50 Δ (ms) | Drop rate Δ |",
            "|------|--------------|--------|-----------------------|-------------|",
        ]
    )
    for entry in summary.get("pairs", []):
        pair_summary = entry["summary"]
        comparison_block = pair_summary["comparison"]["modeled_vs_measured"]
        lines.append(
            "| `{pair}` | `{mode}` | `{run_id}` | {end_to_end_delta} | {drop_delta} |".format(
                pair=entry["pair"],
                mode=entry["modeled_mode"],
                run_id=entry["run_id"],
                end_to_end_delta=comparison_block["latency"]["end_to_end_ms"]["p50"]["delta_ms"],
                drop_delta=comparison_block["delivery"]["drop_rate"]["delta_rate"],
            )
        )

    return "\n".join(lines) + "\n"


def build_relay_model_report_bundle(
    run_dir: Path,
    reference_dir: Path,
    *,
    strategy_name: str | None = None,
) -> ReportBundle:
    summaries = analyze_relay_model_run(run_dir)
    if strategy_name is not None:
        matches = [summary for summary in summaries if summary["comparison"]["modeled_mode"] == strategy_name]
        if not matches:
            raise ValueError(f"strategy not found in run: {strategy_name}")
        summary = matches[0]
    elif len(summaries) == 1:
        summary = summaries[0]
    else:
        available = ", ".join(summary["comparison"]["modeled_mode"] for summary in summaries)
        raise ValueError(f"multiple strategies found in run; choose one of: {available}")

    reference_index = load_reference_index(reference_dir)
    key = (summary["scenario"], summary["path_class"])
    if key not in reference_index:
        raise ValueError(
            f"missing reference summary for scenario/path_class pair {summary['scenario']}/{summary['path_class']}"
        )

    summary = json.loads(json.dumps(summary))
    summary["comparison"] = _build_comparison(summary, reference_index[key])
    report_md = render_report(summary)
    return ReportBundle(summary=summary, report_md=report_md)


def build_relay_model_sweep_report_bundle(sweep_root: Path, reference_dir: Path) -> ReportBundle:
    sweep_root = Path(sweep_root)
    reference_dir = Path(reference_dir)
    reference_index = load_reference_index(reference_dir)
    _validate_reference_coverage(reference_index)

    pair_entries: dict[tuple[str, str], dict[str, Any]] = {}
    for run_dir in _discover_sweep_run_dirs(sweep_root):
        for raw_summary in analyze_relay_model_run(run_dir):
            scenario = raw_summary["scenario"]
            path_class = raw_summary["path_class"]
            key = (scenario, path_class)
            if key in pair_entries:
                raise ValueError(
                    "duplicate modeled pair coverage for "
                    f"{scenario}/{path_class}: {pair_entries[key]['run_dir']} and {run_dir}"
                )
            if key not in reference_index:
                raise ValueError(
                    f"missing reference summary for scenario/path_class pair {scenario}/{path_class}"
                )

            summary = json.loads(json.dumps(raw_summary))
            summary["comparison"] = _build_comparison(summary, reference_index[key])
            pair_entries[key] = {
                "pair": f"{scenario}/{path_class}",
                "scenario": scenario,
                "path_class": path_class,
                "modeled_mode": summary["comparison"]["modeled_mode"],
                "run_id": summary["run_id"],
                "run_dir": str(run_dir),
                "summary": summary,
            }

    missing_pairs = [
        f"{scenario}/{path_class}"
        for scenario, path_class, _ in _required_reference_pairs()
        if (scenario, path_class) not in pair_entries
    ]
    if missing_pairs:
        raise ValueError(
            "incomplete modeled pair coverage: missing " + ", ".join(missing_pairs)
        )

    ordered_pairs = _ordered_pair_entries(pair_entries)
    summary = {
        "kind": SWEEP_BUNDLE_KIND,
        "modeled_only": True,
        "sweep_root": str(sweep_root),
        "reference_source": {
            "kind": "synthesized",
            "path": str(reference_dir),
        },
        "coverage": {
            "pair_count": len(ordered_pairs),
            "required_pair_count": len(_required_reference_pairs()),
            "path_classes": list(PATH_CLASS_ORDER),
            "reference_scenarios": list(REFERENCE_SCENARIO_ORDER),
            "modeled_modes": list(MODELED_MODE_ORDER),
        },
        "comparison": {
            "modeled_only": True,
            "caveats": [MODELED_ONLY_CAVEAT, PINNED_REFERENCE_CAVEAT],
        },
        "pairs": ordered_pairs,
    }
    return ReportBundle(summary=summary, report_md=render_sweep_report(summary))


def write_report_bundle(bundle: ReportBundle, output_dir: Path) -> None:
    output_dir = Path(output_dir)
    write_json_atomic(output_dir / "summary.json", bundle.summary)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "report.md").write_text(bundle.report_md, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Run directory containing manifest.json and traces/")
    parser.add_argument("--reference-dir", required=True, help="Pinned reference summary directory")
    parser.add_argument("--output", required=True, help="Directory to write summary.json and report.md")
    parser.add_argument("--strategy", help="Optional modeled strategy when the input run contains multiple strategies")
    args = parser.parse_args(argv)

    input_path = Path(args.input)
    if (input_path / "manifest.json").exists():
        bundle = build_relay_model_report_bundle(
            input_path,
            Path(args.reference_dir),
            strategy_name=args.strategy,
        )
    else:
        if args.strategy:
            raise ValueError("--strategy is only supported when --input points at a single run directory")
        bundle = build_relay_model_sweep_report_bundle(
            input_path,
            Path(args.reference_dir),
        )
    write_report_bundle(bundle, Path(args.output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
