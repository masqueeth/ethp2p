from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest


REPO_ROOT = Path(__file__).resolve().parents[4]
VALIDATOR = REPO_ROOT / "scripts" / "benchmark" / "matrix" / "validate_contract.py"

# This cross-component test drives the matrix contract validator, which lives in
# the companion masque-eth repository rather than in a standalone ethp2p
# checkout. Skip cleanly when it is not reachable.
pytestmark = pytest.mark.skipif(
    not VALIDATOR.exists(),
    reason="matrix contract validator not available in a standalone checkout",
)


def run_validator(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(VALIDATOR), *args],
        cwd=REPO_ROOT,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


def test_stack_summary_contract_self_test_validates_checked_in_fixtures() -> None:
    result = run_validator("--self-test")

    assert result.returncode == 0, result.stderr + result.stdout
    assert "validated" in result.stdout


def test_stack_summary_contract_self_test_rejects_invalid_mode_names() -> None:
    result = run_validator("--self-test", "--mutation", "invalid-mode")

    assert result.returncode != 0
    assert "mode" in result.stderr


def test_stack_summary_contract_self_test_rejects_invalid_boundary_labels() -> None:
    result = run_validator("--self-test", "--mutation", "invalid-boundary")

    assert result.returncode != 0
    assert "boundary_label" in result.stderr


def test_stack_summary_contract_self_test_rejects_invalid_reorder_vocabulary() -> None:
    result = run_validator("--self-test", "--mutation", "invalid-reorder")

    assert result.returncode != 0
    assert "reorder_mode" in result.stderr


def test_stack_summary_contract_self_test_rejects_missing_stack_marker_dictionary() -> None:
    result = run_validator("--self-test", "--mutation", "missing-stack-marker")

    assert result.returncode != 0
    assert "stack_boundary_markers" in result.stderr


def test_stack_summary_contract_self_test_rejects_inconsistent_stack_boundary_metadata() -> None:
    result = run_validator("--self-test", "--mutation", "invalid-stack-boundary-metadata")

    assert result.returncode != 0
    assert "boundary_label" in result.stderr


def test_stack_summary_contract_self_test_rejects_missing_relayed_stack_accept_evidence() -> None:
    result = run_validator("--self-test", "--mutation", "missing-relayed-stack-accept-evidence")

    assert result.returncode != 0
    assert "stack_beacon2_accept" in result.stderr


def test_stack_summary_contract_self_test_rejects_missing_summary_mode_coverage() -> None:
    result = run_validator("--self-test", "--mutation", "missing-summary-mode-coverage")

    assert result.returncode != 0
    assert "summary fixture mode coverage" in result.stderr
