#!/usr/bin/env python3
"""Starter extension contract bridge & automated verification runner for RepoSteward.

Imports learner TODO implementations from starter/extension_lab.py and verification
logic from starter/verify.py so tests/test_reposteward_contracts.py runs cleanly
against starter/ without requiring reference/.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
from typing import Any, Dict, Optional, Tuple

_HERE = Path(__file__).resolve().parent


def _load_sibling(mod_name: str, filename: str):
    file_path = _HERE / filename
    spec = importlib.util.spec_from_file_location(mod_name, str(file_path))
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load sibling module {file_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


_lab = _load_sibling("reposteward_starter_extension_lab", "extension_lab.py")
_verify = _load_sibling("reposteward_starter_verify", "verify.py")

EXPECTED_COMMIT = _lab.EXPECTED_COMMIT
EXPECTED_MCP_TOOLS = _lab.EXPECTED_MCP_TOOLS
canonical_digest = _lab.canonical_digest
ContextBudgetOverflowError = _lab.ContextBudgetOverflowError
ContextItem = _lab.ContextItem
assemble_context_pack = _lab.assemble_context_pack
OptimisticConflictError = _lab.OptimisticConflictError
TaskLedgerState = _lab.TaskLedgerState
VerificationEvidence = _lab.VerificationEvidence
evaluate_delivery_gate = _lab.evaluate_delivery_gate

EXPECTED_MIN_TESTS = _verify.EXPECTED_MIN_TESTS
RUBRIC_SPECS = _verify.RUBRIC_SPECS
resolve_target = _verify.resolve_target
compute_workspace_digest = _verify.compute_workspace_digest
parse_pytest_verbose_results = _verify.parse_pytest_verbose_results
run_verification = _verify.run_verification
main = _verify.main

REQUIRED_SNAPSHOT_FILES: Tuple[str, ...] = (
    "README.zh-CN.md",
    "docs/source-layout.zh-CN.md",
    "src/reposteward/cli.py",
    "src/reposteward/core/capabilities.py",
    "src/reposteward/projects/understanding.py",
    "src/reposteward/tasks/external.py",
    "src/reposteward/context/pack.py",
    "src/reposteward/context/budget.py",
    "src/reposteward/storage/store.py",
    "src/reposteward/verification/external.py",
    "src/reposteward/integrations/mcp.py",
    "src/reposteward/web/workbench.py",
    "src/reposteward/workflows/pipeline.py",
)


def resolve_snapshot_dir() -> Optional[Path]:
    """Locate the self-contained read-only RepoSteward snapshot directory inside the project."""
    project_root = _HERE.parent
    local_snapshot = project_root / "snapshot"
    if local_snapshot.is_dir():
        return local_snapshot
    return None


def inspect_mcp_contract(snapshot_dir: Path) -> Dict[str, Any]:
    """Verify the 7 MCP tool declarations inside the RepoSteward snapshot."""
    mcp_path = snapshot_dir / "src/reposteward/integrations/mcp.py"
    text = mcp_path.read_text(encoding="utf-8")
    found = [tool for tool in EXPECTED_MCP_TOOLS if f'"{tool}":' in text]
    has_scoped_bridge = "class ScopedBridge:" in text
    has_no_write_understanding = "never scans, executes project code or writes from MCP" in text
    return {
        "mcp_file_exists": mcp_path.is_file(),
        "found_tools": found,
        "missing_tools": [t for t in EXPECTED_MCP_TOOLS if t not in found],
        "has_scoped_bridge": has_scoped_bridge,
        "understanding_read_only_boundary": has_no_write_understanding,
    }


if __name__ == "__main__":
    raise SystemExit(main())
