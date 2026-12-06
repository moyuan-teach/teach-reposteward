#!/usr/bin/env python3
"""RepoSteward extension contract reference & automated verification runner."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

EXPECTED_COMMIT = "a5b80fb1d05802f227761d9b2ba78fb875159911"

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

EXPECTED_MCP_TOOLS: Tuple[str, ...] = (
    "operation",
    "understanding",
    "project",
    "context",
    "evidence",
    "checkpoint",
    "verification",
)


def canonical_digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def resolve_snapshot_dir() -> Optional[Path]:
    """Locate the self-contained read-only RepoSteward snapshot directory inside the monorepo."""
    project_root = Path(__file__).resolve().parent.parent
    local_snapshot = project_root / "snapshot"
    if local_snapshot.is_dir():
        return local_snapshot
    return None


class ContextBudgetOverflowError(RuntimeError):
    """Raised when required Context Pack materials alone exceed the token budget."""


@dataclass(frozen=True)
class ContextItem:
    item_id: str
    kind: str  # "policy" | "task_contract" | "code_source" | "optional_note"
    content: str
    required: bool
    source_path: str = ""

    @property
    def estimated_tokens(self) -> int:
        return max(1, (len(self.content.encode("utf-8")) + 3) // 4)


def assemble_context_pack(
    items: Sequence[ContextItem],
    *,
    token_budget: int,
) -> Dict[str, Any]:
    """Assemble a budgeted Context Pack: fail loudly on required overflow, drop/clip optional items."""
    if type(token_budget) is not int or token_budget < 16:
        raise ValueError("token_budget must be an integer >= 16")

    required_items = [i for i in items if i.required]
    optional_items = [i for i in items if not i.required]

    required_tokens = sum(i.estimated_tokens for i in required_items)
    if required_tokens > token_budget:
        raise ContextBudgetOverflowError(
            f"required context items need {required_tokens} tokens, exceeding budget {token_budget}"
        )

    included: List[Dict[str, Any]] = [
        {
            "item_id": i.item_id,
            "kind": i.kind,
            "required": True,
            "tokens": i.estimated_tokens,
            "source_path": i.source_path,
            "content": i.content,
            "truncated": False,
        }
        for i in required_items
    ]
    used = required_tokens
    omitted_clues: List[Dict[str, Any]] = []

    for item in optional_items:
        cost = item.estimated_tokens
        if used + cost <= token_budget:
            included.append(
                {
                    "item_id": item.item_id,
                    "kind": item.kind,
                    "required": False,
                    "tokens": cost,
                    "source_path": item.source_path,
                    "content": item.content,
                    "truncated": False,
                }
            )
            used += cost
        else:
            omitted_clues.append(
                {
                    "item_id": item.item_id,
                    "kind": item.kind,
                    "source_path": item.source_path,
                    "needed_tokens": cost,
                    "reason": "budget_exhausted",
                }
            )

    return {
        "token_budget": token_budget,
        "tokens_used": used,
        "included_count": len(included),
        "omitted_count": len(omitted_clues),
        "items": included,
        "retrieval_clues": omitted_clues,
        "pack_digest": canonical_digest(included),
    }


class OptimisticConflictError(RuntimeError):
    """Raised when expected_revision or expected_snapshot mismatches authoritative task state."""


@dataclass
class TaskLedgerState:
    """In-memory model of RepoSteward's authoritative task revision & checkpoint contract."""

    run_id: str
    revision: int
    snapshot_digest: str
    checkpoints: List[Dict[str, Any]] = field(default_factory=list)
    idempotency_index: Dict[str, Tuple[str, Dict[str, Any]]] = field(default_factory=dict)

    def save_checkpoint(
        self,
        *,
        expected_revision: int,
        expected_snapshot: str,
        idempotency_key: str,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        req_digest = canonical_digest(
            {
                "expected_revision": expected_revision,
                "expected_snapshot": expected_snapshot,
                "payload": payload,
            }
        )
        if idempotency_key in self.idempotency_index:
            prev_digest, prev_resp = self.idempotency_index[idempotency_key]
            if prev_digest != req_digest:
                raise OptimisticConflictError("idempotency_key reused with different checkpoint payload")
            return {**prev_resp, "replayed": True}

        if expected_revision != self.revision:
            raise OptimisticConflictError(
                f"revision mismatch: expected {expected_revision}, actual {self.revision}"
            )
        if expected_snapshot != self.snapshot_digest:
            raise OptimisticConflictError(
                f"snapshot mismatch: expected {expected_snapshot}, actual {self.snapshot_digest}"
            )
        if not payload.get("next_action"):
            raise ValueError("checkpoint payload requires non-empty next_action")

        self.revision += 1
        record = {
            "run_id": self.run_id,
            "revision": self.revision,
            "snapshot_digest": self.snapshot_digest,
            "payload": dict(payload),
            "verified": False,
            "grants_publication_authority": False,
            "replayed": False,
        }
        self.checkpoints.append(record)
        self.idempotency_index[idempotency_key] = (req_digest, record)
        return record


@dataclass(frozen=True)
class VerificationEvidence:
    evidence_id: str
    source_snapshot_digest: str
    profile_name: str
    profile_digest: str
    status: str  # "passed" | "failed" | "cancelled" | "unknown"

    def evaluate_applicability(
        self,
        *,
        current_snapshot_digest: str,
        current_profile_digest: str,
    ) -> Dict[str, Any]:
        if self.source_snapshot_digest != current_snapshot_digest:
            return {"applicable": False, "freshness": "stale_source_changed", "allows_merge": False}
        if self.profile_digest != current_profile_digest:
            return {"applicable": False, "freshness": "stale_profile_changed", "allows_merge": False}
        if self.status != "passed":
            return {"applicable": True, "freshness": "fresh", "allows_merge": False}
        return {"applicable": True, "freshness": "fresh", "allows_merge": True}


def evaluate_delivery_gate(
    *,
    has_prepared_patch: bool,
    agent_claimed_done: bool,
    evidence: Optional[VerificationEvidence],
    current_snapshot_digest: str,
    current_profile_digest: str,
    owner_reviewed: bool,
    pr_published: bool,
) -> Dict[str, Any]:
    """Enforce RepoSteward's strict separation between prepared, verified, published, and mergeable."""
    verified_fresh = False
    if evidence is not None:
        check = evidence.evaluate_applicability(
            current_snapshot_digest=current_snapshot_digest,
            current_profile_digest=current_profile_digest,
        )
        verified_fresh = bool(check["allows_merge"])

    can_publish_pr = has_prepared_patch and verified_fresh
    can_merge = can_publish_pr and pr_published and owner_reviewed
    blockers: List[str] = []
    if not has_prepared_patch:
        blockers.append("patch_not_prepared")
    if not verified_fresh:
        blockers.append("missing_fresh_independent_verification")
    if not pr_published:
        blockers.append("pr_not_published")
    if not owner_reviewed:
        blockers.append("missing_owner_review_attestation")

    return {
        "prepared": has_prepared_patch,
        "agent_claimed_done": agent_claimed_done,
        "verified": verified_fresh,
        "pr_published": pr_published,
        "can_publish_pr": can_publish_pr,
        "can_merge": can_merge,
        "blockers": blockers,
    }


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


def _load_sibling_verify():
    import importlib.util

    verify_path = Path(__file__).resolve().parent / "verify.py"
    spec = importlib.util.spec_from_file_location("reposteward_reference_verify", str(verify_path))
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load sibling verify module {verify_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["reposteward_reference_verify"] = mod
    spec.loader.exec_module(mod)
    return mod


_verify = _load_sibling_verify()
EXPECTED_MIN_TESTS = _verify.EXPECTED_MIN_TESTS
RUBRIC_SPECS = _verify.RUBRIC_SPECS
resolve_target = _verify.resolve_target
compute_workspace_digest = _verify.compute_workspace_digest
parse_pytest_verbose_results = _verify.parse_pytest_verbose_results
run_verification = _verify.run_verification
main = _verify.main


if __name__ == "__main__":
    raise SystemExit(main())
