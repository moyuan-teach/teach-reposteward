from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
REFERENCE_DIR = PROJECT_ROOT / "reference"

_spec = importlib.util.spec_from_file_location(
    "reposteward_verify_extension",
    str(REFERENCE_DIR / "verify_extension.py"),
)
assert _spec is not None and _spec.loader is not None
ext = importlib.util.module_from_spec(_spec)
sys.modules["reposteward_verify_extension"] = ext
_spec.loader.exec_module(ext)


def test_snapshot_contains_all_core_reposteward_modules():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None, "RepoSteward external snapshot directory must be accessible"
    missing = [rel for rel in ext.REQUIRED_SNAPSHOT_FILES if not (snap / rel).is_file()]
    assert missing == [], f"Missing snapshot files: {missing}"


def test_snapshot_store_schema_version_and_understanding_symbols():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None
    store_text = (snap / "src/reposteward/storage/store.py").read_text(encoding="utf-8")
    assert "SCHEMA_VERSION = 29" in store_text
    assert "class RunLease:" in store_text
    assert "class QueueLease:" in store_text

    understanding_text = (snap / "src/reposteward/projects/understanding.py").read_text(encoding="utf-8")
    assert "class Understanding:" in understanding_text
    assert "def render_guide(" in understanding_text


def test_context_pack_includes_all_when_budget_sufficient():
    items = [
        ext.ContextItem("policy", "policy", "Repository policy rules.", required=True, source_path="AGENTS.md"),
        ext.ContextItem("task", "task_contract", "Fix pagination offset bug.", required=True),
        ext.ContextItem("note1", "optional_note", "Optional historical PR summary.", required=False),
    ]
    pack = ext.assemble_context_pack(items, token_budget=200)
    assert pack["included_count"] == 3
    assert pack["omitted_count"] == 0
    assert pack["tokens_used"] <= 200
    assert len(pack["pack_digest"]) == 64


def test_context_pack_omits_optional_items_with_retrieval_clues_under_tight_budget():
    items = [
        ext.ContextItem("policy", "policy", "Short policy.", required=True, source_path="AGENTS.md"),
        ext.ContextItem("opt-huge", "optional_note", "X" * 400, required=False, source_path="docs/big.md"),
    ]
    pack = ext.assemble_context_pack(items, token_budget=24)
    assert pack["included_count"] == 1
    assert pack["omitted_count"] == 1
    clue = pack["retrieval_clues"][0]
    assert clue["item_id"] == "opt-huge"
    assert clue["source_path"] == "docs/big.md"
    assert clue["reason"] == "budget_exhausted"


def test_context_pack_fails_loudly_when_required_items_overflow_budget():
    items = [
        ext.ContextItem("policy", "policy", "R" * 200, required=True),
        ext.ContextItem("task", "task_contract", "T" * 200, required=True),
    ]
    with pytest.raises(ext.ContextBudgetOverflowError):
        ext.assemble_context_pack(items, token_budget=40)


def test_checkpoint_optimistic_lock_idempotency_and_no_publication_authority():
    ledger = ext.TaskLedgerState(run_id="run-01", revision=1, snapshot_digest="snap-aaa")
    payload = {
        "completed": ["scanned repo"],
        "remaining": ["add unit test"],
        "next_action": "implement pagination fix",
    }
    first = ledger.save_checkpoint(
        expected_revision=1,
        expected_snapshot="snap-aaa",
        idempotency_key="cp-key-1",
        payload=payload,
    )
    assert first["revision"] == 2
    assert first["verified"] is False
    assert first["grants_publication_authority"] is False
    assert first["replayed"] is False

    # Exact retry replays cleanly without bumping revision again.
    replay = ledger.save_checkpoint(
        expected_revision=1,
        expected_snapshot="snap-aaa",
        idempotency_key="cp-key-1",
        payload=payload,
    )
    assert replay["replayed"] is True
    assert ledger.revision == 2

    # Stale revision or changed snapshot must raise OptimisticConflictError.
    with pytest.raises(ext.OptimisticConflictError):
        ledger.save_checkpoint(
            expected_revision=1,
            expected_snapshot="snap-aaa",
            idempotency_key="cp-key-2",
            payload=payload,
        )
    with pytest.raises(ext.OptimisticConflictError):
        ledger.save_checkpoint(
            expected_revision=2,
            expected_snapshot="snap-bbb",
            idempotency_key="cp-key-3",
            payload=payload,
        )


def test_verification_freshness_invalidates_evidence_when_source_changes():
    ev = ext.VerificationEvidence(
        evidence_id="verification:0123456789abcdef0123456789abcdef",
        source_snapshot_digest="sha-v1",
        profile_name="pytest-unit",
        profile_digest="prof-v1",
        status="passed",
    )
    fresh = ev.evaluate_applicability(current_snapshot_digest="sha-v1", current_profile_digest="prof-v1")
    assert fresh["applicable"] is True
    assert fresh["allows_merge"] is True

    stale_src = ev.evaluate_applicability(current_snapshot_digest="sha-v2", current_profile_digest="prof-v1")
    assert stale_src["applicable"] is False
    assert stale_src["freshness"] == "stale_source_changed"
    assert stale_src["allows_merge"] is False

    stale_prof = ev.evaluate_applicability(current_snapshot_digest="sha-v1", current_profile_digest="prof-v2")
    assert stale_prof["applicable"] is False
    assert stale_prof["freshness"] == "stale_profile_changed"


def test_mcp_seven_tool_contract_and_read_only_understanding_boundary():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None
    result = ext.inspect_mcp_contract(snap)
    assert result["mcp_file_exists"] is True
    assert result["missing_tools"] == []
    assert len(result["found_tools"]) == 7
    assert result["has_scoped_bridge"] is True
    assert result["understanding_read_only_boundary"] is True


def test_delivery_gate_separates_agent_claim_from_independent_verification():
    # Agent claims done, patch prepared, but NO independent verification -> blocked!
    gate_unverified = ext.evaluate_delivery_gate(
        has_prepared_patch=True,
        agent_claimed_done=True,
        evidence=None,
        current_snapshot_digest="sha-v1",
        current_profile_digest="prof-v1",
        owner_reviewed=True,
        pr_published=True,
    )
    assert gate_unverified["verified"] is False
    assert gate_unverified["can_publish_pr"] is False
    assert gate_unverified["can_merge"] is False
    assert "missing_fresh_independent_verification" in gate_unverified["blockers"]

    # With fresh passing evidence + published PR + owner review -> merge allowed.
    ev = ext.VerificationEvidence("verification:abc", "sha-v1", "unit", "prof-v1", "passed")
    gate_ready = ext.evaluate_delivery_gate(
        has_prepared_patch=True,
        agent_claimed_done=True,
        evidence=ev,
        current_snapshot_digest="sha-v1",
        current_profile_digest="prof-v1",
        owner_reviewed=True,
        pr_published=True,
    )
    assert gate_ready["verified"] is True
    assert gate_ready["can_publish_pr"] is True
    assert gate_ready["can_merge"] is True
    assert gate_ready["blockers"] == []


def test_verify_extension_callable():
    assert callable(ext.run_verification)
