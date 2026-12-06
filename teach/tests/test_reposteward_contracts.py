from __future__ import annotations

import ast
import importlib.util
import json
import os
from pathlib import Path
import sys

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TARGET_NAME = os.environ.get("MOYUAN_TEST_TARGET", "starter").strip().lower()
if TARGET_NAME not in ("starter", "reference"):
    raise RuntimeError(
        f"Invalid MOYUAN_TEST_TARGET={TARGET_NAME!r}; expected 'starter' or 'reference'."
    )
TARGET_DIR = PROJECT_ROOT / TARGET_NAME
if not TARGET_DIR.is_dir():
    raise FileNotFoundError(
        f"Target directory not found for MOYUAN_TEST_TARGET={TARGET_NAME!r}: {TARGET_DIR}. "
        "Starter ZIP packages only include starter/; run without MOYUAN_TEST_TARGET=reference."
    )

_spec = importlib.util.spec_from_file_location(
    f"reposteward_{TARGET_NAME}_verify_extension",
    str(TARGET_DIR / "verify_extension.py"),
)
assert _spec is not None and _spec.loader is not None
ext = importlib.util.module_from_spec(_spec)
sys.modules[f"reposteward_{TARGET_NAME}_verify_extension"] = ext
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


@pytest.mark.skipif(
    os.environ.get("MOYUAN_IN_VERIFY") == "1",
    reason="Skip nested verify execution inside verify subprocess to prevent recursion.",
)
def test_verify_extension_callable(tmp_path):
    assert callable(ext.run_verification)
    report_path = tmp_path / "report.json"
    report = ext.run_verification(report_path, target=TARGET_NAME)
    assert report_path.is_file()
    loaded = json.loads(report_path.read_text(encoding="utf-8"))
    assert loaded == report
    assert loaded["schema_version"] == "2.0"
    assert loaded["project_slug"] == "reposteward"
    assert loaded["target"] == TARGET_NAME

    ws_digest = loaded["workspace_digest"]
    tests_digest = loaded["tests_digest"]
    assert len(ws_digest) == 64 and all(c in "0123456789abcdef" for c in ws_digest)
    assert len(tests_digest) == 64 and all(c in "0123456789abcdef" for c in tests_digest)
    assert ws_digest == ext.compute_workspace_digest(TARGET_DIR)
    assert tests_digest == ext.compute_workspace_digest(PROJECT_ROOT / "tests")

    assert loaded["expected_min_tests"] == 12
    assert loaded["collected_tests"] == loaded["total_tests"]
    assert loaded["collected_tests"] >= loaded["expected_min_tests"]
    assert (
        loaded["passed_tests"] + loaded["failed_tests"] + loaded["error_tests"]
        == loaded["collected_tests"]
    )
    expected_passed = (
        loaded["failed_tests"] == 0
        and loaded["error_tests"] == 0
        and loaded["collected_tests"] >= loaded["expected_min_tests"]
        and loaded["passed_tests"] == loaded["collected_tests"]
    )
    assert loaded["passed"] is expected_passed
    assert sum(r["weight"] for r in loaded["rubric_results"]) == 100
    assert 0.0 <= loaded["score"] <= 100.0
    if loaded["passed"]:
        assert loaded["score"] == 100.0
        assert all(r["passed"] for r in loaded["rubric_results"])
    else:
        assert loaded["score"] < 100.0
    if TARGET_NAME == "reference":
        assert loaded["passed"] is True
        assert loaded["score"] == 100.0


def _load_snapshot_module(module_name: str, rel_path: str):
    snap = ext.resolve_snapshot_dir()
    assert snap is not None
    target = snap / rel_path
    assert target.is_file(), f"Missing snapshot module: {rel_path}"
    spec = importlib.util.spec_from_file_location(module_name, str(target))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_a2a_server_reports_and_operation_api_boundary_invariants():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None

    server_text = (snap / "src/reposteward/integrations/a2a/server.py").read_text(encoding="utf-8")
    assert 'parsed.hostname != "127.0.0.1"' in server_text
    assert "len(token) < 43" in server_text
    assert "hmac.compare_digest" in server_text
    assert "CapacityLimiter(8)" in server_text
    assert "len(data) > 64000" in server_text
    assert "docs_url=None, redoc_url=None, openapi_url=None" in server_text
    assert 'actions=("assistance.understanding",)' in server_text

    reports_text = (snap / "src/reposteward/integrations/a2a/reports.py").read_text(encoding="utf-8")
    assert "class ReportAgent:" in reports_text
    assert '"developmentTaskCompleted": False' in reports_text
    assert 'value["action"] != "assistance.understanding"' in reports_text
    assert "260_000" in reports_text
    assert "hashlib.sha256" in reports_text
    assert "ParseDict(value, AgentCard())" in reports_text
    assert "ParseDict(value, Task())" in reports_text
    assert "ParseDict(result, ListTasksResponse())" in reports_text

    op_api = _load_snapshot_module(
        "reposteward_snapshot_operation_api",
        "src/reposteward/integrations/operation_api.py",
    )
    branches = op_api.OPERATION_SCHEMA["oneOf"]
    by_action = {b["properties"]["action"]["const"]: b for b in branches}
    assert set(by_action) == {
        "start_verification",
        "start_understanding",
        "get",
        "list",
        "wait",
        "cancel",
        "reconcile",
    }
    assert all(b.get("additionalProperties") is False for b in branches)
    assert set(by_action["start_verification"]["required"]) == {
        "action",
        "run_id",
        "profile",
        "expected_revision",
        "expected_snapshot",
        "idempotency_key",
    }
    for action in ("cancel", "reconcile"):
        assert set(by_action[action]["required"]) == {
            "action",
            "operation_id",
            "expected_revision",
            "idempotency_key",
        }
    assert by_action["wait"]["properties"]["timeout"]["maximum"] == 30


def test_evaluation_benchmark_and_handoff_gold_contract_invariants():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None

    bench_text = (snap / "src/reposteward/evaluation/benchmark.py").read_text(encoding="utf-8")
    assert 'BENCHMARK_CATEGORIES = ("safety", "context", "management", "recovery", "scale")' in bench_text
    assert "MIN_REPEATS = 2" in bench_text
    assert "MAX_REPEATS = 20" in bench_text
    assert '"timing_compared": False' in bench_text
    assert '"harness_invoked": False' in bench_text
    assert '"network_access": False' in bench_text
    assert '"public_write": False' in bench_text

    handoff_text = (snap / "src/reposteward/evaluation/handoff_benchmark.py").read_text(encoding="utf-8")
    assert '"model_quality_measured": False' in handoff_text
    assert '"human_handoff_minutes": None' in handoff_text

    tree = ast.parse(handoff_text)
    observer_keys = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "OBSERVERS" and isinstance(node.value, ast.Dict):
                    observer_keys = [ast.literal_eval(k) for k in node.value.keys if k is not None]
    assert observer_keys is not None and len(observer_keys) == 7

    gold = json.loads(
        (snap / "src/reposteward/data/handoff-gold-v1.json").read_text(encoding="utf-8")
    )
    assert gold["schema_version"] == 1
    assert set(gold["cases"]) == set(observer_keys)

    manifest = json.loads(
        (snap / "src/reposteward/data/benchmark-scenarios-v1.json").read_text(encoding="utf-8")
    )
    assert manifest["schema_version"] == 1
    assert manifest["categories"] == ["safety", "context", "management", "recovery", "scale"]
    scenario_ids = [s["id"] for s in manifest["scenarios"]]
    assert len(scenario_ids) == len(set(scenario_ids)) == 20
    for case in observer_keys:
        prefix = "recovery" if case == "interrupted_checkpoint" else "context"
        assert f"{prefix}.handoff_{case}" in scenario_ids


def test_maintenance_batch_scheduler_and_capacity_governance_invariants():
    snap = ext.resolve_snapshot_dir()
    assert snap is not None

    batch = _load_snapshot_module(
        "reposteward_snapshot_batch",
        "src/reposteward/maintenance/batch.py",
    )
    sha_a, sha_b = "a" * 40, "b" * 40
    snapshot = {
        "repository": "owner/repo",
        "snapshot_digest": "d" * 64,
        "complete": True,
        "pull_requests": [
            {"number": 1, "facts_complete": True, "draft": False, "head_branch": "b1", "base_branch": "main", "head_sha": sha_a, "base_sha": sha_b},
            {"number": 2, "facts_complete": True, "draft": False, "head_branch": "b2", "base_branch": "main", "head_sha": sha_a, "base_sha": sha_b},
            {"number": 3, "facts_complete": True, "draft": True, "head_branch": "b3", "base_branch": "main", "head_sha": sha_a, "base_sha": sha_b},
            {"number": 4, "facts_complete": True, "draft": False, "head_branch": "b4", "base_branch": "main", "head_sha": sha_a, "base_sha": sha_b},
        ],
        "overlaps": [{"left": 1, "right": 2}],
    }
    dep_plan = {
        "repository": "owner/repo",
        "portfolio_snapshot_digest": "d" * 64,
        "plan_digest": "e" * 64,
        "complete": True,
        "suggested_merge_order": [1, 2, 3, 4],
        "ready_blockers": {},
        "authoritative_edges": [{"pull_number": 4, "dependency_number": 3, "status": "open"}],
    }
    runs = [
        {
            "id": f"run-{n}",
            "issue_number": n,
            "status": "submitted",
            "details": {
                "pr_url": f"github.example/owner/repo/pull/{n}",
                "branch": f"b{n}",
                "base_branch": "main",
                "commit_sha": sha_a,
                "base_commit": sha_b,
            },
        }
        for n in (1, 2, 3, 4)
    ]

    plan = batch.build_batch_plan(snapshot, dep_plan, runs, wip_limit=3, max_parallel=2)
    assert plan["queue_order"] == [1, 2]
    assert plan["parallel_sets"] == [[1], [2]]
    assert plan["overlap_groups"] == [[1, 2]]
    assert plan["overlap_is_authoritative"] is False
    assert plan["wip"]["over_limit"] is True
    assert "pull_is_draft" in plan["blocked_pull_requests"]["3"]
    assert "dependency_prerequisite_not_runnable:#3" in plan["blocked_pull_requests"]["4"]
    assert len(plan["batch_digest"]) == 64

    stale_dep_plan = {**dep_plan, "portfolio_snapshot_digest": "0" * 64}
    with pytest.raises(ValueError, match="different portfolio snapshots"):
        batch.build_batch_plan(snapshot, stale_dep_plan, runs, wip_limit=3, max_parallel=2)

    capacity_text = (snap / "src/reposteward/maintenance/capacity.py").read_text(encoding="utf-8")
    assert "CAPACITY_DETAILS_LIMIT = 20" in capacity_text
    assert "def effective_capacity_limit(" in capacity_text
    assert "min(global_limit, repository_limit)" in capacity_text
    assert "def effective_diff_line_limit(" in capacity_text
    assert "def pull_request_capacity(" in capacity_text
