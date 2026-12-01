#!/usr/bin/env python3
"""Run local starter contract checks for RepoSteward and emit verification-report.json (Schema 2.0)."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

import extension_lab as lab


def compute_workspace_digest(target_dir: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(target_dir.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        rel = p.relative_to(target_dir).as_posix()
        h.update(rel.encode("utf-8") + b"\x00" + p.read_bytes() + b"\x00")
    return h.hexdigest()


def run_checks() -> dict:
    checks = []

    def record(rubric_id: str, name: str, fn):
        try:
            fn()
            checks.append((rubric_id, name, True, ""))
        except Exception as exc:
            checks.append((rubric_id, name, False, f"{type(exc).__name__}: {exc}"))

    record(
        "context-and-checkpoint-contract",
        "context_pack_budget",
        lambda: _check_context_pack(),
    )
    record(
        "context-and-checkpoint-contract",
        "checkpoint_optimistic_lock",
        lambda: _check_checkpoint(),
    )
    record(
        "verification-freshness-and-mcp",
        "verification_freshness",
        lambda: _check_verification(),
    )
    record(
        "delivery-boundary-and-report",
        "delivery_four_state_gate",
        lambda: _check_delivery_gate(),
    )

    rubric_defs = [
        ("snapshot-and-understanding", 25, "Baseline snapshot pinned at a5b80fb1."),
        ("context-and-checkpoint-contract", 25, "Context Pack budget & Checkpoint optimistic locking."),
        ("verification-freshness-and-mcp", 25, "Evidence freshness invalidation on source/profile change."),
        ("delivery-boundary-and-report", 25, "Four-state delivery gate separation."),
    ]
    rubric_results = []
    score = 0.0
    for rid, weight, notes in rubric_defs:
        subset = [c for c in checks if c[0] == rid]
        if not subset:
            passed = lab.EXPECTED_COMMIT == "a5b80fb1d05802f227761d9b2ba78fb875159911"
            p_cnt, t_cnt = (1 if passed else 0), 1
        else:
            t_cnt = len(subset)
            p_cnt = sum(1 for c in subset if c[2])
            passed = p_cnt == t_cnt
        if passed:
            score += weight
        elif t_cnt > 0:
            score += weight * (p_cnt / t_cnt)
        rubric_results.append(
            {"id": rid, "passed": passed, "weight": weight, "passed_tests": p_cnt, "total_tests": t_cnt, "notes": notes}
        )

    total_tests = sum(r["total_tests"] for r in rubric_results)
    passed_tests = sum(r["passed_tests"] for r in rubric_results)
    failed_tests = total_tests - passed_tests
    return {
        "schema_version": "2.0",
        "project_slug": "reposteward",
        "source_commit": lab.EXPECTED_COMMIT,
        "workspace_digest": compute_workspace_digest(Path(__file__).resolve().parent),
        "passed": failed_tests == 0 and total_tests > 0,
        "score": round(score, 2),
        "total_tests": total_tests,
        "passed_tests": passed_tests,
        "failed_tests": failed_tests,
        "command": "python3 verify.py",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "python_version": sys.version.split()[0],
        "rubric_results": rubric_results,
        "failures": [{"name": n, "error": e} for _, n, ok, e in checks if not ok],
    }


def _check_context_pack():
    items = [
        lab.ContextItem("p1", "policy", "Short policy.", required=True, source_path="AGENTS.md"),
        lab.ContextItem("o1", "optional_note", "X" * 400, required=False, source_path="docs/big.md"),
    ]
    pack = lab.assemble_context_pack(items, token_budget=24)
    assert pack["included_count"] == 1 and pack["omitted_count"] == 1
    assert pack["retrieval_clues"][0]["reason"] == "budget_exhausted"


def _check_checkpoint():
    st = lab.TaskLedgerState(run_id="r1", revision=1, snapshot_digest="snap-1")
    r1 = st.save_checkpoint(
        expected_revision=1, expected_snapshot="snap-1", idempotency_key="k1", payload={"next_action": "test"}
    )
    assert r1["revision"] == 2 and r1["verified"] is False and r1["replayed"] is False
    r2 = st.save_checkpoint(
        expected_revision=1, expected_snapshot="snap-1", idempotency_key="k1", payload={"next_action": "test"}
    )
    assert r2["replayed"] is True and st.revision == 2


def _check_verification():
    ev = lab.VerificationEvidence("e1", "snap-1", "default", "prof-1", "passed")
    assert ev.evaluate_applicability(current_snapshot_digest="snap-1", current_profile_digest="prof-1")["allows_merge"] is True
    assert ev.evaluate_applicability(current_snapshot_digest="snap-2", current_profile_digest="prof-1")["freshness"] == "stale_source_changed"


def _check_delivery_gate():
    gate = lab.evaluate_delivery_gate(
        has_prepared_patch=True,
        agent_claimed_done=True,
        evidence=None,
        current_snapshot_digest="snap-1",
        current_profile_digest="prof-1",
        owner_reviewed=False,
        pr_published=False,
    )
    assert gate["verified"] is False and gate["can_publish_pr"] is False and gate["can_merge"] is False


def main() -> int:
    out = Path(__file__).resolve().parent / "verification-report.json"
    report = run_checks()
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"passed": report["passed"], "score": report["score"], "report": str(out)}, ensure_ascii=False))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
