#!/usr/bin/env python3
"""Run automated verification checks for reposteward and emit verification-report.json (Schema 2.0)."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Dict, List, Optional, Tuple

PROJECT_SLUG = "reposteward"
TEST_FILENAME = "test_reposteward_contracts.py"
EXPECTED_COMMIT = "a5b80fb1d05802f227761d9b2ba78fb875159911"
EXPECTED_MIN_TESTS = 12
VALID_TARGETS = ("starter", "reference")

RUBRIC_SPECS: List[Tuple[str, int, str, Tuple[str, ...]]] = [
    (
        "snapshot-and-understanding",
        25,
        "RepoSteward baseline commit files and understanding boundaries verified.",
        ("snapshot", "understanding"),
    ),
    (
        "context-and-checkpoint-contract",
        25,
        "Context Pack budget overflow/clipping and Checkpoint optimistic locking verified.",
        ("context_pack", "checkpoint"),
    ),
    (
        "verification-freshness-and-mcp",
        25,
        "Evidence freshness invalidation, MCP 7-tool contracts, and A2A/Operation API invariants verified.",
        ("verification_freshness", "mcp", "a2a"),
    ),
    (
        "delivery-boundary-and-report",
        25,
        "Issue-to-PR four-fact separation, benchmark/maintenance contracts, and report schema verified.",
        ("delivery_gate", "verify_extension", "benchmark", "maintenance"),
    ),
]


def resolve_target(target: Optional[str] = None) -> str:
    raw = target if target is not None else os.environ.get("MOYUAN_TEST_TARGET", "starter")
    name = str(raw).strip().lower() or "starter"
    if name not in VALID_TARGETS:
        raise ValueError(
            f"Unsupported verification target {raw!r}; expected one of {VALID_TARGETS}."
        )
    return name


def compute_workspace_digest(target_dir: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(target_dir.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        rel = p.relative_to(target_dir).as_posix()
        h.update(rel.encode("utf-8") + b"\x00" + p.read_bytes() + b"\x00")
    return h.hexdigest()


def parse_pytest_verbose_results(stdout_text: str) -> Tuple[Dict[str, str], int]:
    """Parse pytest -v output into ({test_name: PASSED|FAILED|ERROR}, skipped_count)."""
    results: Dict[str, str] = {}
    skipped_count = 0
    for line in stdout_text.splitlines():
        m = re.search(r"::(test_[A-Za-z0-9_]+)\s+(PASSED|FAILED|ERROR|SKIPPED)", line)
        if not m:
            continue
        name, status = m.group(1), m.group(2)
        if status == "SKIPPED":
            skipped_count += 1
        elif name not in results or results[name] == "PASSED":
            results[name] = status
    return results, skipped_count


def run_verification(output_path: Path, target: Optional[str] = None) -> dict:
    target_name = resolve_target(target)
    project_root = Path(__file__).resolve().parent.parent
    target_dir = project_root / target_name
    tests_dir = project_root / "tests"

    if not target_dir.is_dir():
        raise FileNotFoundError(
            f"Target directory not found for target={target_name!r}: {target_dir}. "
            "Starter ZIP packages only include starter/; run with --target starter "
            "or without MOYUAN_TEST_TARGET=reference."
        )
    if not tests_dir.is_dir():
        raise FileNotFoundError(f"Tests directory not found: {tests_dir}")

    test_file = tests_dir / TEST_FILENAME
    cmd = [sys.executable, "-m", "pytest", str(test_file), "-v", "--tb=short"]
    env = {
        **os.environ,
        "MOYUAN_TEST_TARGET": target_name,
        "MOYUAN_IN_VERIFY": "1",
    }
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=str(project_root), env=env)
    combined_out = (proc.stdout or "") + "\n" + (proc.stderr or "")

    case_statuses, _skipped_count = parse_pytest_verbose_results(combined_out)
    if case_statuses:
        passed_count = sum(1 for st in case_statuses.values() if st == "PASSED")
        failed_count = sum(1 for st in case_statuses.values() if st == "FAILED")
        error_count = sum(1 for st in case_statuses.values() if st == "ERROR")
        collected_tests = passed_count + failed_count + error_count
    else:
        passed_count = 0
        failed_count = 0
        err_match = re.search(r"(\d+)\s+errors?", combined_out)
        error_count = int(err_match.group(1)) if err_match else (0 if proc.returncode == 0 else 1)
        collected_tests = 0

    total_tests = collected_tests
    all_passed = (
        proc.returncode == 0
        and error_count == 0
        and failed_count == 0
        and collected_tests >= EXPECTED_MIN_TESTS
        and passed_count == collected_tests
    )

    rubric_results = []
    weighted_score = 0.0
    for rid, weight, notes, keywords in RUBRIC_SPECS:
        if collected_tests == 0:
            r_total = 0
            r_passed = 0
            r_ok = False
        else:
            matched = [
                st == "PASSED"
                for name, st in case_statuses.items()
                if any(k in name for k in keywords)
            ]
            r_total = len(matched)
            r_passed = sum(1 for ok in matched if ok)
            r_ok = r_total > 0 and r_passed == r_total
            if r_ok:
                weighted_score += float(weight)
            elif r_total > 0:
                weighted_score += float(weight) * (r_passed / r_total)
        rubric_results.append(
            {
                "id": rid,
                "passed": r_ok,
                "weight": weight,
                "passed_tests": r_passed,
                "total_tests": r_total,
                "notes": notes,
            }
        )

    if collected_tests == 0:
        score = 0.0
    else:
        if collected_tests < EXPECTED_MIN_TESTS:
            weighted_score *= collected_tests / float(EXPECTED_MIN_TESTS)
        score = round(weighted_score, 2)
        if not all_passed and score >= 100.0:
            score = min(99.99, round(100.0 * (passed_count / float(collected_tests)), 2))

    report = {
        "schema_version": "2.0",
        "project_slug": PROJECT_SLUG,
        "source_commit": EXPECTED_COMMIT,
        "target": target_name,
        "workspace_digest": compute_workspace_digest(target_dir),
        "tests_digest": compute_workspace_digest(tests_dir),
        "passed": all_passed,
        "score": score,
        "expected_min_tests": EXPECTED_MIN_TESTS,
        "collected_tests": collected_tests,
        "total_tests": total_tests,
        "passed_tests": passed_count,
        "failed_tests": failed_count,
        "error_tests": error_count,
        "command": " ".join(cmd),
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "python_version": sys.version.split()[0],
        "rubric_results": rubric_results,
        "stdout_tail": combined_out.strip().splitlines()[-15:],
    }
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return report


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=f"Run automated verification checks for {PROJECT_SLUG} (Schema 2.0)."
    )
    parser.add_argument(
        "output_pos",
        nargs="?",
        default=None,
        help="Optional report output path (backwards-compatible positional argument).",
    )
    parser.add_argument(
        "--target",
        default=None,
        help="Verification target: starter (default) or reference.",
    )
    parser.add_argument(
        "--output",
        "-o",
        dest="output_opt",
        default=None,
        help="Output JSON report path.",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.output_opt and args.output_pos:
        print("ERROR: specify either positional output path or --output, not both.", file=sys.stderr)
        return 2

    try:
        target_name = resolve_target(args.target)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    chosen_output = args.output_opt or args.output_pos
    if chosen_output:
        out = Path(chosen_output).resolve()
    else:
        default_filename = (
            "verification-report.json"
            if target_name == "starter"
            else "verification-report.reference.json"
        )
        out = (Path.cwd() / default_filename).resolve()

    try:
        report = run_verification(out, target=target_name)
    except FileNotFoundError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(
        json.dumps(
            {
                "passed": report["passed"],
                "score": report["score"],
                "target": report["target"],
                "report": str(out),
            },
            ensure_ascii=False,
        )
    )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
