"""Offline pre-submission PR readiness & community-contract checker.

Inspects a local feature branch before submitting a Pull Request to your own
or an upstream open-source repository: branch discipline, diff size/scope,
test pairing, leftover debug statements, accidental secret leaks, upstream
CONTRIBUTING.md conventions (DCO / Conventional Commits), and CODEOWNERS.
"""

from __future__ import annotations

import fnmatch
import re
from pathlib import Path
from typing import Any

from reposteward.oss.git_facts import (
    ahead_behind,
    current_branch,
    detect_base_ref,
    diff_added_lines,
    diff_changed_files,
    extract_issue_numbers,
    is_working_tree_clean,
    list_commits,
    list_remotes,
    resolve_repo_root,
)

PROTECTED_BRANCH_NAMES = {"main", "master", "HEAD"}

SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "private_key",
        re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----"),
    ),
    ("github_pat", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("github_fine_grained_pat", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    ("aws_access_key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("openai_like_key", re.compile(r"\bsk-[A-Za-z0-9]{24,}\b")),
)

DEBUG_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "python_breakpoint",
        re.compile(r"\b(?:breakpoint\(\)|pdb\.set_trace\(\)|ipdb\.set_trace\(\))"),
    ),
    ("js_debugger", re.compile(r"^\s*debugger;?\s*$")),
    ("debug_console_log", re.compile(r"\bconsole\.log\(\s*['\"](?:DEBUG|debug|TODO)")),
    (
        "temp_todo_marker",
        re.compile(r"\b(?:TODO|FIXME)\s*\(\s*(?:remove|temp|hack)\s*\)", re.IGNORECASE),
    ),
)


def _read_optional(repo_root: Path, candidates: tuple[str, ...]) -> tuple[str, str]:
    for rel in candidates:
        p = repo_root / rel
        if p.is_file():
            return rel, p.read_text(encoding="utf-8", errors="ignore")
    return "", ""


def _parse_codeowners(repo_root: Path, changed_paths: list[str]) -> list[str]:
    _, text = _read_optional(
        repo_root, (".github/CODEOWNERS", "CODEOWNERS", "docs/CODEOWNERS")
    )
    if not text:
        return []
    rules: list[tuple[str, list[str]]] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        rules.append((parts[0], parts[1:]))

    owners: list[str] = []
    seen: set[str] = set()
    for rel_path in changed_paths:
        matched_owners: list[str] = []
        norm = rel_path.lstrip("/")
        for pattern, rule_owners in rules:
            pat = pattern.lstrip("/")
            if (
                pat == "*"
                or (pat.endswith("/") and norm.startswith(pat))
                or fnmatch.fnmatch(norm, pat)
                or fnmatch.fnmatch(Path(norm).name, pat)
            ):
                matched_owners = rule_owners
        for owner in matched_owners:
            if owner not in seen:
                seen.add(owner)
                owners.append(owner)
    return owners


def _detect_upstream_rules(contributing_text: str) -> dict[str, bool]:
    lower = contributing_text.lower()
    return {
        "requires_dco": "signed-off-by" in lower
        or "developer certificate of origin" in lower
        or "git commit -s" in lower,
        "prefers_conventional_commits": "conventional commit" in lower
        or "feat:" in lower
        and "fix:" in lower,
        "mentions_issue_link": "issue" in lower
        and ("closes #" in lower or "fixes #" in lower or "open issue" in lower),
    }


def evaluate_pr_readiness(
    path: Path | str = ".",
    *,
    base: str | None = None,
    max_files: int = 20,
    max_lines: int = 600,
) -> dict[str, Any]:
    """Evaluate whether the current feature branch is ready for an OSS Pull Request."""
    repo_root = resolve_repo_root(path)
    branch = current_branch(repo_root)
    base_ref = detect_base_ref(repo_root, explicit_base=base)
    clean, dirty_files = is_working_tree_clean(repo_root)
    ahead, behind = ahead_behind(repo_root, base_ref, "HEAD")
    commits = list_commits(repo_root, f"{base_ref}..HEAD", limit=50)
    changed = diff_changed_files(repo_root, base_ref, "HEAD")
    added_lines = diff_added_lines(repo_root, base_ref, "HEAD")
    remotes = list_remotes(repo_root)

    contributing_path, contributing_text = _read_optional(
        repo_root,
        ("CONTRIBUTING.md", ".github/CONTRIBUTING.md", "docs/CONTRIBUTING.md"),
    )
    pr_template_path, _ = _read_optional(
        repo_root,
        (
            ".github/PULL_REQUEST_TEMPLATE.md",
            ".github/pull_request_template.md",
            "docs/PULL_REQUEST_TEMPLATE.md",
            "PULL_REQUEST_TEMPLATE.md",
        ),
    )
    upstream_rules = _detect_upstream_rules(contributing_text)
    codeowners = _parse_codeowners(repo_root, [f.path for f in changed])
    linked_issues = extract_issue_numbers(branch, commits)

    blockers: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []
    passed: list[str] = []

    # 1. Feature branch discipline
    if branch in PROTECTED_BRANCH_NAMES:
        blockers.append(
            {
                "code": "protected_branch",
                "message": f"Current branch is `{branch}`. Create a dedicated feature branch before opening an OSS PR.",
                "fix": "git checkout -b fix/<short-topic>",
            }
        )
    else:
        passed.append(f"Feature branch `{branch}` is isolated from default branch")

    # 2. Working tree cleanliness
    if not clean:
        warnings.append(
            {
                "code": "dirty_working_tree",
                "message": f"Working tree has {len(dirty_files)} uncommitted change(s).",
                "fix": "Commit intended changes or stash/discard unrelated edits before pushing.",
            }
        )
    else:
        passed.append("Working tree is clean")

    # 3. Commits ahead / behind base
    if ahead == 0:
        blockers.append(
            {
                "code": "no_commits_ahead",
                "message": f"Branch `{branch}` has 0 commits ahead of `{base_ref}`.",
                "fix": "Commit your changes on the feature branch before checking PR readiness.",
            }
        )
    else:
        passed.append(f"{ahead} commit(s) ahead of `{base_ref}`")

    if behind > 0:
        warnings.append(
            {
                "code": "branch_behind_base",
                "message": f"Branch is {behind} commit(s) behind `{base_ref}`.",
                "fix": f"Rebase onto latest base: `git fetch && git rebase {base_ref}`",
            }
        )

    # 4. Scope & diff size hygiene
    total_add = sum(f.additions for f in changed)
    total_del = sum(f.deletions for f in changed)
    total_lines = total_add + total_del
    categories: dict[str, int] = {}
    for f in changed:
        categories[f.category] = categories.get(f.category, 0) + 1

    if len(changed) > max_files or total_lines > max_lines:
        warnings.append(
            {
                "code": "large_pr_scope",
                "message": f"Diff touches {len(changed)} files (+{total_add}/-{total_del}, {total_lines} lines), exceeding recommended review focus ({max_files} files / {max_lines} lines).",
                "fix": "Consider splitting unrelated refactors or formatting into separate focused PRs so maintainers can review quickly.",
            }
        )
    elif changed:
        passed.append(
            f"Focused diff size: {len(changed)} file(s), +{total_add}/-{total_del} lines"
        )

    # 5. Test pairing when source code changes
    source_count = categories.get("source", 0)
    test_count = categories.get("tests", 0)
    if source_count > 0 and test_count == 0:
        warnings.append(
            {
                "code": "missing_test_changes",
                "message": f"Modified {source_count} source file(s) without adding or updating test files.",
                "fix": "Add targeted regression tests covering the new behavior or bug fix.",
            }
        )
    elif source_count > 0:
        passed.append(f"Source changes paired with {test_count} test file(s)")

    # 6. Secret & debug leftover scan on added lines ONLY
    secret_hits: list[dict[str, Any]] = []
    debug_hits: list[dict[str, Any]] = []
    for file_path, line_no, text in added_lines:
        # Skip scanning test fixtures that deliberately test secret detection
        if file_path.endswith("test_oss_assistant.py"):
            continue
        for kind, pat in SECRET_PATTERNS:
            if pat.search(text):
                secret_hits.append({"kind": kind, "file": file_path, "line": line_no})
        for kind, pat in DEBUG_PATTERNS:
            if pat.search(text):
                debug_hits.append({"kind": kind, "file": file_path, "line": line_no})

    if secret_hits:
        blockers.append(
            {
                "code": "potential_secret_leak",
                "message": f"Detected {len(secret_hits)} potential secret/credential pattern(s) in added lines.",
                "fix": "Remove credentials immediately, rotate if real, and load secrets from environment variables instead.",
                "locations": secret_hits[:10],
            }
        )
    else:
        passed.append(
            "No credential or private-key patterns detected in added diff lines"
        )

    if debug_hits:
        warnings.append(
            {
                "code": "debug_leftovers",
                "message": f"Found {len(debug_hits)} debug statement(s) or temporary marker(s) in added lines.",
                "fix": "Remove leftover breakpoints/debug logs before requesting review.",
                "locations": debug_hits[:10],
            }
        )

    # 7. Upstream CONTRIBUTING.md compliance (DCO, Conventional Commits, Issue Link)
    if upstream_rules["requires_dco"] and commits:
        missing_dco = [c.sha[:8] for c in commits if not c.has_dco_signoff]
        if missing_dco:
            blockers.append(
                {
                    "code": "missing_dco_signoff",
                    "message": f"Repository `{contributing_path}` requires DCO Sign-off, missing on {len(missing_dco)} commit(s): {', '.join(missing_dco[:5])}.",
                    "fix": f"Re-sign commits: `git rebase --signoff {base_ref}`",
                }
            )
        else:
            passed.append("All branch commits include DCO Signed-off-by trailer")

    if commits:
        non_conv = [c.subject for c in commits if not c.is_conventional]
        if upstream_rules["prefers_conventional_commits"] and non_conv:
            warnings.append(
                {
                    "code": "non_conventional_commits",
                    "message": f"{len(non_conv)}/{len(commits)} commit(s) do not match Conventional Commits (expected by `{contributing_path}`).",
                    "fix": "Use prefixes like `feat(scope): ...` or `fix(scope): ...` in commit/PR titles.",
                }
            )
        elif not non_conv:
            passed.append("All branch commits follow Conventional Commits")

    if upstream_rules["mentions_issue_link"] and not linked_issues:
        warnings.append(
            {
                "code": "no_linked_issue",
                "message": "No issue reference (e.g. `Closes #123`) found in branch name or commits.",
                "fix": "Link the corresponding GitHub Issue in your PR description (`Closes #<number>`).",
            }
        )

    verdict = "blocked" if blockers else ("needs_attention" if warnings else "ready")

    return {
        "schema_version": 1,
        "repository_root": str(repo_root),
        "branch": branch,
        "base_ref": base_ref,
        "verdict": verdict,
        "ready": verdict == "ready",
        "ahead": ahead,
        "behind": behind,
        "working_tree_clean": clean,
        "diff_summary": {
            "files_changed": len(changed),
            "additions": total_add,
            "deletions": total_del,
            "categories": categories,
            "files": [
                {
                    "path": f.path,
                    "status": f.status,
                    "additions": f.additions,
                    "deletions": f.deletions,
                    "category": f.category,
                }
                for f in changed
            ],
        },
        "commits": [
            {
                "sha": c.sha[:12],
                "subject": c.subject,
                "conventional": c.is_conventional,
                "dco_signed": c.has_dco_signoff,
            }
            for c in commits
        ],
        "linked_issues": linked_issues,
        "codeowners": codeowners,
        "upstream_context": {
            "contributing_path": contributing_path,
            "pr_template_path": pr_template_path,
            "rules": upstream_rules,
            "remotes": remotes,
        },
        "blockers": blockers,
        "warnings": warnings,
        "passed_checks": passed,
        "public_write": False,
        "writes_state": False,
    }


def render_pr_readiness_report(report: dict[str, Any]) -> str:
    diff = report["diff_summary"]
    lines = [
        f"RepoSteward OSS PR Preflight — {report['branch']} -> {report['base_ref']}",
        (
            f"Verdict: {report['verdict'].upper()} | "
            f"Commits: +{report['ahead']}/-{report['behind']} | "
            f"Diff: {diff['files_changed']} file(s) (+{diff['additions']}/-{diff['deletions']})"
        ),
    ]
    if report["codeowners"]:
        lines.append(
            f"Suggested CODEOWNERS reviewers: {', '.join(report['codeowners'])}"
        )
    if report["linked_issues"]:
        lines.append(
            "Detected linked issues: "
            + ", ".join(f"#{n}" for n in report["linked_issues"])
        )

    if report["blockers"]:
        lines.append("")
        lines.append("BLOCKERS (must fix before opening PR):")
        for item in report["blockers"]:
            lines.append(f"  [BLOCK] {item['message']}")
            lines.append(f"          Fix: {item['fix']}")

    if report["warnings"]:
        lines.append("")
        lines.append("WARNINGS (recommended to address):")
        for item in report["warnings"]:
            lines.append(f"  [WARN]  {item['message']}")
            lines.append(f"          Tip: {item['fix']}")

    if report["passed_checks"]:
        lines.append("")
        lines.append("PASSED:")
        for msg in report["passed_checks"]:
            lines.append(f"  [PASS]  {msg}")

    return "\n".join(lines) + "\n"
