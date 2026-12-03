"""Community-ready OSS Pull Request title & body draft generator.

Reads local branch commits, grouped changed files, optional upstream
`.github/PULL_REQUEST_TEMPLATE.md`, and explicitly supplied verification
commands to synthesize a high-signal PR draft without performing any
public GitHub write.
"""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any

from reposteward.oss.git_facts import (
    CommitInfo,
    current_branch,
    detect_base_ref,
    extract_issue_numbers,
    list_commits,
    list_remotes,
    resolve_repo_root,
)
from reposteward.oss.pr_preflight import evaluate_pr_readiness


def _suggest_title(branch: str, commits: list[CommitInfo]) -> str:
    if len(commits) == 1:
        return commits[0].subject
    if commits:
        # Prefer the earliest non-merge commit subject as intent summary.
        for c in reversed(commits):
            if not c.subject.lower().startswith("merge "):
                return c.subject
        return commits[0].subject
    clean_branch = branch.replace("_", " ").replace("-", " ").strip()
    if "/" in clean_branch:
        prefix, _, rest = clean_branch.partition("/")
        if prefix in ("feat", "fix", "docs", "refactor", "perf", "test", "chore", "ci"):
            return f"{prefix}: {rest.strip()}"
    return f"chore: updates from {branch}"


def _group_files(files: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    order = ("source", "tests", "docs", "ci", "config")
    grouped: dict[str, list[dict[str, Any]]] = {k: [] for k in order}
    for item in files:
        cat = item.get("category", "source")
        grouped.setdefault(cat, []).append(item)
    return {k: v for k, v in grouped.items() if v}


def _category_label(cat: str) -> str:
    return {
        "source": "Core Implementation",
        "tests": "Tests",
        "docs": "Documentation",
        "ci": "CI / Workflows",
        "config": "Configuration",
    }.get(cat, cat.title())


def _find_pr_template(repo_root: Path) -> tuple[str, str]:
    for rel in (
        ".github/PULL_REQUEST_TEMPLATE.md",
        ".github/pull_request_template.md",
        "docs/PULL_REQUEST_TEMPLATE.md",
        "PULL_REQUEST_TEMPLATE.md",
    ):
        p = repo_root / rel
        if p.is_file():
            return rel, p.read_text(encoding="utf-8", errors="ignore").strip()
    return "", ""


def generate_pr_draft(
    path: Path | str = ".",
    *,
    base: str | None = None,
    issue: int | None = None,
    verified_commands: list[str] | None = None,
    title: str | None = None,
) -> dict[str, Any]:
    """Generate a community-standard PR title, Markdown body, and safe `gh` preview."""
    repo_root = resolve_repo_root(path)
    branch = current_branch(repo_root)
    base_ref = detect_base_ref(repo_root, explicit_base=base)
    commits = list_commits(repo_root, f"{base_ref}..HEAD", limit=50)
    preflight = evaluate_pr_readiness(repo_root, base=base_ref)
    remotes = list_remotes(repo_root)

    issues = extract_issue_numbers(branch, commits)
    if issue is not None and issue > 0 and issue not in issues:
        issues.insert(0, issue)

    pr_title = (title or "").strip() or _suggest_title(branch, commits)
    template_path, template_content = _find_pr_template(repo_root)
    verified = [cmd.strip() for cmd in (verified_commands or []) if cmd.strip()]

    grouped = _group_files(preflight["diff_summary"]["files"])
    summary_bullets = (
        [f"- {c.subject} (`{c.sha[:8]}`)" for c in reversed(commits)]
        if commits
        else [f"- Changes prepared on branch `{branch}`"]
    )

    change_lines: list[str] = []
    for cat, items in grouped.items():
        change_lines.append(f"### {_category_label(cat)}")
        for it in items[:25]:
            change_lines.append(
                f"- `{it['path']}` (`{it['status']}`, +{it['additions']}/-{it['deletions']})"
            )
        if len(items) > 25:
            change_lines.append(f"- ... and {len(items) - 25} more file(s)")

    if verified:
        verification_block = "\n".join(f"- [x] `{cmd}`" for cmd in verified)
    else:
        verification_block = "- [ ] Ran unit/integration tests locally (pass `--verified-cmd` to embed verified commands)"

    issue_section = (
        "\n".join(f"Closes #{num}" for num in issues)
        if issues
        else "<!-- Link related issue if applicable, e.g. Closes #123 -->"
    )

    review_focus_lines: list[str] = []
    if preflight["codeowners"]:
        review_focus_lines.append(
            f"- Suggested reviewers (from `CODEOWNERS`): {', '.join(preflight['codeowners'])}"
        )
    for warn in preflight["warnings"]:
        review_focus_lines.append(f"- Note: {warn['message']}")
    if not review_focus_lines:
        review_focus_lines.append("- Focused diff with no preflight warnings detected.")

    body_parts = [
        "## Summary",
        "",
        "\n".join(summary_bullets),
        "",
        "## Linked Issue",
        "",
        issue_section,
        "",
        "## Changes by Area",
        "",
        "\n".join(change_lines)
        if change_lines
        else "- No committed file changes detected yet.",
        "",
        "## Verification",
        "",
        verification_block,
        "",
        "## Reviewer Notes",
        "",
        "\n".join(review_focus_lines),
        "",
        "## Pre-Submission Checklist",
        "",
        f"- [{'x' if preflight['verdict'] != 'blocked' else ' '}] Passed local `reposteward oss pr-check` (verdict: `{preflight['verdict']}`)",
        f"- [{'x' if preflight['diff_summary']['categories'].get('tests', 0) > 0 else ' '}] Added or updated automated tests",
        "- [x] Reviewed full `git diff` personally before submission",
    ]
    if template_path and template_content:
        body_parts.extend(
            [
                "",
                f"<!-- Upstream template detected at `{template_path}`; verify all required sections before posting -->",
            ]
        )

    body = "\n".join(body_parts) + "\n"

    base_branch_name = base_ref.split("/")[-1]
    target_repo = ""
    for pref in ("upstream", "origin"):
        if pref in remotes and remotes[pref].get("github_slug"):
            target_repo = remotes[pref]["github_slug"]
            break

    gh_cmd_parts = ["gh", "pr", "create"]
    if target_repo:
        gh_cmd_parts.extend(["--repo", target_repo])
    gh_cmd_parts.extend(
        ["--base", base_branch_name, "--head", branch, "--title", pr_title, "--draft"]
    )
    gh_preview = " ".join(shlex.quote(p) for p in gh_cmd_parts)

    return {
        "schema_version": 1,
        "repository_root": str(repo_root),
        "branch": branch,
        "base_ref": base_ref,
        "target_repository": target_repo,
        "title": pr_title,
        "body_markdown": body,
        "linked_issues": issues,
        "upstream_template_path": template_path,
        "preflight_verdict": preflight["verdict"],
        "preflight_blockers": preflight["blockers"],
        "gh_pr_create_preview": gh_preview,
        "public_write": False,
        "writes_state": False,
    }


def render_pr_draft_markdown(draft: dict[str, Any]) -> str:
    lines = [
        f"# PR Title: {draft['title']}",
        "",
        draft["body_markdown"].rstrip(),
        "",
        "---",
        f"Suggested command (review before running): `{draft['gh_pr_create_preview']}`",
    ]
    return "\n".join(lines) + "\n"
