"""Offline GitHub repository health & open-source governance audit.

Helps repository maintainers diagnose community standards, CI automation,
Git branch hygiene, and AI coding-agent readiness, producing a concrete
prioritized roadmap to grow and maintain their GitHub project.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from reposteward.oss.git_facts import (
    GitInspectionError,
    current_branch,
    detect_base_ref,
    is_working_tree_clean,
    list_commits,
    list_remotes,
    merged_local_branches,
    resolve_repo_root,
)


@dataclass(frozen=True, slots=True)
class HealthCheck:
    id: str
    dimension: str
    title: str
    passed: bool
    weight: int
    severity: str  # "high" | "medium" | "low"
    detail: str
    recommendation: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "dimension": self.dimension,
            "title": self.title,
            "passed": self.passed,
            "weight": self.weight,
            "severity": self.severity,
            "detail": self.detail,
            "recommendation": self.recommendation,
        }


def _find_first(root: Path, candidates: tuple[str, ...]) -> Path | None:
    for rel in candidates:
        p = root / rel
        if p.exists():
            return p
    return None


def _has_tests(root: Path) -> tuple[bool, str]:
    for dirname in ("tests", "test", "__tests__", "spec"):
        d = root / dirname
        if d.is_dir() and any(d.iterdir()):
            return True, f"Found test directory `{dirname}/`"
    # Check language-specific test files at depth <= 3
    patterns = (
        "*_test.go",
        "test_*.py",
        "*_test.py",
        "*.test.ts",
        "*.spec.ts",
        "*.test.mjs",
    )
    for pat in patterns:
        matches = [
            p
            for p in root.rglob(pat)
            if ".git" not in p.parts
            and "node_modules" not in p.parts
            and ".venv" not in p.parts
        ]
        if matches:
            rel = matches[0].relative_to(root)
            return True, f"Found automated tests (e.g. `{rel}`)"
    return False, "No automated test directory or test files detected"


def _has_lint_config(root: Path) -> tuple[bool, str]:
    direct = _find_first(
        root,
        (
            "ruff.toml",
            ".ruff.toml",
            ".golangci.yml",
            ".golangci.yaml",
            ".eslintrc.json",
            ".eslintrc.js",
            "eslint.config.js",
            "eslint.config.mjs",
            ".pre-commit-config.yaml",
            "biome.json",
            ".flake8",
        ),
    )
    if direct is not None:
        return True, f"Found `{direct.relative_to(root)}`"
    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        text = pyproject.read_text(encoding="utf-8", errors="ignore")
        if any(
            tok in text
            for tok in ("[tool.ruff", "[tool.black", "[tool.mypy", "[tool.pytest")
        ):
            return True, "Found quality tooling config in `pyproject.toml`"
    return False, "No linter/formatter configuration detected"


def _grade_for(score: int) -> str:
    if score >= 90:
        return "A"
    if score >= 75:
        return "B"
    if score >= 60:
        return "C"
    return "D"


def audit_repository_health(path: Path | str = ".") -> dict[str, Any]:
    """Audit a local GitHub repository's OSS maturity, CI, hygiene & AI readiness."""
    repo_root = resolve_repo_root(path)
    branch = current_branch(repo_root)
    clean, dirty_files = is_working_tree_clean(repo_root)
    remotes = list_remotes(repo_root)

    try:
        base_ref = detect_base_ref(repo_root)
    except GitInspectionError:
        base_ref = branch

    recent_commits = list_commits(repo_root, "HEAD", limit=20)
    stale_merged = merged_local_branches(repo_root, base_ref)

    checks: list[HealthCheck] = []

    # 1. Community & Onboarding Standards
    readme = _find_first(
        repo_root, ("README.md", "README.rst", "README.txt", "readme.md")
    )
    readme_ok = False
    readme_detail = "Missing README.md"
    if readme is not None:
        size = readme.stat().st_size
        readme_ok = size >= 300
        readme_detail = f"Found `{readme.name}` ({size} bytes)"
    checks.append(
        HealthCheck(
            id="community.readme",
            dimension="community",
            title="Project README & quickstart",
            passed=readme_ok,
            weight=12,
            severity="high",
            detail=readme_detail,
            recommendation="Add a clear README.md with project purpose, installation, and quickstart commands."
            if not readme_ok
            else "",
        )
    )

    license_file = _find_first(
        repo_root, ("LICENSE", "LICENSE.md", "LICENSE.txt", "COPYING")
    )
    checks.append(
        HealthCheck(
            id="community.license",
            dimension="community",
            title="Open-source LICENSE",
            passed=license_file is not None,
            weight=10,
            severity="high",
            detail=f"Found `{license_file.name}`"
            if license_file
            else "Missing LICENSE file",
            recommendation="Add a standard open-source LICENSE (e.g. MIT or Apache-2.0) so external contributors can legally contribute."
            if not license_file
            else "",
        )
    )

    contributing = _find_first(
        repo_root,
        ("CONTRIBUTING.md", ".github/CONTRIBUTING.md", "docs/CONTRIBUTING.md"),
    )
    checks.append(
        HealthCheck(
            id="community.contributing",
            dimension="community",
            title="CONTRIBUTING guide",
            passed=contributing is not None,
            weight=10,
            severity="high",
            detail=f"Found `{contributing.relative_to(repo_root)}`"
            if contributing
            else "Missing CONTRIBUTING.md",
            recommendation="Add CONTRIBUTING.md documenting local setup, test commands, commit style, and PR expectations."
            if not contributing
            else "",
        )
    )

    pr_template = _find_first(
        repo_root,
        (
            ".github/PULL_REQUEST_TEMPLATE.md",
            ".github/pull_request_template.md",
            "docs/PULL_REQUEST_TEMPLATE.md",
            "PULL_REQUEST_TEMPLATE.md",
        ),
    )
    pr_template_dir = repo_root / ".github" / "PULL_REQUEST_TEMPLATE"
    has_pr_tpl = pr_template is not None or (
        pr_template_dir.is_dir() and any(pr_template_dir.glob("*.md"))
    )
    checks.append(
        HealthCheck(
            id="community.pr_template",
            dimension="community",
            title="Pull Request template",
            passed=has_pr_tpl,
            weight=8,
            severity="medium",
            detail=f"Found `{pr_template.relative_to(repo_root)}`"
            if pr_template
            else (
                "Found `.github/PULL_REQUEST_TEMPLATE/`"
                if has_pr_tpl
                else "Missing `.github/PULL_REQUEST_TEMPLATE.md`"
            ),
            recommendation="Add `.github/PULL_REQUEST_TEMPLATE.md` requiring summary, linked issue, verification evidence, and risk notes."
            if not has_pr_tpl
            else "",
        )
    )

    issue_tpl_dir = repo_root / ".github" / "ISSUE_TEMPLATE"
    has_issue_tpl = (issue_tpl_dir.is_dir() and any(issue_tpl_dir.iterdir())) or (
        repo_root / ".github" / "ISSUE_TEMPLATE.md"
    ).is_file()
    checks.append(
        HealthCheck(
            id="community.issue_templates",
            dimension="community",
            title="Issue templates",
            passed=has_issue_tpl,
            weight=6,
            severity="low",
            detail="Found `.github/ISSUE_TEMPLATE`"
            if has_issue_tpl
            else "No `.github/ISSUE_TEMPLATE` found",
            recommendation="Add bug-report and feature-request templates under `.github/ISSUE_TEMPLATE/` to improve incoming issue quality."
            if not has_issue_tpl
            else "",
        )
    )

    security_file = _find_first(repo_root, ("SECURITY.md", ".github/SECURITY.md"))
    checks.append(
        HealthCheck(
            id="community.security",
            dimension="community",
            title="Security disclosure policy (SECURITY.md)",
            passed=security_file is not None,
            weight=6,
            severity="medium",
            detail=f"Found `{security_file.relative_to(repo_root)}`"
            if security_file
            else "Missing SECURITY.md",
            recommendation="Add SECURITY.md explaining how to privately report vulnerabilities instead of opening public issues."
            if not security_file
            else "",
        )
    )

    codeowners = _find_first(
        repo_root, (".github/CODEOWNERS", "CODEOWNERS", "docs/CODEOWNERS")
    )
    checks.append(
        HealthCheck(
            id="community.codeowners",
            dimension="community",
            title="CODEOWNERS review routing",
            passed=codeowners is not None,
            weight=5,
            severity="low",
            detail=f"Found `{codeowners.relative_to(repo_root)}`"
            if codeowners
            else "Missing CODEOWNERS",
            recommendation="Add `.github/CODEOWNERS` to automatically route PR reviews to module owners."
            if not codeowners
            else "",
        )
    )

    # 2. CI/CD & Quality Automation
    workflows_dir = repo_root / ".github" / "workflows"
    workflow_files = (
        sorted(list(workflows_dir.glob("*.yml")) + list(workflows_dir.glob("*.yaml")))
        if workflows_dir.is_dir()
        else []
    )
    checks.append(
        HealthCheck(
            id="automation.ci_workflows",
            dimension="automation",
            title="GitHub Actions CI workflows",
            passed=len(workflow_files) > 0,
            weight=12,
            severity="high",
            detail=f"Found {len(workflow_files)} workflow(s): "
            + ", ".join(p.name for p in workflow_files[:5])
            if workflow_files
            else "No `.github/workflows/*.yml` CI pipelines found",
            recommendation="Add a GitHub Actions workflow under `.github/workflows/` to run tests and linters automatically on every PR."
            if not workflow_files
            else "",
        )
    )

    tests_ok, tests_detail = _has_tests(repo_root)
    checks.append(
        HealthCheck(
            id="automation.tests",
            dimension="automation",
            title="Automated test suite",
            passed=tests_ok,
            weight=10,
            severity="high",
            detail=tests_detail,
            recommendation="Add repeatable unit/integration tests so PRs can be verified before review and merge."
            if not tests_ok
            else "",
        )
    )

    lint_ok, lint_detail = _has_lint_config(repo_root)
    checks.append(
        HealthCheck(
            id="automation.lint",
            dimension="automation",
            title="Linting & formatting configuration",
            passed=lint_ok,
            weight=5,
            severity="low",
            detail=lint_detail,
            recommendation="Configure an automated linter/formatter (e.g. ruff, eslint, golangci-lint) to avoid style nitpicks in PR reviews."
            if not lint_ok
            else "",
        )
    )

    # 3. Git & Branch Hygiene
    conventional_count = sum(1 for c in recent_commits if c.is_conventional)
    conventional_ratio = (
        round(conventional_count / len(recent_commits), 2) if recent_commits else 0.0
    )
    commits_clean = len(recent_commits) > 0 and conventional_ratio >= 0.5
    checks.append(
        HealthCheck(
            id="git.commit_conventions",
            dimension="git_hygiene",
            title="Structured commit messages (Conventional Commits)",
            passed=commits_clean,
            weight=6,
            severity="low",
            detail=f"{conventional_count}/{len(recent_commits)} recent commits follow Conventional Commits ({int(conventional_ratio * 100)}%)",
            recommendation="Adopt Conventional Commits (`feat:`, `fix:`, `docs:`, `refactor:`) to enable clean changelogs and easier PR triage."
            if not commits_clean
            else "",
        )
    )

    branches_clean = len(stale_merged) <= 3
    checks.append(
        HealthCheck(
            id="git.branch_hygiene",
            dimension="git_hygiene",
            title="Merged local branch hygiene",
            passed=branches_clean,
            weight=4,
            severity="low",
            detail=f"{len(stale_merged)} merged local branch(es) ready for cleanup"
            + (f": {', '.join(stale_merged[:5])}" if stale_merged else ""),
            recommendation="Prune already-merged local branches with `git branch -d <branch>` (or use `reposteward branch-cleanup` for remote branches)."
            if not branches_clean
            else "",
        )
    )

    # 4. AI Coding-Agent Collaboration Readiness
    agent_doc = _find_first(
        repo_root,
        (
            "AGENTS.md",
            "CLAUDE.md",
            ".github/copilot-instructions.md",
            ".reposteward.toml",
        ),
    )
    checks.append(
        HealthCheck(
            id="agent.guidance",
            dimension="agent_readiness",
            title="AI coding-agent instructions (AGENTS.md / CLAUDE.md)",
            passed=agent_doc is not None,
            weight=6,
            severity="medium",
            detail=f"Found `{agent_doc.relative_to(repo_root)}`"
            if agent_doc
            else "Missing AGENTS.md / CLAUDE.md",
            recommendation="Add AGENTS.md with test commands, coding conventions, and safety boundaries so AI assistants produce review-ready PRs."
            if not agent_doc
            else "",
        )
    )

    total_weight = sum(c.weight for c in checks)
    earned_weight = sum(c.weight for c in checks if c.passed)
    score = round((earned_weight / total_weight) * 100) if total_weight else 0

    severity_rank = {"high": 0, "medium": 1, "low": 2}
    recommendations = [
        {
            "check_id": c.id,
            "severity": c.severity,
            "title": c.title,
            "action": c.recommendation,
        }
        for c in sorted(
            (item for item in checks if not item.passed and item.recommendation),
            key=lambda item: (severity_rank.get(item.severity, 9), -item.weight),
        )
    ]

    github_slug = ""
    for preferred in ("upstream", "origin"):
        if preferred in remotes and remotes[preferred].get("github_slug"):
            github_slug = remotes[preferred]["github_slug"]
            break

    return {
        "schema_version": 1,
        "repository_root": str(repo_root),
        "github_slug": github_slug,
        "current_branch": branch,
        "base_ref": base_ref,
        "working_tree_clean": clean,
        "dirty_file_count": len(dirty_files),
        "remotes": remotes,
        "stale_merged_branches": stale_merged,
        "score": score,
        "grade": _grade_for(score),
        "passed_count": sum(1 for c in checks if c.passed),
        "total_checks": len(checks),
        "checks": [c.as_dict() for c in checks],
        "recommendations": recommendations,
        "public_write": False,
        "writes_state": False,
    }


def render_health_report(report: dict[str, Any]) -> str:
    slug = report.get("github_slug") or Path(report["repository_root"]).name
    lines = [
        f"RepoSteward OSS Health Audit — {slug}",
        (
            f"Score: {report['score']}/100 (Grade {report['grade']}) | "
            f"Checks: {report['passed_count']}/{report['total_checks']} passed | "
            f"Branch: {report['current_branch']} (base: {report['base_ref']})"
        ),
        "",
        "Checks:",
    ]
    for item in report["checks"]:
        mark = "[PASS]" if item["passed"] else f"[MISS/{item['severity'].upper()}]"
        lines.append(f"  {mark:14} {item['title']} — {item['detail']}")
    recs = report.get("recommendations") or []
    if recs:
        lines.append("")
        lines.append("Prioritized Next Steps:")
        for idx, rec in enumerate(recs, start=1):
            lines.append(f"  {idx}. [{rec['severity'].upper()}] {rec['action']}")
    else:
        lines.append("")
        lines.append("All OSS health & governance checks passed.")
    return "\n".join(lines) + "\n"
