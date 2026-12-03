"""Read-only Git introspection helpers for OSS repository health & PR checks."""

from __future__ import annotations

import re
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CONVENTIONAL_COMMIT_RE = re.compile(
    r"^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)"
    r"(\([a-zA-Z0-9._/-]+\))?!?: .+"
)
GITHUB_REMOTE_RE = re.compile(
    r"(?:github\.com[:/])(?P<owner>[A-Za-z0-9_.-]+)/(?P<repo>[A-Za-z0-9_.-]+?)(?:\.git)?$"
)
ISSUE_REF_RE = re.compile(
    r"(?:(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+#(?P<kw>\d+))"
    r"|(?:(?:issue|fix|feat|bug|pr)[/_-]?(?P<branch>\d+))",
    re.IGNORECASE,
)


class GitInspectionError(RuntimeError):
    """Raised when a local directory cannot be inspected as a Git repository."""


@dataclass(frozen=True, slots=True)
class CommitInfo:
    sha: str
    subject: str
    body: str
    author: str
    date: str

    @property
    def is_conventional(self) -> bool:
        return bool(CONVENTIONAL_COMMIT_RE.match(self.subject.strip()))

    @property
    def has_dco_signoff(self) -> bool:
        return "signed-off-by:" in self.body.lower()


@dataclass(frozen=True, slots=True)
class ChangedFile:
    path: str
    status: str
    additions: int
    deletions: int
    category: str


def run_git(
    repo_path: Path, *args: str, check: bool = True
) -> subprocess.CompletedProcess[str]:
    completed = subprocess.run(
        ["git", *args],
        cwd=str(repo_path),
        capture_output=True,
        text=True,
        check=False,
    )
    if check and completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()
        raise GitInspectionError(f"git {' '.join(args)} failed: {detail}")
    return completed


def resolve_repo_root(path: Path | str) -> Path:
    candidate = Path(path).expanduser().resolve()
    if not candidate.exists():
        raise GitInspectionError(f"path does not exist: {candidate}")
    completed = run_git(candidate, "rev-parse", "--show-toplevel", check=False)
    if completed.returncode != 0:
        raise GitInspectionError(f"not a git repository: {candidate}")
    return Path(completed.stdout.strip()).resolve()


def current_branch(repo_root: Path) -> str:
    completed = run_git(repo_root, "rev-parse", "--abbrev-ref", "HEAD", check=False)
    if completed.returncode != 0:
        return "HEAD"
    return completed.stdout.strip() or "HEAD"


def is_working_tree_clean(repo_root: Path) -> tuple[bool, list[str]]:
    completed = run_git(repo_root, "status", "--porcelain", check=False)
    lines = [line for line in completed.stdout.splitlines() if line.strip()]
    return len(lines) == 0, lines


def list_remotes(repo_root: Path) -> dict[str, dict[str, Any]]:
    completed = run_git(repo_root, "remote", "-v", check=False)
    remotes: dict[str, dict[str, Any]] = {}
    for line in completed.stdout.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        name, url = parts[0], parts[1]
        if name in remotes:
            continue
        match = GITHUB_REMOTE_RE.search(url)
        remotes[name] = {
            "url": url,
            "github_slug": f"{match.group('owner')}/{match.group('repo')}"
            if match
            else "",
        }
    return remotes


def detect_base_ref(repo_root: Path, explicit_base: str | None = None) -> str:
    if explicit_base and explicit_base.strip():
        ref = explicit_base.strip()
        res = run_git(repo_root, "rev-parse", "--verify", ref, check=False)
        if res.returncode != 0:
            raise GitInspectionError(f"base ref not found: {ref}")
        return ref

    # Check symbolic refs first (upstream/HEAD, origin/HEAD)
    for sym in ("refs/remotes/upstream/HEAD", "refs/remotes/origin/HEAD"):
        res = run_git(repo_root, "symbolic-ref", "--short", sym, check=False)
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()

    for candidate in (
        "upstream/main",
        "upstream/master",
        "origin/main",
        "origin/master",
        "main",
        "master",
    ):
        res = run_git(repo_root, "rev-parse", "--verify", candidate, check=False)
        if res.returncode == 0:
            return candidate

    # Fallback: root commit if repo has only one branch
    res = run_git(repo_root, "rev-list", "--max-parents=0", "HEAD", check=False)
    if res.returncode == 0 and res.stdout.strip():
        return res.stdout.strip().splitlines()[0]
    raise GitInspectionError("unable to detect base ref; pass --base explicitly")


def ahead_behind(
    repo_root: Path, base_ref: str, head_ref: str = "HEAD"
) -> tuple[int, int]:
    res = run_git(
        repo_root,
        "rev-list",
        "--left-right",
        "--count",
        f"{base_ref}...{head_ref}",
        check=False,
    )
    if res.returncode != 0:
        return 0, 0
    parts = res.stdout.strip().split()
    if len(parts) != 2:
        return 0, 0
    return int(parts[1]), int(parts[0])  # (ahead, behind)


def list_commits(repo_root: Path, rev_range: str, limit: int = 50) -> list[CommitInfo]:
    sep = "\x1f"
    rec = "\x1e"
    res = run_git(
        repo_root,
        "log",
        f"-n{limit}",
        f"--pretty=format:%H{sep}%s{sep}%b{sep}%an{sep}%aI{rec}",
        rev_range,
        check=False,
    )
    if res.returncode != 0 or not res.stdout.strip():
        return []
    commits: list[CommitInfo] = []
    for raw in res.stdout.split(rec):
        chunk = raw.strip()
        if not chunk:
            continue
        fields = chunk.split(sep)
        if len(fields) < 5:
            continue
        commits.append(
            CommitInfo(
                sha=fields[0].strip(),
                subject=fields[1].strip(),
                body=fields[2].strip(),
                author=fields[3].strip(),
                date=fields[4].strip(),
            )
        )
    return commits


def classify_file(rel_path: str) -> str:
    lower = rel_path.lower()
    parts = Path(rel_path).parts
    if lower.startswith(".github/workflows/"):
        return "ci"
    if (
        lower.startswith(("tests/", "test/", "__tests__/"))
        or "/tests/" in lower
        or "/test/" in lower
        or lower.endswith(
            (
                "_test.py",
                "_test.go",
                ".test.ts",
                ".test.tsx",
                ".test.js",
                ".test.mjs",
                ".spec.ts",
                ".spec.js",
            )
        )
        or Path(lower).name.startswith("test_")
    ):
        return "tests"
    if lower.startswith(("docs/", "doc/")) or lower.endswith((".md", ".rst", ".txt")):
        return "docs"
    if lower.endswith(
        (".toml", ".yaml", ".yml", ".json", ".ini", ".cfg", ".lock", "dockerfile")
    ) or (parts and parts[0].startswith(".")):
        return "config"
    return "source"


def diff_changed_files(
    repo_root: Path, base_ref: str, head_ref: str = "HEAD"
) -> list[ChangedFile]:
    # Use three-dot merge-base diff so only branch changes are included.
    status_res = run_git(
        repo_root, "diff", "--name-status", f"{base_ref}...{head_ref}", check=False
    )
    status_map: dict[str, str] = {}
    for line in status_res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) >= 2:
            status_code = parts[0][0]
            file_path = parts[-1]
            status_map[file_path] = status_code

    numstat_res = run_git(
        repo_root, "diff", "--numstat", f"{base_ref}...{head_ref}", check=False
    )
    changed: list[ChangedFile] = []
    for line in numstat_res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        add_s, del_s, file_path = parts[0], parts[1], parts[-1]
        additions = int(add_s) if add_s.isdigit() else 0
        deletions = int(del_s) if del_s.isdigit() else 0
        changed.append(
            ChangedFile(
                path=file_path,
                status=status_map.get(file_path, "M"),
                additions=additions,
                deletions=deletions,
                category=classify_file(file_path),
            )
        )
    return changed


def diff_added_lines(
    repo_root: Path, base_ref: str, head_ref: str = "HEAD"
) -> list[tuple[str, int, str]]:
    """Return (file_path, approx_line_no, added_line_text) for added lines only."""
    res = run_git(
        repo_root, "diff", "-U0", "--no-color", f"{base_ref}...{head_ref}", check=False
    )
    if res.returncode != 0:
        return []
    out: list[tuple[str, int, str]] = []
    current_file = ""
    line_no = 0
    hunk_re = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
    for line in res.stdout.splitlines():
        if line.startswith("+++ b/"):
            current_file = line[6:]
            continue
        if line.startswith("+++ /dev/null"):
            current_file = ""
            continue
        m = hunk_re.match(line)
        if m:
            line_no = int(m.group(1))
            continue
        if current_file and line.startswith("+") and not line.startswith("+++"):
            out.append((current_file, line_no, line[1:]))
            line_no += 1
    return out


def merged_local_branches(repo_root: Path, base_ref: str) -> list[str]:
    protected = {
        "main",
        "master",
        "develop",
        "dev",
        "release",
        current_branch(repo_root),
    }
    res = run_git(
        repo_root,
        "branch",
        "--merged",
        base_ref,
        "--format=%(refname:short)",
        check=False,
    )
    if res.returncode != 0:
        return []
    return [
        b.strip()
        for b in res.stdout.splitlines()
        if b.strip() and b.strip() not in protected
    ]


def extract_issue_numbers(branch: str, commits: list[CommitInfo]) -> list[int]:
    found: list[int] = []
    seen: set[int] = set()
    sources = [branch] + [f"{c.subject}\n{c.body}" for c in commits]
    for text in sources:
        for m in ISSUE_REF_RE.finditer(text):
            raw = m.group("kw") or m.group("branch")
            if raw and raw.isdigit():
                num = int(raw)
                if num > 0 and num not in seen:
                    seen.add(num)
                    found.append(num)
    return found
