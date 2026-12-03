from __future__ import annotations

import io
import json
import subprocess
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from reposteward.cli import main
from reposteward.oss.health import audit_repository_health
from reposteward.oss.pr_draft import generate_pr_draft
from reposteward.oss.pr_preflight import evaluate_pr_readiness


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ["git", *args],
        cwd=str(repo),
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def _init_sample_repo(
    root: Path,
    *,
    complete_oss: bool = True,
    require_dco: bool = False,
) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    _git(root, "init", "-b", "main")
    _git(root, "config", "user.name", "Alice Maintainer")
    _git(root, "config", "user.email", "alice@example.com")
    _git(
        root,
        "remote",
        "add",
        "origin",
        "https://github.com/moyuan-teach/sample-oss.git",
    )

    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text(
        "def add(a: int, b: int) -> int:\n    return a + b\n", encoding="utf-8"
    )

    if complete_oss:
        (root / "README.md").write_text(
            "# Sample OSS\n\n"
            + ("Detailed project overview and quickstart guide.\n" * 15),
            encoding="utf-8",
        )
        (root / "LICENSE").write_text("MIT License\n", encoding="utf-8")
        contrib = "# Contributing\n\nPlease follow Conventional Commits (`feat:`, `fix:`) and link an open issue (`Closes #123`).\n"
        if require_dco:
            contrib += "\nAll commits must include a Developer Certificate of Origin `Signed-off-by:` trailer (`git commit -s`).\n"
        (root / "CONTRIBUTING.md").write_text(contrib, encoding="utf-8")
        (root / "SECURITY.md").write_text(
            "# Security\nReport privately.\n", encoding="utf-8"
        )
        (root / "AGENTS.md").write_text(
            "# Agents\nRun pytest before submitting.\n", encoding="utf-8"
        )
        (root / "ruff.toml").write_text("line-length = 100\n", encoding="utf-8")
        (root / ".github" / "workflows").mkdir(parents=True)
        (root / ".github" / "workflows" / "ci.yml").write_text(
            "name: CI\non: [push]\n", encoding="utf-8"
        )
        (root / ".github" / "PULL_REQUEST_TEMPLATE.md").write_text(
            "## Summary\n\n## Verification\n", encoding="utf-8"
        )
        (root / ".github" / "ISSUE_TEMPLATE").mkdir(parents=True)
        (root / ".github" / "ISSUE_TEMPLATE" / "bug.md").write_text(
            "# Bug report\n", encoding="utf-8"
        )
        (root / ".github" / "CODEOWNERS").write_text(
            "src/ @core-maintainers\ndocs/ @docs-team\n", encoding="utf-8"
        )
        (root / "tests").mkdir(parents=True)
        (root / "tests" / "test_app.py").write_text(
            "def test_add():\n    assert 1 + 1 == 2\n", encoding="utf-8"
        )

    _git(root, "add", ".")
    commit_args = ["commit", "-m", "feat(core): initial repository scaffold"]
    if require_dco:
        commit_args.append("-s")
    _git(root, *commit_args)
    return root


class OssAssistantTests(unittest.TestCase):
    def invoke_cli(self, *args: str) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            code = main(list(args))
        return code, stdout.getvalue(), stderr.getvalue()

    def test_health_audit_scores_complete_vs_minimal_repository(self) -> None:
        with TemporaryDirectory() as tmp:
            full = _init_sample_repo(Path(tmp) / "full", complete_oss=True)
            full_report = audit_repository_health(full)
            self.assertEqual(full_report["score"], 100)
            self.assertEqual(full_report["grade"], "A")
            self.assertEqual(full_report["github_slug"], "moyuan-teach/sample-oss")
            self.assertEqual(full_report["recommendations"], [])
            self.assertFalse(full_report["public_write"])

            minimal_dir = Path(tmp) / "minimal"
            minimal_dir.mkdir()
            minimal = _init_sample_repo(minimal_dir, complete_oss=False)
            min_report = audit_repository_health(minimal)
            self.assertLess(min_report["score"], 40)
            self.assertEqual(min_report["grade"], "D")
            rec_ids = {r["check_id"] for r in min_report["recommendations"]}
            self.assertIn("community.license", rec_ids)
            self.assertIn("community.contributing", rec_ids)
            self.assertIn("automation.ci_workflows", rec_ids)

    def test_pr_preflight_passes_clean_feature_branch_and_matches_codeowners(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            repo = _init_sample_repo(Path(tmp) / "repo", complete_oss=True)
            _git(repo, "checkout", "-b", "fix/42-handle-zero")
            (repo / "src" / "app.py").write_text(
                "def add(a: int, b: int) -> int:\n    return int(a) + int(b)\n",
                encoding="utf-8",
            )
            (repo / "tests" / "test_app.py").write_text(
                "def test_add_zero():\n    assert 0 + 2 == 2\n",
                encoding="utf-8",
            )
            _git(repo, "add", ".")
            _git(repo, "commit", "-m", "fix(app): coerce inputs safely\n\nCloses #42")

            report = evaluate_pr_readiness(repo, base="main")
            self.assertEqual(report["verdict"], "ready")
            self.assertTrue(report["ready"])
            self.assertEqual(report["linked_issues"], [42])
            self.assertEqual(report["codeowners"], ["@core-maintainers"])
            self.assertEqual(report["blockers"], [])
            self.assertEqual(report["warnings"], [])

    def test_pr_preflight_blocks_main_branch_missing_dco_and_secret_leak(self) -> None:
        with TemporaryDirectory() as tmp:
            repo = _init_sample_repo(
                Path(tmp) / "repo", complete_oss=True, require_dco=True
            )
            on_main = evaluate_pr_readiness(repo, base="main")
            blocker_codes = {b["code"] for b in on_main["blockers"]}
            self.assertIn("protected_branch", blocker_codes)
            self.assertIn("no_commits_ahead", blocker_codes)

            _git(repo, "checkout", "-b", "feat/add-client")
            # Intentionally add a synthetic AWS-style key + breakpoint without DCO signoff
            fake_key = "AKIA" + "1234567890ABCDEF"
            (repo / "src" / "client.py").write_text(
                f"TOKEN = '{fake_key}'\nbreakpoint()\n",
                encoding="utf-8",
            )
            _git(repo, "add", ".")
            _git(repo, "commit", "-m", "update client")

            report = evaluate_pr_readiness(repo, base="main")
            self.assertEqual(report["verdict"], "blocked")
            blocker_codes = {b["code"] for b in report["blockers"]}
            warning_codes = {w["code"] for w in report["warnings"]}
            self.assertIn("potential_secret_leak", blocker_codes)
            self.assertIn("missing_dco_signoff", blocker_codes)
            self.assertIn("debug_leftovers", warning_codes)
            self.assertIn("missing_test_changes", warning_codes)

    def test_pr_draft_generates_community_markdown_and_safe_gh_preview(self) -> None:
        with TemporaryDirectory() as tmp:
            repo = _init_sample_repo(Path(tmp) / "repo", complete_oss=True)
            _git(repo, "checkout", "-b", "feat/99-cli-polish")
            (repo / "src" / "app.py").write_text(
                "def add(a: int, b: int) -> int:\n    return a + b\n\ndef sub(a: int, b: int) -> int:\n    return a - b\n",
                encoding="utf-8",
            )
            (repo / "tests" / "test_app.py").write_text(
                "def test_sub():\n    assert 3 - 1 == 2\n",
                encoding="utf-8",
            )
            _git(repo, "add", ".")
            _git(repo, "commit", "-m", "feat(math): add sub helper")

            draft = generate_pr_draft(
                repo,
                base="main",
                verified_commands=["uv run python -m unittest discover -s tests"],
            )
            self.assertEqual(draft["title"], "feat(math): add sub helper")
            self.assertEqual(draft["linked_issues"], [99])
            self.assertIn("Closes #99", draft["body_markdown"])
            self.assertIn(
                "`uv run python -m unittest discover -s tests`", draft["body_markdown"]
            )
            self.assertIn(
                ".github/PULL_REQUEST_TEMPLATE.md", draft["upstream_template_path"]
            )
            self.assertIn("gh pr create", draft["gh_pr_create_preview"])
            self.assertIn("--draft", draft["gh_pr_create_preview"])
            self.assertFalse(draft["public_write"])

    def test_oss_cli_runs_offline_and_supports_json_envelope(self) -> None:
        with TemporaryDirectory() as tmp:
            repo = _init_sample_repo(Path(tmp) / "repo", complete_oss=True)
            with (
                patch(
                    "reposteward.cli.load_config", side_effect=AssertionError("offline")
                ),
                patch(
                    "reposteward.storage.store.Store.__init__",
                    side_effect=AssertionError("no db"),
                ),
            ):
                code, out, err = self.invoke_cli(
                    "--json-envelope", "oss", "health", str(repo)
                )
                self.assertEqual((code, err), (0, ""))
                envelope = json.loads(out)
                self.assertIsNone(envelope["error"])
                self.assertEqual(envelope["data"]["score"], 100)

                cap_code, cap_out, cap_err = self.invoke_cli(
                    "--json-envelope", "capabilities"
                )
                self.assertEqual((cap_code, cap_err), (0, ""))
                commands = json.loads(cap_out)["data"]["cli"]["commands"]
                self.assertIn("oss health", commands)
                self.assertIn("oss pr-check", commands)
                self.assertIn("oss pr-draft", commands)
