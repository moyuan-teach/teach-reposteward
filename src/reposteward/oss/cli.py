"""CLI subcommand registration and dispatch for `reposteward oss`."""

from __future__ import annotations

import argparse
from typing import Any

from reposteward.oss.health import audit_repository_health, render_health_report
from reposteward.oss.pr_draft import generate_pr_draft, render_pr_draft_markdown
from reposteward.oss.pr_preflight import (
    evaluate_pr_readiness,
    render_pr_readiness_report,
)


def register_oss_subcommands(subparsers: argparse._SubParsersAction) -> None:
    oss = subparsers.add_parser(
        "oss",
        help="GitHub repository health audit & open-source PR preparation assistant",
    )
    oss_commands = oss.add_subparsers(dest="oss_command", required=True)

    health = oss_commands.add_parser(
        "health",
        help="audit a local GitHub repository's OSS maturity, CI, branch hygiene & AI readiness",
    )
    health.add_argument(
        "path", nargs="?", default=".", help="path inside the git repository"
    )
    health.add_argument(
        "--format",
        choices=("text", "json"),
        default="text",
        help="output format (default: text; ignored when --json-envelope is used)",
    )

    pr_check = oss_commands.add_parser(
        "pr-check",
        help="run pre-submission OSS PR readiness checks (branch, diff, tests, secrets, DCO, CODEOWNERS)",
    )
    pr_check.add_argument(
        "path", nargs="?", default=".", help="path inside the git repository"
    )
    pr_check.add_argument(
        "--base", default=None, help="base git ref (auto-detected by default)"
    )
    pr_check.add_argument(
        "--max-files", type=int, default=20, help="recommended max changed files"
    )
    pr_check.add_argument(
        "--max-lines", type=int, default=600, help="recommended max changed lines"
    )
    pr_check.add_argument(
        "--strict",
        action="store_true",
        help="exit with code 1 when verdict is blocked or needs_attention",
    )
    pr_check.add_argument(
        "--format",
        choices=("text", "json"),
        default="text",
        help="output format (default: text; ignored when --json-envelope is used)",
    )

    pr_draft = oss_commands.add_parser(
        "pr-draft",
        help="generate a community-ready PR title, Markdown body, and safe gh CLI preview",
    )
    pr_draft.add_argument(
        "path", nargs="?", default=".", help="path inside the git repository"
    )
    pr_draft.add_argument(
        "--base", default=None, help="base git ref (auto-detected by default)"
    )
    pr_draft.add_argument(
        "--issue", type=int, default=None, help="linked GitHub issue number"
    )
    pr_draft.add_argument("--title", default=None, help="explicit PR title override")
    pr_draft.add_argument(
        "--verified-cmd",
        action="append",
        default=[],
        help="verification command already executed locally (repeatable)",
    )
    pr_draft.add_argument(
        "--format",
        choices=("markdown", "json"),
        default="markdown",
        help="output format (default: markdown; ignored when --json-envelope is used)",
    )


def dispatch_oss_command(
    args: argparse.Namespace,
    *,
    json_envelope: bool,
) -> tuple[int, Any, str | None]:
    """Execute `reposteward oss ...` returning (exit_code, payload, text_override)."""
    sub = args.oss_command
    if sub == "health":
        report = audit_repository_health(args.path)
        text = (
            None
            if (json_envelope or args.format == "json")
            else render_health_report(report)
        )
        return 0, report, text

    if sub == "pr-check":
        report = evaluate_pr_readiness(
            args.path,
            base=args.base,
            max_files=args.max_files,
            max_lines=args.max_lines,
        )
        text = (
            None
            if (json_envelope or args.format == "json")
            else render_pr_readiness_report(report)
        )
        verdict = report["verdict"]
        if verdict == "blocked" or args.strict and verdict != "ready":
            code = 1
        else:
            code = 0
        return code, report, text

    if sub == "pr-draft":
        draft = generate_pr_draft(
            args.path,
            base=args.base,
            issue=args.issue,
            verified_commands=list(args.verified_cmd or []),
            title=args.title,
        )
        text = (
            None
            if (json_envelope or args.format == "json")
            else render_pr_draft_markdown(draft)
        )
        return 0, draft, text

    raise ValueError(f"unsupported oss subcommand: {sub}")
