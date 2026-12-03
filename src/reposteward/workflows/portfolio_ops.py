"""Portfolio snapshot, branch cleanup, CI diagnosis, dependencies & batch replay mixin."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from reposteward.context.pack import (
    CHECKPOINT_SCHEMA_VERSION,
    repository_policy_digest,
)
from reposteward.core.config import RepositoryPolicy
from reposteward.github.client import GitHubError, PullRequest
from reposteward.maintenance.batch import build_batch_plan
from reposteward.maintenance.branch_cleanup import (
    SUCCESSFUL_CLEANUP_OUTCOMES,
    build_branch_cleanup_plan,
    fresh_candidate_blockers,
)
from reposteward.maintenance.capacity import effective_capacity_limit
from reposteward.maintenance.ci import (
    FAILED_CONCLUSIONS,
    MAX_COMPARISON_LOGS,
    MAX_COMPARISON_RUNS,
    MAX_CURRENT_LOGS,
    MAX_LOG_BYTES,
    classify_failure,
    compact_check,
    compact_job,
    finalize_ci_analysis,
    fingerprint_failure,
    redact_ci_log,
    same_job,
)
from reposteward.maintenance.dependencies import (
    build_dependency_plan,
    parse_dependency_declarations,
)
from reposteward.maintenance.portfolio_fetch import portfolio_from_pulls
from reposteward.storage.store import RunLease, StoreError
from reposteward.storage.workspace import WorkspaceError, sanitized_environment
from reposteward.web.inbox import build_maintainer_inbox
from reposteward.workflows.policy import PolicyError


def _pipe() -> Any:
    from reposteward.workflows import pipeline

    return pipeline


def _canonical_digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
    ).hexdigest()


class PortfolioWorkflowMixin:
    def portfolio_snapshot(
        self, repository: str, *, expected_digest: str = ""
    ) -> dict[str, Any]:
        """Read every open PR and return one deterministic portfolio snapshot."""
        policy = self.policy(repository)
        if expected_digest and not re.fullmatch(r"[a-f0-9]{64}", expected_digest):
            raise ValueError("expected portfolio digest must be 64 lowercase hex chars")
        pulls = self.github.open_pull_requests(policy.name)
        return self._portfolio_snapshot_from_pulls(
            policy, pulls, expected_digest=expected_digest
        )

    def branch_cleanup_plan(
        self, repository: str, *, expected_digest: str = ""
    ) -> dict[str, Any]:
        """Build a fresh read-only backlog of managed terminal PR branches."""
        policy = self.policy(repository)
        if expected_digest and not re.fullmatch(r"[a-f0-9]{64}", expected_digest):
            raise ValueError("expected cleanup digest must be 64 lowercase hex chars")
        repository_info = self.github.repository(policy.name)
        if repository_info.full_name.casefold() != policy.name.casefold():
            raise GitHubError("GitHub repository identity changed during cleanup")
        plan = build_branch_cleanup_plan(
            repository_info,
            self.github.repository_branches(policy.name),
            self.github.all_pull_requests(policy.name),
            self.store.branch_cleanup_runs(policy.name),
            self.store.incomplete_branch_cleanup_attempts(policy.name),
            repository_policy_digest(policy),
        )
        return {
            **plan,
            "expected_digest": expected_digest,
            "matches_expected_digest": (
                plan["plan_digest"] == expected_digest if expected_digest else None
            ),
        }

    def _save_branch_cleanup_checkpoint(
        self,
        candidate: dict[str, Any],
        *,
        outcome: str,
        plan_digest: str,
        reasons: tuple[str, ...] = (),
    ) -> str:
        """Append cleanup state without changing the authoritative merge result."""
        try:
            context = self.store.context_bundle(str(candidate["run_id"]))
            if context is None:
                return "context_unavailable"
            previous = context.get("checkpoint")
            previous = previous if isinstance(previous, dict) else {}
            successful = outcome in SUCCESSFUL_CLEANUP_OUTCOMES
            completed = list(previous.get("completed", ()))[-127:]
            if successful:
                completed.append("Reconciled the terminal remote work branch.")
            evidence = list(previous.get("evidence", ()))[-127:]
            evidence.append(
                {
                    "kind": "branch_cleanup",
                    "locator": str(candidate["branch"]),
                    "status": outcome,
                    "digest": plan_digest,
                    "summary": "terminal branch cleanup audit",
                }
            )
            blockers = tuple(str(value)[:2_000] for value in reasons[:16])
            payload: dict[str, Any] = {
                "schema_version": CHECKPOINT_SCHEMA_VERSION,
                "work_item_id": str(context["work_item"]["id"]),
                "run_id": str(candidate["run_id"]),
                "context_pack_id": str(context["context_metadata"]["id"]),
                "status": "submitted",
                "head_commit": str(candidate["head_sha"]),
                "completed": tuple(completed),
                "remaining": (
                    ()
                    if successful
                    else ("Reconcile or retry terminal branch cleanup.",)
                ),
                "next_action": (
                    "none" if successful else "review a fresh branch-cleanup plan"
                ),
                "blockers": blockers,
                "decisions": tuple(previous.get("decisions", ()))[-64:],
                "evidence": tuple(evidence),
            }
            for name in ("implementation_notes", "tests_observed", "risks"):
                if name in previous:
                    payload[name] = previous[name]
            self.store.save_checkpoint(
                work_item_id=str(context["work_item"]["id"]),
                run_id=str(candidate["run_id"]),
                context_pack_id=str(context["context_metadata"]["id"]),
                status="submitted",
                payload=payload,
            )
        except (KeyError, TypeError, ValueError, sqlite3.Error, StoreError):
            return "checkpoint_update_failed"
        return ""

    def _save_branch_cleanup_pending_checkpoint(
        self,
        *,
        run_id: str,
        repository: str,
        branch: str,
        head_sha: str,
    ) -> str:
        """Persist a non-authoritative cleanup handoff after a successful merge."""
        try:
            context = self.store.context_bundle(run_id)
            if context is None:
                return "context_unavailable"
            previous = context.get("checkpoint")
            previous = previous if isinstance(previous, dict) else {}
            next_action = f"reposteward branch-cleanup plan {repository}"
            remaining = [
                str(value)
                for value in previous.get("remaining", ())
                if str(value) != next_action
            ][-127:]
            remaining.append(next_action)
            evidence = list(previous.get("evidence", ()))[-128:]
            already_recorded = any(
                isinstance(value, dict)
                and value.get("kind") == "branch_cleanup"
                and value.get("locator") == branch
                and value.get("status") == "pending"
                and value.get("digest") == head_sha
                for value in evidence
            )
            if not already_recorded:
                evidence = evidence[-127:]
                evidence.append(
                    {
                        "kind": "branch_cleanup",
                        "locator": branch,
                        "status": "pending",
                        "digest": head_sha,
                        "summary": (
                            "successful merge requires terminal branch reconciliation"
                        ),
                    }
                )
            payload: dict[str, Any] = {
                "schema_version": CHECKPOINT_SCHEMA_VERSION,
                "work_item_id": str(context["work_item"]["id"]),
                "run_id": run_id,
                "context_pack_id": str(context["context_metadata"]["id"]),
                "status": "submitted",
                "head_commit": head_sha,
                "completed": tuple(previous.get("completed", ()))[-128:],
                "remaining": tuple(remaining),
                "next_action": next_action,
                "blockers": tuple(previous.get("blockers", ()))[-128:],
                "decisions": tuple(previous.get("decisions", ()))[-64:],
                "evidence": tuple(evidence),
            }
            for name in ("implementation_notes", "tests_observed", "risks"):
                if name in previous:
                    payload[name] = previous[name]
            if not already_recorded or previous.get("next_action") != next_action:
                self.store.save_checkpoint(
                    work_item_id=str(context["work_item"]["id"]),
                    run_id=run_id,
                    context_pack_id=str(context["context_metadata"]["id"]),
                    status="submitted",
                    payload=payload,
                )
        except (KeyError, TypeError, ValueError, sqlite3.Error, StoreError):
            return "checkpoint_update_failed"
        return ""

    def apply_branch_cleanup(
        self,
        repository: str,
        *,
        expected_digest: str,
        reviewed_by: str,
    ) -> dict[str, Any]:
        """Reconcile pending attempts and apply freshly reviewed leased deletes."""
        policy = self.policy(repository)
        plan = self.branch_cleanup_plan(policy.name, expected_digest=expected_digest)
        if plan["matches_expected_digest"] is not True:
            raise PolicyError("--expected-digest does not match the fresh cleanup plan")
        if os.environ.get("REPOSTEWARD_ENABLE_BRANCH_CLEANUP") != "1":
            raise PolicyError(
                "branch cleanup is disabled; set "
                "REPOSTEWARD_ENABLE_BRANCH_CLEANUP=1 for this command"
            )
        if not policy.branch_cleanup:
            raise PolicyError("repository branch_cleanup is not explicitly enabled")
        if (
            policy.mode != "maintainer"
            or policy.submission_strategy != "same-repository"
        ):
            raise PolicyError("branch cleanup requires maintainer same-repository mode")
        actor = reviewed_by.strip()
        if not actor or actor.casefold() != self.config.github.login.casefold():
            raise PolicyError("--reviewed-by must match the configured GitHub login")
        authenticated = self.github.authenticated_login()
        repository_info = self.github.repository(policy.name)
        if authenticated.casefold() != actor.casefold():
            raise PolicyError(
                "authenticated GitHub login differs from the reviewed identity"
            )
        if not repository_info.can_push:
            raise PolicyError("authenticated GitHub login cannot maintain repository")

        actions: list[dict[str, Any]] = []
        public_write = False

        def audit(
            candidate: dict[str, Any],
            *,
            attempt_id: str,
            stage: str,
            outcome: str,
            lease: RunLease,
            plan_digest: str,
            reasons: tuple[str, ...] = (),
            write: bool = False,
            reconciliation: str = "",
            attempt_actor: str = "",
        ) -> dict[str, Any]:
            return self.store.append_branch_cleanup_attempt(
                attempt_id=attempt_id,
                run_id=str(candidate["run_id"]),
                repository=policy.name,
                issue_number=int(candidate["issue_number"]),
                pull_number=int(candidate["pull_number"]),
                actor=attempt_actor or actor,
                branch=str(candidate["branch"]),
                head_sha=str(candidate["head_sha"]),
                plan_digest=plan_digest,
                stage=stage,
                outcome=outcome,
                reasons=reasons,
                lease=lease,
                payload={
                    "public_write": write,
                    "reconciliation": reconciliation,
                    "observed_by": actor,
                },
            )

        def fresh_facts(candidate: dict[str, Any]) -> tuple[list[str], bool]:
            current_repository = self.github.repository(policy.name)
            if current_repository.full_name.casefold() != policy.name.casefold():
                raise GitHubError("GitHub repository identity changed during cleanup")
            current_branch = self.github.repository_branch(
                policy.name, str(candidate["branch"])
            )
            history = self.github.pull_requests_for_head(
                policy.name,
                owner=current_repository.owner_login,
                branch=str(candidate["branch"]),
            )
            pull = self.github.pull_request(policy.name, int(candidate["pull_number"]))
            blockers, absent_now = fresh_candidate_blockers(
                current_repository,
                current_branch,
                pull,
                history,
                candidate,
            )
            if not current_repository.can_push:
                blockers.append("push_permission_changed")
            return sorted(set(blockers)), absent_now

        for pending in plan["pending"]:
            with self._mutation_lease(
                policy.name, int(pending["issue_number"])
            ) as lease:
                try:
                    current = self.github.repository_branch(
                        policy.name, str(pending["branch"])
                    )
                except GitHubError:
                    actions.append(
                        {
                            **pending,
                            "outcome": "outcome_unknown",
                            "reasons": ["pending_reconciliation_failed"],
                            "public_write": False,
                        }
                    )
                    continue
                if current is None:
                    outcome = "reconciled_deleted"
                    reasons: tuple[str, ...] = ()
                    reconciliation = "pending_delete_absence_confirmed"
                else:
                    outcome = "failed"
                    reasons = (
                        "head_changed_after_pending_delete"
                        if str(current["head_sha"]) != str(pending["head_sha"])
                        else "pending_delete_not_applied",
                    )
                    reconciliation = "pending_delete_branch_present"
                audit(
                    pending,
                    attempt_id=str(pending["attempt_id"]),
                    stage="completed",
                    outcome=outcome,
                    lease=lease,
                    plan_digest=str(pending["plan_digest"]),
                    reasons=reasons,
                    reconciliation=reconciliation,
                    attempt_actor=str(pending["actor"]),
                )
                warning = self._save_branch_cleanup_checkpoint(
                    pending,
                    outcome=outcome,
                    plan_digest=str(pending["plan_digest"]),
                    reasons=reasons,
                )
                action = {
                    **pending,
                    "outcome": outcome,
                    "reasons": list(reasons),
                    "public_write": False,
                }
                if warning:
                    action["warning"] = warning
                actions.append(action)

        for absent in plan["absent"]:
            with self._mutation_lease(
                policy.name, int(absent["issue_number"])
            ) as lease:
                attempt_id = uuid.uuid4().hex
                freshness_failed = False
                try:
                    blockers, absent_now = fresh_facts(absent)
                except (GitHubError, KeyError, TypeError, ValueError):
                    blockers, absent_now = ["freshness_read_failed"], False
                    freshness_failed = True
                if not absent_now and not freshness_failed:
                    blockers.append("branch_reappeared_after_plan")
                blockers = sorted(set(blockers))
                outcome = "already_absent" if absent_now and not blockers else "blocked"
                audit(
                    absent,
                    attempt_id=attempt_id,
                    stage="completed",
                    outcome=outcome,
                    lease=lease,
                    plan_digest=str(plan["plan_digest"]),
                    reasons=tuple(blockers),
                    reconciliation=(
                        "fresh_apply_confirmed_absence"
                        if outcome == "already_absent"
                        else "freshness_blocked_absence_completion"
                    ),
                )
                warning = self._save_branch_cleanup_checkpoint(
                    absent,
                    outcome=outcome,
                    plan_digest=str(plan["plan_digest"]),
                    reasons=tuple(blockers),
                )
                action = {
                    **absent,
                    "attempt_id": attempt_id,
                    "outcome": outcome,
                    "reasons": blockers,
                    "public_write": False,
                }
                if warning:
                    action["warning"] = warning
                actions.append(action)

        for candidate in plan["candidates"]:
            with self._mutation_lease(
                policy.name, int(candidate["issue_number"])
            ) as lease:
                attempt_id = uuid.uuid4().hex
                try:
                    blockers, absent_now = fresh_facts(candidate)
                except (GitHubError, KeyError, TypeError, ValueError):
                    actions.append(
                        {
                            **candidate,
                            "attempt_id": attempt_id,
                            "outcome": "failed",
                            "reasons": ["freshness_read_failed"],
                            "public_write": False,
                        }
                    )
                    continue
                if absent_now or blockers:
                    outcome = "blocked" if blockers else "already_absent"
                    reasons = tuple(blockers)
                    audit(
                        candidate,
                        attempt_id=attempt_id,
                        stage="completed",
                        outcome=outcome,
                        lease=lease,
                        plan_digest=str(plan["plan_digest"]),
                        reasons=reasons,
                        reconciliation=(
                            "branch_absent_before_delete"
                            if absent_now
                            else "freshness_blocked_delete"
                        ),
                    )
                    warning = self._save_branch_cleanup_checkpoint(
                        candidate,
                        outcome=outcome,
                        plan_digest=str(plan["plan_digest"]),
                        reasons=reasons,
                    )
                    action = {
                        **candidate,
                        "attempt_id": attempt_id,
                        "outcome": outcome,
                        "reasons": list(reasons),
                        "public_write": False,
                    }
                    if warning:
                        action["warning"] = warning
                    actions.append(action)
                    continue

                audit(
                    candidate,
                    attempt_id=attempt_id,
                    stage="applying",
                    outcome="pending",
                    lease=lease,
                    plan_digest=str(plan["plan_digest"]),
                    reconciliation="fresh_candidate_accepted",
                )
                delete_error = ""
                try:
                    self.store.validate_run_lease(lease)
                    public_write = True
                    self.workspaces.delete_remote_branch(
                        policy.name,
                        str(candidate["branch"]),
                        expected_sha=str(candidate["head_sha"]),
                    )
                except (WorkspaceError, OSError) as exc:
                    delete_error = str(exc)
                try:
                    remaining = self.github.repository_branch(
                        policy.name, str(candidate["branch"])
                    )
                except GitHubError:
                    remaining = "unknown"
                if remaining == "unknown":
                    actions.append(
                        {
                            **candidate,
                            "attempt_id": attempt_id,
                            "outcome": "outcome_unknown",
                            "reasons": ["delete_confirmation_failed"],
                            "public_write": True,
                        }
                    )
                    self._save_branch_cleanup_checkpoint(
                        candidate,
                        outcome="outcome_unknown",
                        plan_digest=str(plan["plan_digest"]),
                        reasons=("delete_confirmation_failed",),
                    )
                    continue
                if remaining is None:
                    outcome = "reconciled_deleted" if delete_error else "deleted"
                    reasons = ()
                    reconciliation = (
                        "absence_confirmed_after_delete_error"
                        if delete_error
                        else "absence_confirmed_after_delete"
                    )
                else:
                    outcome = "failed"
                    reasons = (
                        "head_changed_during_delete"
                        if str(remaining["head_sha"]) != str(candidate["head_sha"])
                        else "leased_delete_failed_branch_present",
                    )
                    reconciliation = "branch_present_after_delete"
                audit(
                    candidate,
                    attempt_id=attempt_id,
                    stage="completed",
                    outcome=outcome,
                    lease=lease,
                    plan_digest=str(plan["plan_digest"]),
                    reasons=reasons,
                    write=True,
                    reconciliation=reconciliation,
                )
                warning = self._save_branch_cleanup_checkpoint(
                    candidate,
                    outcome=outcome,
                    plan_digest=str(plan["plan_digest"]),
                    reasons=reasons,
                )
                action = {
                    **candidate,
                    "attempt_id": attempt_id,
                    "outcome": outcome,
                    "reasons": list(reasons),
                    "public_write": True,
                }
                if warning:
                    action["warning"] = warning
                actions.append(action)

        refresh_error = ""
        try:
            remaining_plan = self.branch_cleanup_plan(policy.name)
        except (GitHubError, StoreError, TypeError, ValueError) as exc:
            remaining_plan = None
            refresh_error = str(exc)[:500]
        complete = (
            all(
                str(action["outcome"]) in SUCCESSFUL_CLEANUP_OUTCOMES
                for action in actions
            )
            and remaining_plan is not None
        )
        if remaining_plan is not None and (
            remaining_plan["counts"]["candidates"]
            or remaining_plan["counts"]["pending"]
        ):
            complete = False
        result = {
            "schema_version": 1,
            "repository": policy.name.casefold(),
            "plan_digest": str(plan["plan_digest"]),
            "complete": complete,
            "actions": actions,
            "remaining_plan": remaining_plan,
            "harness_invoked": False,
            "workspace_modified": False,
            "public_write": public_write,
        }
        if refresh_error:
            result["refresh_error"] = refresh_error
        return result

    def maintainer_inbox(self, repository: str, *, limit: int = 50) -> dict[str, Any]:
        """Aggregate bounded local and online facts without invoking a Harness."""
        policy = self.policy(repository)
        observed_at = datetime.now(UTC).replace(microsecond=0).isoformat()
        portfolio = None
        error = ""
        try:
            portfolio = self.portfolio_snapshot(policy.name)
        except GitHubError as exc:
            error = str(exc)
        return build_maintainer_inbox(
            policy.name,
            proposals=self.store.staged_issue_proposals(policy.name),
            runs=self.store.latest_runs_for_repository(policy.name),
            portfolio=portfolio,
            merge_outcomes=self.store.latest_merge_outcomes(policy.name),
            observed_at=observed_at,
            error=error,
            limit=min(max(limit, 1), 500),
        )

    def _portfolio_snapshot_from_pulls(
        self,
        policy: RepositoryPolicy,
        pulls: tuple[PullRequest, ...],
        *,
        expected_digest: str = "",
    ) -> dict[str, Any]:
        return portfolio_from_pulls(
            self.github, policy, pulls, expected_digest=expected_digest
        )

    def _dependency_target_states(
        self,
        repository: str,
        target_numbers: set[int],
        *,
        open_pulls: tuple[PullRequest, ...] = (),
    ) -> dict[tuple[str, int], dict[str, Any]]:
        normalized_repository = repository.casefold()
        result = {
            (normalized_repository, int(pull.number)): {
                "state": "open",
                "merged": False,
                "head_sha": str(pull.head_sha),
                "url": str(pull.url),
            }
            for pull in open_pulls
            if int(pull.number) in target_numbers
        }
        for target_number in sorted(target_numbers):
            key = (normalized_repository, target_number)
            if key in result:
                continue
            try:
                pull = self.github.pull_request(repository, target_number)
            except GitHubError as exc:
                state = "missing" if "failed (404)" in str(exc) else "unknown"
                result[key] = {"state": state, "merged": False, "error": str(exc)[:500]}
                continue
            result[key] = {
                "state": "merged" if pull.merged else pull.state.casefold(),
                "merged": pull.merged,
                "head_sha": pull.head_sha,
                "url": pull.url,
            }
        return result

    @staticmethod
    def _recent_ci_runs(
        runs: tuple[dict[str, Any], ...], *, exclude_sha: str = ""
    ) -> list[dict[str, Any]]:
        values = [
            value
            for value in runs
            if not exclude_sha or str(value.get("head_sha") or "") != exclude_sha
        ]
        return sorted(
            values,
            key=lambda value: (
                str(value.get("created_at") or ""),
                int(value.get("id") or 0),
            ),
            reverse=True,
        )[:MAX_COMPARISON_RUNS]

    def _ci_jobs_for_runs(
        self,
        repository: str,
        runs: list[dict[str, Any]],
        *,
        source: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        jobs: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for run in runs:
            try:
                run_jobs = self.github.workflow_jobs(repository, int(run["id"]))
            except GitHubError as exc:
                errors.append(
                    {
                        "source": source,
                        "run_id": int(run["id"]),
                        "reason": redact_ci_log(str(exc))[:500],
                    }
                )
                continue
            for job in run_jobs:
                jobs.append(
                    {
                        **job,
                        "head_sha": str(
                            job.get("head_sha") or run.get("head_sha") or ""
                        ),
                        "workflow_name": str(
                            job.get("workflow_name") or run.get("name") or ""
                        ),
                    }
                )
        return jobs, errors

    def ci_failure_analysis(self, repository: str, pull_number: int) -> dict[str, Any]:
        """Classify current CI failures without writes, reruns, or Harness calls."""
        policy = self.policy(repository)
        if pull_number < 1:
            raise ValueError("pull_number must be positive")
        pull = self.github.pull_request(policy.name, pull_number)
        if not re.fullmatch(r"[a-f0-9]{40}", pull.head_sha):
            raise GitHubError("pull request head SHA is unavailable")
        checks = self.github.check_runs(policy.name, pull.head_sha)
        failed_checks = [
            value
            for value in checks
            if str(value.get("conclusion") or "").casefold() in FAILED_CONCLUSIONS
        ]
        if not failed_checks:
            material = {
                "schema_version": 1,
                "repository": policy.name.casefold(),
                "pull_number": pull_number,
                "head_sha": pull.head_sha,
                "base_sha": pull.base_sha,
                "complete": True,
                "failures": [],
                "errors": [],
                "errors_omitted": 0,
                "comparison": {
                    "current_head_run_ids": [],
                    "same_pr_history_run_ids": [],
                    "base_run_ids": [],
                },
            }
            return {
                **finalize_ci_analysis(material),
                "harness_invoked": False,
                "workflow_rerun": False,
                "raw_logs_persisted": False,
                "local_write": False,
                "public_write": False,
            }

        analyzable_checks = [
            value
            for value in sorted(failed_checks, key=lambda item: int(item["id"]))
            if str(value.get("app_slug") or "") == "github-actions"
        ][:MAX_CURRENT_LOGS]
        analyzable_check_ids = {int(value["id"]) for value in analyzable_checks}
        current_run_ids = sorted(
            {
                int(match.group(1))
                for check in analyzable_checks
                if (
                    match := re.search(
                        r"/actions/runs/(\d+)(?:/job/\d+)?/?$",
                        str(check.get("url") or ""),
                    )
                )
            }
        )
        current_runs = [
            {"id": value, "head_sha": pull.head_sha} for value in current_run_ids
        ]
        base_runs = (
            self._recent_ci_runs(
                self.github.workflow_runs(
                    policy.name,
                    head_sha=pull.base_sha,
                    event="push",
                    limit=MAX_COMPARISON_RUNS,
                )
            )
            if analyzable_checks and re.fullmatch(r"[a-f0-9]{40}", pull.base_sha)
            else []
        )
        history_runs = (
            self._recent_ci_runs(
                tuple(
                    value
                    for value in self.github.workflow_runs(
                        policy.name,
                        branch=pull.head_branch,
                        event="pull_request",
                        limit=MAX_COMPARISON_RUNS * 2,
                    )
                    if pull_number in value.get("pull_numbers", ())
                ),
                exclude_sha=pull.head_sha,
            )
            if analyzable_checks and pull.head_branch
            else []
        )
        current_jobs, current_errors = self._ci_jobs_for_runs(
            policy.name, current_runs, source="current_head"
        )
        history_jobs, history_errors = self._ci_jobs_for_runs(
            policy.name, history_runs, source="same_pr_history"
        )
        base_jobs, base_errors = self._ci_jobs_for_runs(
            policy.name, base_runs, source="current_base"
        )
        errors = [*current_errors, *history_errors, *base_errors]
        log_cache: dict[int, dict[str, Any]] = {}
        current_log_count = 0
        comparison_log_count = 0

        def fingerprint(job: dict[str, Any], *, comparison: bool) -> dict[str, Any]:
            nonlocal comparison_log_count, current_log_count
            job_id = int(job.get("id") or 0)
            cached = log_cache.get(job_id)
            if cached is not None:
                return {**job, **cached}
            if comparison and comparison_log_count >= MAX_COMPARISON_LOGS:
                result = {"fingerprint": "", "log_error": "comparison_log_limit"}
                errors.append(
                    {
                        "source": "comparison_log",
                        "job_id": job_id,
                        "reason": "comparison_log_limit",
                    }
                )
                log_cache[job_id] = result
                return {**job, **result}
            if not comparison and current_log_count >= MAX_CURRENT_LOGS:
                result = {"fingerprint": "", "log_error": "current_log_limit"}
                errors.append(
                    {
                        "source": "current_log",
                        "job_id": job_id,
                        "reason": "current_log_limit",
                    }
                )
                log_cache[job_id] = result
                return {**job, **result}
            if comparison:
                comparison_log_count += 1
            else:
                current_log_count += 1
            try:
                log = self.github.workflow_job_log(
                    policy.name, job_id, max_bytes=MAX_LOG_BYTES
                )
            except GitHubError as exc:
                result = {
                    "fingerprint": "",
                    "log_error": redact_ci_log(str(exc))[:500],
                }
                errors.append(
                    {
                        "source": "comparison_log" if comparison else "current_log",
                        "job_id": job_id,
                        "reason": result["log_error"],
                    }
                )
            else:
                result = fingerprint_failure(
                    job,
                    log=str(log["text"]),
                    log_bytes=int(log["bytes_read"]),
                    log_truncated=bool(log["truncated"]),
                )
            log_cache[job_id] = result
            return {**job, **result}

        failures = []
        for check in sorted(failed_checks, key=lambda value: int(value["id"])):
            if (
                str(check.get("app_slug") or "") == "github-actions"
                and int(check["id"]) not in analyzable_check_ids
            ):
                errors.append(
                    {
                        "source": "current_log",
                        "check_run_id": int(check["id"]),
                        "reason": "current_log_limit",
                    }
                )
                failures.append(
                    {
                        "check": compact_check(check),
                        "classification": "unknown",
                        "confidence": "none",
                        "reason": "current failure exceeds the bounded analysis limit",
                        "compared_run_ids": [],
                        "same_pr_history_run_ids": [],
                        "log_error": "current_log_limit",
                    }
                )
                continue
            candidates = [
                job
                for job in current_jobs
                if int(job.get("check_run_id") or 0) == int(check["id"])
            ]
            if not candidates:
                run_match = re.search(
                    r"/actions/runs/(\d+)(?:/job/\d+)?/?$",
                    str(check.get("url") or ""),
                )
                expected_run_id = int(run_match.group(1)) if run_match else 0
                candidates = [
                    job
                    for job in current_jobs
                    if int(job.get("run_id") or 0) == expected_run_id
                    if str(job.get("name") or "").casefold()
                    == str(check.get("name") or "").casefold()
                    and str(job.get("conclusion") or "").casefold()
                    in FAILED_CONCLUSIONS
                ]
            if str(check.get("app_slug") or "") != "github-actions" or not candidates:
                failures.append(
                    {
                        "check": compact_check(check),
                        "classification": "unknown",
                        "confidence": "none",
                        "reason": "no readable GitHub Actions job matched this check",
                        "compared_run_ids": [],
                        "same_pr_history_run_ids": [],
                    }
                )
                continue
            current_job = fingerprint(
                max(
                    candidates,
                    key=lambda value: (
                        int(value.get("run_attempt") or 0),
                        int(value.get("id") or 0),
                    ),
                ),
                comparison=False,
            )

            evidence_complete = not errors and bool(current_job.get("fingerprint"))

            def comparable(
                values: list[dict[str, Any]], reference: dict[str, Any] = current_job
            ) -> list[dict[str, Any]]:
                nonlocal evidence_complete
                result = []
                for value in values:
                    if int(value.get("id") or 0) == int(reference.get("id") or 0):
                        continue
                    if not same_job(reference, value):
                        continue
                    if (
                        str(value.get("conclusion") or "").casefold()
                        in FAILED_CONCLUSIONS
                    ):
                        value = fingerprint(value, comparison=True)
                        if not value.get("fingerprint"):
                            evidence_complete = False
                    result.append(value)
                return result

            same_head = comparable(current_jobs)
            pull_history = comparable(history_jobs)
            baseline = comparable(base_jobs)
            classification = classify_failure(
                {
                    "job": current_job,
                    "fingerprint": current_job.get("fingerprint", ""),
                    "infrastructure_signals": current_job.get(
                        "infrastructure_signals", []
                    ),
                },
                same_head=same_head,
                pull_history=pull_history,
                baseline=baseline,
                evidence_complete=evidence_complete,
            )
            failures.append(
                {
                    "check": compact_check(check),
                    "job": compact_job(current_job),
                    "fingerprint": str(current_job.get("fingerprint") or ""),
                    "fingerprint_material": current_job.get("fingerprint_material", {}),
                    "log_excerpt": current_job.get("log_excerpt", []),
                    "log_bytes_read": int(current_job.get("log_bytes_read") or 0),
                    "log_truncated": bool(current_job.get("log_truncated")),
                    "log_error": str(current_job.get("log_error") or ""),
                    "infrastructure_signals": current_job.get(
                        "infrastructure_signals", []
                    ),
                    **classification,
                }
            )

        complete = (
            not errors
            and all(
                bool(value.get("fingerprint"))
                for value in failures
                if value.get("job") is not None
            )
            and all(value.get("job") is not None for value in failures)
        )
        material = {
            "schema_version": 1,
            "repository": policy.name.casefold(),
            "pull_number": pull_number,
            "head_sha": pull.head_sha,
            "base_sha": pull.base_sha,
            "complete": complete,
            "failures": failures,
            "errors": errors[:50],
            "errors_omitted": max(0, len(errors) - 50),
            "comparison": {
                "current_head_run_ids": current_run_ids,
                "same_pr_history_run_ids": sorted(
                    int(value["id"]) for value in history_runs
                ),
                "base_run_ids": sorted(int(value["id"]) for value in base_runs),
            },
        }
        return {
            **finalize_ci_analysis(material),
            "harness_invoked": False,
            "workflow_rerun": False,
            "raw_logs_persisted": False,
            "local_write": False,
            "public_write": False,
        }

    def portfolio_dependency_plan(
        self, repository: str, *, expected_digest: str = ""
    ) -> dict[str, Any]:
        """Build a deterministic dependency plan without GitHub or workspace writes."""
        policy = self.policy(repository)
        if expected_digest and not re.fullmatch(r"[a-f0-9]{64}", expected_digest):
            raise ValueError(
                "expected dependency plan digest must be 64 lowercase hex chars"
            )
        pulls = self.github.open_pull_requests(policy.name)
        _portfolio, result = self._portfolio_dependency_plan_from_pulls(policy, pulls)
        digest = str(result["plan_digest"])
        return {
            **result,
            "expected_digest": expected_digest,
            "matches_expected_digest": (
                digest == expected_digest if expected_digest else None
            ),
        }

    def _portfolio_dependency_plan_from_pulls(
        self, policy: RepositoryPolicy, pulls: tuple[PullRequest, ...]
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        portfolio = self._portfolio_snapshot_from_pulls(policy, pulls)
        snapshot = {
            **portfolio["snapshot"],
            "snapshot_digest": portfolio["snapshot_digest"],
        }
        declarations = [
            declaration
            for pull in pulls
            for declaration in parse_dependency_declarations(
                policy.name,
                pull.number,
                pull.head_sha,
                pull.body,
                actor=pull.author,
            )
        ]
        open_pull_numbers = {pull.number for pull in pulls}
        attestations = [
            value
            for value in self.store.latest_portfolio_dependency_events(policy.name)
            if int(value["pull_number"]) in open_pull_numbers
        ]
        targets = {
            int(value["dependency_number"])
            for value in declarations
            if str(value["dependency_repository"]).casefold() == policy.name.casefold()
        }
        targets.update(
            int(value["dependency_number"])
            for value in attestations
            if str(value.get("action") or "") == "confirm"
        )
        target_states = self._dependency_target_states(
            policy.name, targets, open_pulls=pulls
        )
        plan = build_dependency_plan(
            snapshot, declarations, attestations, target_states
        )
        digest = str(plan.pop("plan_digest"))
        return portfolio, {
            "plan_digest": digest,
            "plan": plan,
            "harness_invoked": False,
            "workspace_modified": False,
            "local_write": False,
            "public_write": False,
        }

    def attest_portfolio_dependency(
        self,
        repository: str,
        *,
        pull_number: int,
        dependency_number: int,
        action: str,
        reviewed_by: str,
    ) -> dict[str, Any]:
        """Append an explicit, identity-checked local dependency attestation."""
        policy = self.policy(repository)
        if pull_number < 1 or dependency_number < 1:
            raise ValueError("dependency pull numbers must be positive")
        if pull_number == dependency_number:
            raise ValueError("a pull request cannot depend on itself")
        if action not in {"confirm", "revoke"}:
            raise ValueError("dependency action must be confirm or revoke")
        if os.environ.get("REPOSTEWARD_ENABLE_DEPENDENCY_ATTESTATION") != "1":
            raise PolicyError(
                "dependency attestation is disabled; set "
                "REPOSTEWARD_ENABLE_DEPENDENCY_ATTESTATION=1 for this command"
            )
        actor = reviewed_by.strip()
        if actor.casefold() != self.config.github.login.casefold():
            raise PolicyError("--reviewed-by must match the configured GitHub login")
        if (
            policy.mode != "maintainer"
            or policy.submission_strategy != "same-repository"
        ):
            raise PolicyError("dependency attestation requires maintainer mode")
        if self.github.authenticated_login().casefold() != actor.casefold():
            raise PolicyError(
                "authenticated GitHub login differs from reviewed identity"
            )
        if not self.github.repository(policy.name).can_push:
            raise PolicyError(
                "authenticated GitHub login cannot maintain this repository"
            )
        pull = self.github.pull_request(policy.name, pull_number)
        if pull.state.casefold() != "open":
            raise PolicyError("dependency source pull request is not open")
        if action == "confirm":
            self.github.pull_request(policy.name, dependency_number)
        elif action == "revoke":
            existing = self.store.latest_portfolio_dependency_events(
                policy.name, pull_number=pull_number
            )
            if not any(
                int(value["dependency_number"]) == dependency_number
                for value in existing
            ):
                raise PolicyError(
                    "there is no dependency confirmation history to revoke"
                )
        audit = self.store.append_portfolio_dependency_event(
            repository=policy.name,
            pull_number=pull_number,
            dependency_number=dependency_number,
            head_sha=pull.head_sha,
            action=action,
            actor=actor,
        )
        return {
            "repository": policy.name.casefold(),
            "pull_number": pull_number,
            "dependency_number": dependency_number,
            "action": action,
            "audit": audit,
            "local_write": True,
            "public_write": False,
        }

    def portfolio_dependency_events(
        self, repository: str, *, pull_number: int = 0, limit: int = 100
    ) -> dict[str, Any]:
        policy = self.policy(repository)
        if pull_number < 0:
            raise ValueError("pull_number must not be negative")
        events = self.store.portfolio_dependency_events(
            policy.name, pull_number=pull_number, limit=limit
        )
        return {
            "repository": policy.name.casefold(),
            "pull_number": pull_number,
            "events": [
                {
                    key: value[key]
                    for key in (
                        "sequence",
                        "id",
                        "pull_number",
                        "dependency_number",
                        "head_sha",
                        "action",
                        "actor",
                        "source",
                        "event_digest",
                        "created_at",
                    )
                }
                for value in events
            ],
            "public_write": False,
        }

    def batch_plan(
        self,
        repository: str,
        *,
        expected_digest: str = "",
        max_parallel: int = 4,
    ) -> dict[str, Any]:
        """Build a stable merge-train plan without writes or Harness calls."""
        policy = self.policy(repository)
        if expected_digest and not re.fullmatch(r"[a-f0-9]{64}", expected_digest):
            raise ValueError("expected batch digest must be 64 lowercase hex chars")
        pulls = self.github.open_pull_requests(policy.name)
        portfolio, dependency = self._portfolio_dependency_plan_from_pulls(
            policy, pulls
        )
        snapshot = {
            **portfolio["snapshot"],
            "snapshot_digest": portfolio["snapshot_digest"],
        }
        dependency_plan = {
            **dependency["plan"],
            "plan_digest": dependency["plan_digest"],
        }
        runs = self.store.latest_runs_for_repository(policy.name)
        for run in runs:
            details = run.get("details")
            worktree = (
                Path(str(details.get("worktree") or "")).expanduser()
                if isinstance(details, dict)
                else Path()
            )
            run["batch_worktree_available"] = bool(
                isinstance(details, dict)
                and details.get("worktree")
                and (worktree / ".git").exists()
            )
        plan = build_batch_plan(
            snapshot,
            dependency_plan,
            runs,
            wip_limit=effective_capacity_limit(
                self.config.safety.max_active_pull_requests,
                policy.max_active_pull_requests,
            ),
            max_parallel=max_parallel,
        )
        digest = str(plan.pop("batch_digest"))
        return {
            "batch_digest": digest,
            "expected_digest": expected_digest,
            "matches_expected_digest": (
                digest == expected_digest if expected_digest else None
            ),
            "plan": plan,
            "harness_invoked": False,
            "workspace_modified": False,
            "local_write": False,
            "public_write": False,
        }

    def batch_apply(
        self,
        repository: str,
        *,
        expected_digest: str,
        reviewed_by: str,
        max_parallel: int = 4,
        priority: int = 100,
    ) -> dict[str, Any]:
        """Revalidate one reviewed plan and persist its serialized train tasks."""
        if os.environ.get("REPOSTEWARD_ENABLE_BATCH_APPLY") != "1":
            raise PolicyError(
                "batch apply is disabled; set REPOSTEWARD_ENABLE_BATCH_APPLY=1"
            )
        actor = reviewed_by.strip()
        if actor.casefold() != self.config.github.login.casefold():
            raise PolicyError("--reviewed-by must match the configured GitHub login")
        if not expected_digest:
            raise ValueError("batch apply requires a reviewed --expected-digest")
        result = self.batch_plan(
            repository,
            expected_digest=expected_digest,
            max_parallel=max_parallel,
        )
        if not result["matches_expected_digest"]:
            raise PolicyError("batch plan is stale; inspect and review the latest plan")
        plan = result["plan"]
        if not plan["complete"]:
            raise PolicyError("batch facts are incomplete; no tasks were enqueued")
        entries = {int(value["pull_number"]): value for value in plan["pull_requests"]}
        tasks = []
        dependency_task_id = ""
        order = list(plan["queue_order"])
        for offset, pull_number in enumerate(order):
            entry = entries[int(pull_number)]
            task = self.enqueue_task(
                repository,
                action="batch-advance",
                issue_number=int(entry["issue_number"]),
                pull_number=int(entry["pull_number"]),
                run_id=str(entry["run_id"]),
                priority=max(-1_000, min(1_000, priority - offset)),
                depends_on_task_id=dependency_task_id,
                max_attempts=20,
                idempotency_key=f"batch:{expected_digest}:{pull_number}",
                reviewed_by=actor,
                batch_plan_digest=expected_digest,
                batch_head_sha=str(entry["head_sha"]),
                batch_base_sha=str(entry["base_sha"]),
                batch_verified_base_sha=str(entry["verified_base_sha"]),
            )["task"]
            dependency_task_id = str(task["id"])
            tasks.append(
                {
                    key: task[key]
                    for key in (
                        "id",
                        "action",
                        "pull_number",
                        "state",
                        "depends_on_task_id",
                        "idempotent",
                    )
                }
            )
        return {
            "repository": plan["repository"],
            "batch_digest": expected_digest,
            "queue_order": order,
            "tasks": tasks,
            "blocked_pull_requests": plan["blocked_pull_requests"],
            "local_write": bool(tasks),
            "public_write": False,
            "next_action": "review queue state, then explicitly run queue apply",
        }

    @staticmethod
    def _batch_git(
        worktree: Path, arguments: list[str], *, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        result = _pipe().subprocess.run(
            ["git", *arguments],
            cwd=worktree,
            check=False,
            capture_output=True,
            text=True,
            env=sanitized_environment(keep_codex_credentials=False),
        )
        if check and result.returncode:
            message = result.stderr.strip() or result.stdout.strip()
            raise WorkspaceError(f"git {' '.join(arguments[:2])} failed: {message}")
        return result

    def _batch_replay(
        self,
        source_run: dict[str, Any],
        *,
        pull_number: int,
        reviewed_by: str,
        batch_plan_digest: str,
        root_run_id: str,
        planned_base_sha: str,
    ) -> dict[str, Any]:
        repository = str(source_run["repository"])
        issue_number = int(source_run["issue_number"])
        with self._mutation_lease(repository, issue_number) as lease:
            current = self.store.latest_run(repository, issue_number)
            if current is None or str(current["id"]) != str(source_run["id"]):
                raise PolicyError("batch source run changed before replay")
            if str(current["status"]) != "submitted":
                raise PolicyError("batch replay requires a submitted run")
            details = current.get("details", {})
            if not isinstance(details, dict):
                raise PolicyError("batch source run details are unavailable")
            snapshot = self.github.pull_request_merge_snapshot(repository, pull_number)
            if str(snapshot.get("state") or "").casefold() != "open":
                raise PolicyError("batch pull request is no longer open")
            if str(snapshot.get("head_sha") or "") != str(
                details.get("commit_sha") or ""
            ):
                raise PolicyError("batch pull request head changed before replay")
            if str(snapshot.get("base_branch") or "") != str(
                details.get("base_branch") or ""
            ):
                raise PolicyError("batch pull request base branch changed")
            old_base = str(details.get("base_commit") or "")
            new_base = str(snapshot.get("base_sha") or "")
            if old_base == new_base:
                raise _pipe().BatchDeferred("base already current; re-read merge facts")
            worktree = Path(str(details.get("worktree") or "")).expanduser().resolve()
            if not (worktree / ".git").exists():
                raise PolicyError("batch replay worktree is unavailable")
            if self._batch_git(worktree, ["status", "--porcelain"]).stdout.strip():
                raise PolicyError("batch replay worktree has uncommitted changes")
            head = self._revision(worktree)
            if head != str(details.get("commit_sha") or ""):
                raise PolicyError("batch replay worktree head changed")
            base_branch = str(details["base_branch"])
            self._batch_git(
                worktree,
                [
                    "fetch",
                    "--no-tags",
                    "origin",
                    f"+refs/heads/{base_branch}:refs/remotes/origin/{base_branch}",
                ],
            )
            if self._revision(worktree, f"origin/{base_branch}") != new_base:
                raise PolicyError("fetched base differs from reviewed GitHub facts")
            if (
                self._batch_git(
                    worktree,
                    ["merge-base", "--is-ancestor", planned_base_sha, new_base],
                    check=False,
                ).returncode
                != 0
            ):
                raise PolicyError("base history was rewritten after batch planning")
            ancestry = self._batch_git(
                worktree,
                ["merge-base", "--is-ancestor", old_base, head],
                check=False,
            )
            if ancestry.returncode:
                raise PolicyError("verified base is not an ancestor of the batch head")
            if self._batch_git(
                worktree, ["rev-list", "--merges", f"{old_base}..{head}"]
            ).stdout.strip():
                raise PolicyError("batch replay does not rewrite merge commits")
            if (
                self._batch_git(
                    worktree,
                    ["merge-base", "--is-ancestor", new_base, head],
                    check=False,
                ).returncode
                != 0
            ):
                signing = "true" if self.config.github.sign_commits else "false"
                replay = self._batch_git(
                    worktree,
                    [
                        "-c",
                        f"commit.gpgsign={signing}",
                        "rebase",
                        "--onto",
                        new_base,
                        old_base,
                    ],
                    check=False,
                )
                if replay.returncode:
                    aborted = self._batch_git(
                        worktree, ["rebase", "--abort"], check=False
                    )
                    if aborted.returncode:
                        raise WorkspaceError(
                            "batch replay conflicted and git rebase --abort failed"
                        )
                    raise _pipe().BatchConflictError(
                        "batch replay conflicted; worktree was restored for manual repair"
                    )
            agent = details.get("agent_result", {})
            if not isinstance(agent, dict):
                raise PolicyError("batch source verification commands are unavailable")
            raw_commands = agent.get("verification_commands", ())
            commands = (
                tuple(str(value) for value in raw_commands)
                if isinstance(raw_commands, (list, tuple))
                else ()
            )
            if not commands:
                raise PolicyError("batch replay cannot reproduce source verification")
            packet = self._adopt_leased(
                repository,
                issue_number,
                worktree=worktree,
                summary_text=str(
                    agent.get("summary") or "Replayed onto the latest base."
                ),
                implementation_notes=(
                    "Deterministic Git replay onto the reviewed base; reused the exact "
                    "source verification commands without invoking a Harness."
                ),
                verification_commands=commands,
            )
            successor = self.store.latest_run(repository, issue_number)
            if successor is None or str(successor["id"]) != str(packet["run_id"]):
                raise StoreError("batch replay successor run was not persisted")
            successor_details = dict(successor["details"])
            successor_details["batch_replay"] = {
                "root_run_id": root_run_id,
                "source_run_id": str(source_run["id"]),
                "batch_plan_digest": batch_plan_digest,
                "source_head_sha": head,
                "base_sha": new_base,
            }
            self.store.update_run(
                str(successor["id"]),
                status="ready",
                details=successor_details,
                lease=lease,
            )
            return self._submit_leased(
                repository,
                issue_number,
                reviewed_by=reviewed_by,
                mutation_lease=lease,
            )

    def batch_advance(
        self,
        run_id: str,
        *,
        pull_number: int,
        reviewed_by: str,
        batch_plan_digest: str,
        planned_head_sha: str,
        planned_base_sha: str,
        planned_verified_base_sha: str,
    ) -> dict[str, Any]:
        """Advance one queued PR through replay, verification and existing gates."""
        if os.environ.get("REPOSTEWARD_ENABLE_BATCH_APPLY") != "1":
            raise PolicyError(
                "batch execution is disabled; set REPOSTEWARD_ENABLE_BATCH_APPLY=1"
            )
        if reviewed_by.casefold() != self.config.github.login.casefold():
            raise PolicyError("batch reviewed identity no longer matches configuration")
        root = self.store.run(run_id)
        if root is None:
            raise KeyError(f"batch root run not found: {run_id}")
        repository = str(root["repository"])
        issue_number = int(root["issue_number"])
        latest = self.store.latest_run(repository, issue_number)
        if latest is None:
            raise PolicyError("batch tracked run is unavailable")
        latest_details = latest.get("details", {})
        if not isinstance(latest_details, dict):
            raise PolicyError("batch tracked run details are unavailable")
        if str(latest["id"]) != run_id:
            replay = latest_details.get("batch_replay")
            if not isinstance(replay, dict) or (
                str(replay.get("root_run_id") or "") != run_id
                or str(replay.get("batch_plan_digest") or "") != batch_plan_digest
            ):
                raise PolicyError("batch run was superseded outside the reviewed train")

        pull = self.github.pull_request(repository, pull_number)
        if pull.merged:
            return {
                "run_id": str(latest["id"]),
                "pr_number": pull_number,
                "status": "merged",
                "merged": True,
                "idempotent": True,
                "public_write": False,
            }
        if pull.state.casefold() != "open":
            raise PolicyError("batch pull request is not open")
        if str(latest["id"]) == run_id:
            if pull.head_sha != planned_head_sha:
                raise PolicyError("batch pull request head changed after planning")
            if (
                str(latest_details.get("base_commit") or "")
                != planned_verified_base_sha
            ):
                raise PolicyError("batch verified base changed after planning")
        if str(latest_details.get("branch") or "") != pull.head_branch:
            raise PolicyError("batch tracked branch changed")

        if str(latest["status"]) == "ready":
            submitted = self.submit(repository, issue_number, reviewed_by=reviewed_by)
            raise _pipe().BatchDeferred(
                "batch submitted a newly verified head; wait for current CI",
                public_write=bool(submitted.get("public_write")),
            )
        if str(latest["status"]) != "submitted":
            raise PolicyError("batch latest run is not ready or submitted")
        if pull.head_sha != str(latest_details.get("commit_sha") or ""):
            raise PolicyError("batch pull request head differs from the verified run")
        if pull.base_sha != str(latest_details.get("base_commit") or ""):
            submitted = self._batch_replay(
                latest,
                pull_number=pull_number,
                reviewed_by=reviewed_by,
                batch_plan_digest=batch_plan_digest,
                root_run_id=run_id,
                planned_base_sha=planned_base_sha,
            )
            raise _pipe().BatchDeferred(
                "batch replayed and submitted the head; wait for current CI",
                public_write=bool(submitted.get("public_write")),
            )

        (
            _run,
            _details,
            policy,
            _number,
            snapshot,
            decision,
            _raw,
            _activity,
        ) = self._current_merge_evaluation(str(latest["id"]))
        reason_codes = {value.code for value in decision.reasons}
        if (
            reason_codes & {"base_changed", "dependency_blocked"}
            or "required_check_pending" in reason_codes
            or (
                "pull_not_mergeable" in reason_codes
                and snapshot.mergeable.casefold() in {"", "unknown"}
            )
        ):
            raise _pipe().BatchDeferred("batch is waiting for fresh GitHub merge facts")
        if reason_codes == {"review_not_approved"} and policy.owner_attestation:
            self.attest_owner_review(str(latest["id"]), reviewed_by=reviewed_by)
        elif reason_codes:
            raise PolicyError(
                "batch merge gates require manual attention: "
                + ", ".join(sorted(reason_codes))
            )
        evaluated = self.merge_decision(str(latest["id"]))
        if not evaluated["eligible"]:
            raise PolicyError("batch merge decision changed before execution")
        return self.execute_merge(
            str(latest["id"]),
            decision_id=str(evaluated["audit"]["id"]),
            reviewed_by=reviewed_by,
        )
