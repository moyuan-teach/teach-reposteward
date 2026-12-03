"""Storage statistics, usage reporting, GC & durable task queue workflow mixin."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import threading
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from reposteward.github.client import GitHubError
from reposteward.storage.store import QueueLease, Store, StoreError
from reposteward.storage.workspace import WorkspaceError
from reposteward.storage.workspace_storage import (
    WORKSPACE_KIND,
    delete_workspace,
    scan_workspaces,
    workspace_gc_inventory,
    workspace_statistics,
)
from reposteward.telemetry.usage import (
    build_usage_report,
)
from reposteward.workflows.policy import PolicyError


def _pipe() -> Any:
    from reposteward.workflows import pipeline

    return pipeline


class QueueStorageWorkflowMixin:
    def storage_statistics(
        self, *, repository: str = "", since_days: int = 0
    ) -> dict[str, Any]:
        if since_days < 0 or since_days > 36_500:
            raise ValueError("since_days must be between 0 and 36500")
        normalized = repository.casefold()
        if normalized:
            self.policy(normalized)
        cutoff = (
            (datetime.now(UTC) - timedelta(days=since_days)).isoformat()
            if since_days
            else ""
        )
        categories = self.store.storage_statistics(repository=normalized, cutoff=cutoff)
        run_safety = self.store.run_gc_safety()
        repositories = {
            run_id: str(value["repository"]) for run_id, value in run_safety.items()
        }
        logs: dict[str, dict[str, Any]] = {}
        runs_root = (self.config.state_dir / "runs").resolve()
        if runs_root.is_dir():
            for run_dir in runs_root.iterdir():
                if run_dir.is_symlink() or not run_dir.is_dir():
                    continue
                run_repository = repositories.get(run_dir.name, "")
                if not run_repository or (normalized and run_repository != normalized):
                    continue
                verification = run_dir / "verification"
                if verification.is_symlink() or not verification.is_dir():
                    continue
                group = logs.setdefault(
                    run_repository,
                    {
                        "repository": run_repository,
                        "category": "verification_log_cache",
                        "records": 0,
                        "bytes": 0,
                        "oldest_at": "",
                        "newest_at": "",
                    },
                )
                for path in verification.iterdir():
                    if path.is_symlink() or not path.is_file() or path.suffix != ".log":
                        continue
                    try:
                        stat = path.stat()
                    except OSError:
                        continue
                    timestamp = datetime.fromtimestamp(stat.st_mtime, UTC).isoformat()
                    if cutoff and timestamp < cutoff:
                        continue
                    group["records"] += 1
                    group["bytes"] += stat.st_size
                    group["oldest_at"] = min(
                        value for value in (group["oldest_at"], timestamp) if value
                    )
                    group["newest_at"] = max(group["newest_at"], timestamp)
        categories.extend(logs.values())
        workspace_inventory = scan_workspaces(
            self.config.workspace_dir,
            repositories=tuple(
                policy.name for policy in self.config.repositories.values()
            ),
            runs=run_safety,
        )
        workspace_categories, workspace_errors = workspace_statistics(
            workspace_inventory, repository=normalized, cutoff=cutoff
        )
        categories.extend(workspace_categories)
        categories.sort(key=lambda value: (value["repository"], value["category"]))
        database_files = []
        for suffix in ("", "-wal", "-shm"):
            path = Path(f"{self.store.path}{suffix}")
            if path.is_file() and not path.is_symlink():
                database_files.append({"name": path.name, "bytes": path.stat().st_size})
        return {
            "repository_filter": normalized,
            "since_days": since_days,
            "cutoff": cutoff,
            "categories": categories,
            "reported_logical_bytes": sum(value["bytes"] for value in categories),
            "database_physical_bytes": sum(value["bytes"] for value in database_files),
            "database_files": database_files,
            "workspace_scan_errors": workspace_errors[:100],
            "workspace_scan_errors_omitted": max(0, len(workspace_errors) - 100),
            "notes": (
                "Per-repository event payload bytes are referenced bytes; one deduplicated "
                "blob referenced by multiple repositories appears in each repository row."
            ),
            "public_write": False,
        }

    @staticmethod
    def _usage_boundary(value: str, *, end: bool) -> str:
        if not value:
            return ""
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("usage dates must use YYYY-MM-DD") from exc
        if parsed.isoformat() != value:
            raise ValueError("usage dates must use YYYY-MM-DD")
        if end:
            parsed += timedelta(days=1)
        return datetime.combine(parsed, datetime.min.time(), tzinfo=UTC).isoformat()

    def usage_report(
        self,
        repository: str,
        *,
        issue_number: int = 0,
        pull_number: int = 0,
        run_stage: str = "",
        harness: str = "",
        model: str = "",
        since: str = "",
        until: str = "",
        group_by: str = "pull-request",
        include_runs: bool = False,
    ) -> dict[str, Any]:
        """Aggregate prompt-free Harness usage over one repository lifecycle."""
        policy = self.policy(repository)
        if issue_number < 0 or pull_number < 0:
            raise ValueError("usage issue and pull filters must not be negative")
        if run_stage and run_stage not in {"prepare", "repair", "adopt"}:
            raise ValueError("usage stage must be prepare, repair, or adopt")
        since_boundary = self._usage_boundary(since, end=False)
        until_boundary = self._usage_boundary(until, end=True)
        if since_boundary and until_boundary and since_boundary >= until_boundary:
            raise ValueError("usage since date must not be after until date")
        rows = self.store.harness_usage_rows(
            policy.name,
            issue_number=issue_number,
            pull_number=pull_number,
            run_stage=run_stage,
            harness=harness,
            model=model,
            since=since_boundary,
            until=until_boundary,
        )
        filters = {
            "repository": policy.name.casefold(),
            "issue_number": issue_number or None,
            "pull_number": pull_number or None,
            "run_stage": run_stage or None,
            "harness": harness or None,
            "model": model or None,
            "since": since or None,
            "until": until or None,
        }
        return {
            **build_usage_report(
                rows,
                prices=self.config.observability.prices,
                filters=filters,
                group_by=group_by,
                include_runs=include_runs,
                merge_outcomes=self.store.latest_merge_outcomes(policy.name),
            ),
            "public_write": False,
        }

    def _verification_log_gc_inventory(
        self, *, repository: str, cutoff: str
    ) -> dict[str, list[dict[str, Any]]]:
        safety = self.store.run_gc_safety()
        candidates = []
        retained = []
        state_root = self.config.state_dir.resolve()
        runs_root = state_root / "runs"
        if not runs_root.is_dir():
            return {"candidates": candidates, "retained": retained}
        for run_dir in sorted(runs_root.iterdir()):
            if run_dir.is_symlink() or not run_dir.is_dir():
                continue
            run = safety.get(run_dir.name)
            verification = run_dir / "verification"
            if verification.is_symlink() or not verification.is_dir():
                continue
            for path in sorted(verification.iterdir()):
                if path.is_symlink() or not path.is_file() or path.suffix != ".log":
                    continue
                try:
                    stat = path.stat()
                    relative = path.relative_to(state_root).as_posix()
                except (OSError, ValueError):
                    continue
                run_repository = str(run.get("repository", "")) if run else ""
                if repository and run_repository != repository:
                    continue
                timestamp = datetime.fromtimestamp(stat.st_mtime, UTC).isoformat()
                item = {
                    "kind": "verification_log_cache",
                    "path": relative,
                    "run_id": run_dir.name,
                    "repository": run_repository,
                    "bytes": stat.st_size,
                    "created_at": timestamp,
                    "mtime_ns": stat.st_mtime_ns,
                }
                if run is None:
                    item["reasons"] = ["unknown_run"]
                    retained.append(item)
                elif not bool(run["terminal_checkpoint"]):
                    item["reasons"] = ["no_terminal_checkpoint"]
                    retained.append(item)
                elif timestamp >= cutoff:
                    item["reasons"] = ["within_cache_retention"]
                    retained.append(item)
                else:
                    item["reason"] = "expired_rebuildable_cache"
                    candidates.append(item)
        key = lambda value: (value["created_at"], value["path"])
        return {
            "candidates": sorted(candidates, key=key),
            "retained": sorted(retained, key=key),
        }

    @staticmethod
    def _retained_gc_summary(values: list[dict[str, Any]]) -> list[dict[str, Any]]:
        grouped: dict[tuple[str, tuple[str, ...]], dict[str, Any]] = {}
        for value in values:
            reasons = tuple(str(item) for item in value.get("reasons", ()))
            key = (str(value["kind"]), reasons)
            group = grouped.setdefault(
                key,
                {
                    "kind": key[0],
                    "reasons": list(reasons),
                    "records": 0,
                    "bytes": 0,
                },
            )
            group["records"] += 1
            group["bytes"] += int(value["bytes"])
        return sorted(
            grouped.values(), key=lambda value: (value["kind"], value["reasons"])
        )

    def storage_gc(
        self, *, repository: str = "", apply: bool = False
    ) -> dict[str, Any]:
        normalized = repository.casefold()
        if normalized:
            self.policy(normalized)
        now = datetime.now(UTC)
        cache_cutoff = (
            now - timedelta(days=self.config.storage.cache_retention_days)
        ).isoformat()
        workspace_cutoff = (
            now - timedelta(days=self.config.storage.workspace_retention_days)
        ).isoformat()
        retention_cutoffs = {
            policy.name.casefold(): (
                now - timedelta(days=policy.event_payload_retention_days)
            ).isoformat()
            for policy in self.config.repositories.values()
            if policy.event_payload_retention_days is not None
        }
        logs = self._verification_log_gc_inventory(
            repository=normalized, cutoff=cache_cutoff
        )
        payloads = self.store.event_payload_gc_inventory(retention_cutoffs)
        workspaces = workspace_gc_inventory(
            self.config.workspace_dir,
            repositories=tuple(
                policy.name for policy in self.config.repositories.values()
            ),
            runs=self.store.run_gc_safety(),
            repository=normalized,
            cutoff=workspace_cutoff,
        )

        def in_scope(value: dict[str, Any]) -> bool:
            repositories = value.get("repositories", ())
            return not normalized or normalized in repositories

        payload_candidates = [
            value for value in payloads["candidates"] if in_scope(value)
        ]
        payload_retained = [value for value in payloads["retained"] if in_scope(value)]
        candidates = [
            *logs["candidates"],
            *payload_candidates,
            *workspaces["candidates"],
        ]
        candidates.sort(
            key=lambda value: (
                value["created_at"],
                value["kind"],
                str(value.get("path") or value.get("digest")),
            )
        )
        retained = [
            *logs["retained"],
            *payload_retained,
            *workspaces["retained"],
        ]
        if len(candidates) > self.config.storage.max_gc_items:
            for value in candidates[self.config.storage.max_gc_items :]:
                retained.append({**value, "reasons": ["gc_item_limit"]})
            candidates = candidates[: self.config.storage.max_gc_items]
        generated_at = now.isoformat()
        plan_material = {
            "repository": normalized,
            "generated_at": generated_at,
            "cache_cutoff": cache_cutoff,
            "workspace_cutoff": workspace_cutoff,
            "retention_cutoffs": retention_cutoffs,
            "candidates": candidates,
        }
        plan_digest = hashlib.sha256(
            json.dumps(
                plan_material,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        result: dict[str, Any] = {
            **plan_material,
            "plan_digest": plan_digest,
            "dry_run": not apply,
            "candidate_count": len(candidates),
            "estimated_reclaimable_bytes": sum(
                int(value["bytes"]) for value in candidates
            ),
            "retained_summary": self._retained_gc_summary(retained),
            "protected_categories": [
                "checkpoint",
                "github_event_index",
                "merge_decision_audit",
                "merge_execution_audit",
                "publication_attempt_audit",
                "task_queue_control",
                "task_queue_attempt_audit",
                "portfolio_dependency_audit",
                "storage_gc_audit",
            ],
            "public_write": False,
        }
        if not apply:
            return result
        if os.environ.get("REPOSTEWARD_ENABLE_GC") != "1":
            raise PolicyError(
                "storage GC apply is disabled; set REPOSTEWARD_ENABLE_GC=1"
            )
        applying = self.store.record_storage_gc(
            repository=normalized,
            actor=self.config.github.login,
            stage="applying",
            plan_digest=plan_digest,
            payload=result,
        )
        deleted_logs = []
        skipped_logs = []
        deleted_workspaces = []
        skipped_workspaces = []
        fresh_safety = self.store.run_gc_safety()
        state_root = self.config.state_dir.resolve()
        runs_root = state_root / "runs"
        for value in candidates:
            if value["kind"] != "verification_log_cache":
                continue
            path = state_root / str(value["path"])
            run = fresh_safety.get(str(value["run_id"]))
            try:
                if (
                    path.is_symlink()
                    or path.suffix != ".log"
                    or not path.resolve().is_relative_to(runs_root)
                    or run is None
                    or not bool(run["terminal_checkpoint"])
                ):
                    raise OSError("log no longer satisfies GC policy")
                stat = path.stat()
                if stat.st_mtime_ns != int(value["mtime_ns"]):
                    raise OSError("log changed after planning")
                path.unlink()
                deleted_logs.append(value)
            except OSError as exc:
                skipped_logs.append({"path": value["path"], "reason": str(exc)})
        planned_workspace_paths = frozenset(
            str(value["path"])
            for value in candidates
            if value["kind"] == WORKSPACE_KIND
        )
        fresh_workspaces = (
            workspace_gc_inventory(
                self.config.workspace_dir,
                repositories=tuple(
                    policy.name for policy in self.config.repositories.values()
                ),
                runs=fresh_safety,
                repository=normalized,
                cutoff=workspace_cutoff,
                paths=planned_workspace_paths,
            )
            if planned_workspace_paths
            else {"candidates": [], "retained": []}
        )
        fresh_by_path = {
            str(value["path"]): value for value in fresh_workspaces["candidates"]
        }
        stable_fields = (
            "repository",
            "run_ids",
            "device",
            "inode",
            "snapshot_digest",
            "head_commit",
        )
        for value in candidates:
            if value["kind"] != WORKSPACE_KIND:
                continue
            current = fresh_by_path.get(str(value["path"]))
            if current is None or any(
                current.get(field) != value.get(field) for field in stable_fields
            ):
                skipped_workspaces.append(
                    {
                        "path": value["path"],
                        "reason": "workspace no longer satisfies the reviewed plan",
                    }
                )
                continue
            try:
                delete_workspace(self.config.workspace_dir, current)
                deleted_workspaces.append(current)
            except OSError as exc:
                skipped_workspaces.append({"path": value["path"], "reason": str(exc)})
        payload_result = self.store.delete_event_payloads(
            tuple(
                str(value["digest"])
                for value in candidates
                if value["kind"] == "github_event_payload"
            ),
            retention_cutoffs=retention_cutoffs,
        )
        applied = {
            "deleted_logs": deleted_logs,
            "skipped_logs": skipped_logs,
            "deleted_workspaces": deleted_workspaces,
            "skipped_workspaces": skipped_workspaces,
            "deleted_event_payloads": payload_result["deleted"],
            "skipped_event_payloads": payload_result["skipped"],
        }
        completed = self.store.record_storage_gc(
            repository=normalized,
            actor=self.config.github.login,
            stage="completed",
            plan_digest=plan_digest,
            payload=applied,
        )
        return {**result, "audit": [applying, completed], "applied": applied}

    def enqueue_task(
        self,
        repository: str,
        *,
        action: str,
        issue_number: int = 0,
        pull_number: int = 0,
        run_id: str = "",
        work_item_id: str = "",
        priority: int = 0,
        depends_on_task_id: str = "",
        max_attempts: int = 3,
        idempotency_key: str = "",
        reviewed_by: str = "",
        decision_id: str = "",
        reopen_pull_request: int = 0,
        batch_plan_digest: str = "",
        batch_head_sha: str = "",
        batch_base_sha: str = "",
        batch_verified_base_sha: str = "",
    ) -> dict[str, Any]:
        """Persist one bounded control-plane task without executing it."""
        policy = self.policy(repository)
        parameters: dict[str, Any] = {}
        if action in {"submit", "merge-attest", "merge", "batch-advance"}:
            parameters["reviewed_by"] = reviewed_by
        if action == "merge":
            parameters["decision_id"] = decision_id
        if action == "submit" and reopen_pull_request:
            parameters["reopen_pull_request"] = reopen_pull_request
        if action == "batch-advance":
            parameters.update(
                {
                    "batch_plan_digest": batch_plan_digest,
                    "batch_head_sha": batch_head_sha,
                    "batch_base_sha": batch_base_sha,
                    "batch_verified_base_sha": batch_verified_base_sha,
                }
            )
        task = self.store.enqueue_queue_task(
            policy.name,
            action=action,
            enqueued_by=self.config.github.login,
            work_item_id=work_item_id,
            run_id=run_id,
            issue_number=issue_number,
            pull_number=pull_number,
            parameters=parameters,
            priority=priority,
            depends_on_task_id=depends_on_task_id,
            max_attempts=max_attempts,
            idempotency_key=idempotency_key,
        )
        return {"task": task, "public_write": False}

    def queue_inspect(
        self,
        *,
        repository: str = "",
        task_id: str = "",
        states: tuple[str, ...] = (),
        limit: int = 100,
    ) -> dict[str, Any]:
        """Return queue state and attempt metadata without invoking a Harness."""
        normalized = self.policy(repository).name if repository else ""
        tasks = self.store.queue_tasks(
            repository=normalized,
            task_id=task_id,
            states=states,
            limit=limit,
        )
        summary = self.store.queue_task_summary(repository=normalized)
        if task_id:
            summary = {
                "counts": {
                    state: sum(task["state"] == state for task in tasks)
                    for state in (
                        "pending",
                        "running",
                        "completed",
                        "failed",
                        "cancelled",
                    )
                },
                "manual_required": sum(bool(task["manual_required"]) for task in tasks),
                "dependency_blocked": sum(
                    bool(task["blocked_by_dependency"]) for task in tasks
                ),
            }
        result: dict[str, Any] = {
            "repository": normalized,
            "task_id": task_id,
            **summary,
            "tasks": tasks,
            "public_write": False,
        }
        if task_id:
            result["attempts"] = self.store.queue_attempts(task_id, limit=limit)
        return result

    @staticmethod
    def _queue_result(task: dict[str, Any], result: dict[str, Any]) -> dict[str, Any]:
        stable: dict[str, Any] = {}
        for key in (
            "run_id",
            "status",
            "stage",
            "pr_number",
            "pr_url",
            "merge_commit_sha",
            "merged",
            "idempotent",
            "public_write",
            "next_action",
        ):
            value = result.get(key)
            if isinstance(value, (str, int, bool)) and value != "":
                stable[key] = value
        audit = result.get("audit")
        if task["action"] == "merge-decision" and isinstance(audit, dict):
            decision_id = audit.get("id")
            if isinstance(decision_id, str):
                stable["decision_id"] = decision_id
        if "run_id" not in stable and task.get("run_id"):
            stable["run_id"] = str(task["run_id"])
        stable.setdefault("public_write", False)
        return stable

    @staticmethod
    def _queue_failure(exc: Exception) -> tuple[str, bool]:
        if isinstance(exc, _pipe().BatchDeferred):
            return "batch_waiting", True
        if isinstance(exc, _pipe().BatchConflictError):
            return "batch_conflict", False
        if isinstance(exc, GitHubError):
            transient = exc.status_code in {408, 425, 429} or (
                exc.status_code is not None and exc.status_code >= 500
            )
            return ("github_transient" if transient else "github_rejected", transient)
        if isinstance(exc, sqlite3.OperationalError):
            return "storage_busy", True
        if isinstance(exc, (WorkspaceError, OSError)):
            return "workspace_or_io_error", True
        if isinstance(exc, PolicyError):
            return "policy_blocked", False
        if isinstance(exc, (KeyError, TypeError, ValueError)):
            return "invalid_task", False
        return "execution_failed", False

    def _execute_queued_action(self, task: dict[str, Any]) -> dict[str, Any]:
        action = str(task["action"])
        repository = str(task["repository"])
        parameters = dict(task["parameters"])
        run_id = str(task.get("run_id") or "")
        if action == "prepare":
            return self.prepare(repository, int(task["issue_number"]))
        if action == "follow-up":
            return self.follow_up(run_id)
        if action == "repair":
            return self.prepare_repair(run_id)
        if action == "submit":
            return self.submit(
                repository,
                int(task["issue_number"]),
                reviewed_by=str(parameters["reviewed_by"]),
                reopen_pull_request=int(parameters.get("reopen_pull_request") or 0),
            )
        if action == "merge-decision":
            return self.merge_decision(run_id)
        if action == "merge-attest":
            return self.attest_owner_review(
                run_id, reviewed_by=str(parameters["reviewed_by"])
            )
        if action == "merge":
            return self.execute_merge(
                run_id,
                decision_id=str(parameters["decision_id"]),
                reviewed_by=str(parameters["reviewed_by"]),
            )
        if action == "batch-advance":
            return self.batch_advance(
                run_id,
                pull_number=int(task["pull_number"]),
                reviewed_by=str(parameters["reviewed_by"]),
                batch_plan_digest=str(parameters["batch_plan_digest"]),
                planned_head_sha=str(parameters["batch_head_sha"]),
                planned_base_sha=str(parameters["batch_base_sha"]),
                planned_verified_base_sha=str(parameters["batch_verified_base_sha"]),
            )
        raise PolicyError(f"unsupported queued action: {action!r}")

    @staticmethod
    def _queue_lease_heartbeat(
        store: Store,
        lease: QueueLease,
        *,
        lease_seconds: int,
        stopped: threading.Event,
        lease_lost: threading.Event,
    ) -> None:
        interval = max(1, min(30, lease_seconds // 3))
        while not stopped.wait(interval):
            try:
                store.renew_queue_lease(lease, lease_seconds=lease_seconds)
            except StoreError:
                lease_lost.set()
                return
            except (OSError, sqlite3.Error):
                continue

    def apply_queue(
        self,
        *,
        repository: str = "",
        worker: str = "",
        limit: int = 1,
        lease_seconds: int = 900,
    ) -> dict[str, Any]:
        """Explicitly execute persisted tasks through their existing Pipeline gates."""
        if os.environ.get("REPOSTEWARD_ENABLE_QUEUE_APPLY") != "1":
            raise PolicyError(
                "queue apply is disabled; set REPOSTEWARD_ENABLE_QUEUE_APPLY=1"
            )
        if not 1 <= limit <= 100:
            raise ValueError("queue apply limit must be between 1 and 100")
        if not 5 <= lease_seconds <= 86_400:
            raise ValueError("queue lease_seconds must be between 5 and 86400")
        normalized = self.policy(repository).name if repository else ""
        queue_worker = worker.strip() or f"{os.getpid()}:{uuid.uuid4().hex}"
        outcomes: list[dict[str, Any]] = []
        any_public_write = False
        for _index in range(limit):
            claimed = self.store.claim_queue_tasks(
                worker=queue_worker,
                limit=1,
                lease_seconds=lease_seconds,
                repository=normalized,
            )
            if not claimed:
                break
            task = claimed[0]
            lease = task.pop("lease")
            if not isinstance(lease, QueueLease):
                raise StoreError("queue claim returned an invalid lease")
            stopped = threading.Event()
            lease_lost = threading.Event()

            thread = threading.Thread(
                target=self._queue_lease_heartbeat,
                args=(self.store, lease),
                kwargs={
                    "lease_seconds": lease_seconds,
                    "stopped": stopped,
                    "lease_lost": lease_lost,
                },
                name=f"reposteward-queue-{task['id']}",
                daemon=True,
            )
            thread.start()
            try:
                result = self._execute_queued_action(task)
            except (
                GitHubError,
                KeyError,
                OSError,
                PolicyError,
                RuntimeError,
                sqlite3.Error,
                subprocess.SubprocessError,
                TypeError,
                ValueError,
            ) as exc:
                stopped.set()
                thread.join(timeout=1)
                error_code, retryable = self._queue_failure(exc)
                if lease_lost.is_set():
                    outcomes.append(
                        {
                            "task_id": task["id"],
                            "action": task["action"],
                            "status": "lease_lost",
                            "error_code": error_code,
                        }
                    )
                    continue
                failed = self.store.fail_queue_task(
                    lease, error_code=error_code, retryable=retryable
                )
                public_write = bool(
                    isinstance(exc, _pipe().BatchDeferred) and exc.public_write
                )
                any_public_write = any_public_write or public_write
                outcomes.append(
                    {
                        "task_id": task["id"],
                        "action": task["action"],
                        "status": "failed",
                        "error_code": error_code,
                        "retryable": retryable,
                        "manual_required": bool(failed["manual_required"]),
                        "public_write": public_write,
                    }
                )
                continue
            finally:
                stopped.set()
                thread.join(timeout=1)
            if lease_lost.is_set():
                outcomes.append(
                    {
                        "task_id": task["id"],
                        "action": task["action"],
                        "status": "lease_lost",
                    }
                )
                continue
            stable_result = self._queue_result(task, result)
            completed = self.store.complete_queue_task(lease, result=stable_result)
            any_public_write = any_public_write or bool(
                stable_result.get("public_write")
            )
            outcomes.append(
                {
                    "task_id": task["id"],
                    "action": task["action"],
                    "status": completed["state"],
                    "result": stable_result,
                }
            )
        return {
            "repository": normalized,
            "worker": queue_worker,
            "requested_limit": limit,
            "processed": len(outcomes),
            "outcomes": outcomes,
            "public_write": any_public_write,
        }

    def cancel_task(
        self, task_id: str, *, cancelled_by: str, reason_code: str
    ) -> dict[str, Any]:
        if os.environ.get("REPOSTEWARD_ENABLE_QUEUE_APPLY") != "1":
            raise PolicyError(
                "queue mutation is disabled; set REPOSTEWARD_ENABLE_QUEUE_APPLY=1"
            )
        return {
            "task": self.store.cancel_queue_task(
                task_id, cancelled_by=cancelled_by, reason_code=reason_code
            ),
            "public_write": False,
        }

    def requeue_task(self, task_id: str, *, requeued_by: str) -> dict[str, Any]:
        if os.environ.get("REPOSTEWARD_ENABLE_QUEUE_APPLY") != "1":
            raise PolicyError(
                "queue mutation is disabled; set REPOSTEWARD_ENABLE_QUEUE_APPLY=1"
            )
        return {
            "task": self.store.requeue_queue_task(task_id, requeued_by=requeued_by),
            "public_write": False,
        }
