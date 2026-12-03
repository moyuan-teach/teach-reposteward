"""SQLite schema migrations, validation constants, and canonical JSON helpers."""

from __future__ import annotations

import hashlib
import json
import sqlite3

from reposteward.maintenance.feedback import FEEDBACK_MIGRATION
from reposteward.projects.knowledge_ledger import (
    KNOWLEDGE_DISPOSITION_MIGRATION,
    KNOWLEDGE_MIGRATION,
)
from reposteward.storage.workbench_ledger import IMPORT_MIGRATION, WORKBENCH_MIGRATION
from reposteward.tasks.ledger import (
    EXTERNAL_TASK_MIGRATION,
    EXTERNAL_VERIFICATION_MIGRATION,
)
from reposteward.tasks.lifecycle_store import TASK_RESOLUTION_MIGRATION
from reposteward.verification.recovery_store import VERIFICATION_RECOVERY_MIGRATION
from reposteward.web.overview_ledger import OVERVIEW_MIGRATION

SCHEMA_VERSION = 29

MIGRATIONS: dict[int, tuple[str, ...]] = {
    29: (
        """CREATE TABLE IF NOT EXISTS task_handoffs (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
            account_digest TEXT NOT NULL, project_id TEXT NOT NULL,
            run_id TEXT NOT NULL REFERENCES runs(id), key_digest TEXT NOT NULL,
            request_digest TEXT NOT NULL, payload TEXT NOT NULL,
            payload_digest TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(account_digest,project_id,run_id,key_digest))""",
        """CREATE TABLE IF NOT EXISTS task_handoff_receipts (
            handoff_id TEXT PRIMARY KEY REFERENCES task_handoffs(id),
            actor TEXT NOT NULL, created_at TEXT NOT NULL)""",
    ),
    28: (
        """CREATE TABLE IF NOT EXISTS skill_usage_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES external_task_runs(run_id),
            project_id TEXT NOT NULL, event_id TEXT NOT NULL,
            attempt_id TEXT NOT NULL, skill_name TEXT NOT NULL, skill_digest TEXT NOT NULL,
            phase TEXT NOT NULL, request_digest TEXT NOT NULL,
            payload TEXT NOT NULL, payload_digest TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(run_id,event_id), UNIQUE(run_id,attempt_id,skill_name,skill_digest,phase))""",
        """CREATE INDEX IF NOT EXISTS skill_usage_run ON skill_usage_events(run_id,sequence)""",
    ),
    27: KNOWLEDGE_DISPOSITION_MIGRATION,
    26: IMPORT_MIGRATION,
    25: WORKBENCH_MIGRATION,
    24: VERIFICATION_RECOVERY_MIGRATION,
    23: TASK_RESOLUTION_MIGRATION,
    22: OVERVIEW_MIGRATION,
    21: KNOWLEDGE_MIGRATION,
    20: EXTERNAL_VERIFICATION_MIGRATION,
    19: EXTERNAL_TASK_MIGRATION,
    18: FEEDBACK_MIGRATION,
    1: (
        """
        CREATE TABLE IF NOT EXISTS candidates (
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            payload TEXT NOT NULL,
            score REAL NOT NULL,
            blocked INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'candidate',
            discovered_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (repository, issue_number)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS candidates_rank
        ON candidates(status, blocked, score DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS runs (
            id TEXT PRIMARY KEY,
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            stage TEXT NOT NULL,
            status TEXT NOT NULL,
            worktree TEXT NOT NULL DEFAULT '',
            details TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS submissions (
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            pr_url TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (repository, issue_number)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS issue_drafts (
            id TEXT PRIMARY KEY,
            repository TEXT NOT NULL,
            title TEXT NOT NULL,
            body TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'draft',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS issue_drafts_recent
        ON issue_drafts(status, updated_at DESC)
        """,
    ),
    2: (
        """
        CREATE INDEX IF NOT EXISTS runs_for_work_item
        ON runs(repository, issue_number, created_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS work_items (
            id TEXT PRIMARY KEY,
            repository TEXT NOT NULL,
            kind TEXT NOT NULL,
            external_id TEXT NOT NULL,
            title TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            payload TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE(repository, kind, external_id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS work_items_recent
        ON work_items(repository, status, updated_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS context_packs (
            id TEXT PRIMARY KEY,
            work_item_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            schema_version INTEGER NOT NULL,
            source_digest TEXT NOT NULL,
            base_commit TEXT NOT NULL DEFAULT '',
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(work_item_id) REFERENCES work_items(id),
            FOREIGN KEY(run_id) REFERENCES runs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS context_packs_for_work_item
        ON context_packs(work_item_id, created_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS harness_runs (
            run_id TEXT PRIMARY KEY,
            work_item_id TEXT NOT NULL,
            context_pack_id TEXT NOT NULL,
            harness TEXT NOT NULL,
            model TEXT NOT NULL DEFAULT '',
            native_session_id TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id),
            FOREIGN KEY(work_item_id) REFERENCES work_items(id),
            FOREIGN KEY(context_pack_id) REFERENCES context_packs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS harness_runs_for_work_item
        ON harness_runs(work_item_id, created_at DESC)
        """,
        """
        CREATE TABLE IF NOT EXISTS checkpoints (
            id TEXT PRIMARY KEY,
            work_item_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            context_pack_id TEXT NOT NULL,
            sequence INTEGER NOT NULL,
            status TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(run_id, sequence),
            FOREIGN KEY(work_item_id) REFERENCES work_items(id),
            FOREIGN KEY(run_id) REFERENCES runs(id),
            FOREIGN KEY(context_pack_id) REFERENCES context_packs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS checkpoints_for_run
        ON checkpoints(run_id, sequence DESC)
        """,
    ),
    3: (
        """
        CREATE TABLE IF NOT EXISTS context_imports (
            id TEXT PRIMARY KEY,
            bundle_digest TEXT NOT NULL UNIQUE,
            work_item_id TEXT NOT NULL,
            source_run_id TEXT NOT NULL,
            payload TEXT NOT NULL,
            imported_at TEXT NOT NULL,
            FOREIGN KEY(work_item_id) REFERENCES work_items(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS context_imports_for_work_item
        ON context_imports(work_item_id, imported_at DESC)
        """,
    ),
    4: (
        """
        CREATE TABLE IF NOT EXISTS issue_proposals (
            project_item_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            project_url TEXT NOT NULL,
            draft_id TEXT NOT NULL DEFAULT '',
            repository TEXT NOT NULL,
            creator TEXT NOT NULL,
            content_digest TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'staged',
            issue_number INTEGER NOT NULL DEFAULT 0,
            issue_url TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS issue_proposals_for_local_draft
        ON issue_proposals(project_id, draft_id)
        WHERE draft_id <> ''
        """,
        """
        CREATE INDEX IF NOT EXISTS issue_proposals_recent
        ON issue_proposals(status, updated_at DESC)
        """,
    ),
    5: (
        """
        CREATE TABLE IF NOT EXISTS github_pr_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            event_type TEXT NOT NULL,
            external_id TEXT NOT NULL,
            version_digest TEXT NOT NULL,
            head_sha TEXT NOT NULL DEFAULT '',
            source_trust TEXT NOT NULL DEFAULT 'github_untrusted',
            source_created_at TEXT NOT NULL DEFAULT '',
            source_updated_at TEXT NOT NULL DEFAULT '',
            payload TEXT NOT NULL,
            ingested_at TEXT NOT NULL,
            UNIQUE(
                repository, pull_number, event_type, external_id, version_digest
            )
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS github_pr_events_for_pull
        ON github_pr_events(repository, pull_number, sequence)
        """,
        """
        CREATE TABLE IF NOT EXISTS github_pr_watermarks (
            run_id TEXT PRIMARY KEY,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            sequence INTEGER NOT NULL DEFAULT 0,
            batch_digest TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id)
        )
        """,
    ),
    6: (
        """
        CREATE TABLE IF NOT EXISTS merge_decisions (
            id TEXT PRIMARY KEY,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            head_sha TEXT NOT NULL,
            base_sha TEXT NOT NULL,
            policy_digest TEXT NOT NULL,
            snapshot_digest TEXT NOT NULL,
            eligible INTEGER NOT NULL,
            decision_digest TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS merge_decisions_for_pull
        ON merge_decisions(repository, pull_number, created_at DESC)
        """,
    ),
    7: (
        """
        CREATE TABLE IF NOT EXISTS content_blobs (
            digest TEXT PRIMARY KEY,
            payload BLOB NOT NULL,
            size_bytes INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        "ALTER TABLE github_pr_events ADD COLUMN payload_digest TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE github_pr_events ADD COLUMN source_actor TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE github_pr_events ADD COLUMN source_state TEXT NOT NULL DEFAULT ''",
        """
        INSERT OR IGNORE INTO content_blobs(digest, payload, size_bytes, created_at)
        SELECT version_digest, CAST(payload AS BLOB),
               length(CAST(payload AS BLOB)), ingested_at
        FROM github_pr_events
        """,
        """
        UPDATE github_pr_events
        SET payload_digest=version_digest,
            source_actor=COALESCE(json_extract(payload, '$.author'), ''),
            source_state=COALESCE(
                json_extract(payload, '$.state'),
                json_extract(payload, '$.status'),
                json_extract(payload, '$.conclusion'),
                ''
            ),
            payload=''
        """,
        """
        CREATE INDEX IF NOT EXISTS github_pr_events_for_payload
        ON github_pr_events(payload_digest)
        """,
    ),
    8: (
        """
        CREATE TABLE IF NOT EXISTS content_blob_tombstones (
            digest TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            size_bytes INTEGER NOT NULL,
            reason TEXT NOT NULL,
            deleted_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS github_pr_watermarks_for_pull
        ON github_pr_watermarks(repository, pull_number, sequence)
        """,
    ),
    9: (
        """
        CREATE TABLE IF NOT EXISTS storage_gc_runs (
            id TEXT PRIMARY KEY,
            repository TEXT NOT NULL DEFAULT '',
            actor TEXT NOT NULL,
            stage TEXT NOT NULL,
            plan_digest TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS storage_gc_runs_recent
        ON storage_gc_runs(created_at DESC)
        """,
    ),
    10: (
        """
        CREATE TABLE IF NOT EXISTS merge_executions (
            id TEXT PRIMARY KEY,
            attempt_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            decision_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            actor TEXT NOT NULL,
            merge_method TEXT NOT NULL,
            stage TEXT NOT NULL,
            outcome TEXT NOT NULL,
            reason TEXT NOT NULL,
            decision_digest TEXT NOT NULL,
            head_sha TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id),
            FOREIGN KEY(decision_id) REFERENCES merge_decisions(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS merge_executions_for_pull
        ON merge_executions(repository, pull_number, created_at DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS merge_executions_for_attempt
        ON merge_executions(attempt_id, created_at)
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS merge_executions_stage_once
        ON merge_executions(attempt_id, stage)
        """,
    ),
    11: (
        """
        CREATE TABLE IF NOT EXISTS portfolio_dependency_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            dependency_number INTEGER NOT NULL,
            head_sha TEXT NOT NULL,
            action TEXT NOT NULL,
            actor TEXT NOT NULL,
            source TEXT NOT NULL,
            event_digest TEXT NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS portfolio_dependency_events_for_pull
        ON portfolio_dependency_events(
            repository, pull_number, dependency_number, sequence DESC
        )
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS portfolio_dependency_events_digest
        ON portfolio_dependency_events(event_digest)
        """,
    ),
    12: (
        """
        CREATE TABLE IF NOT EXISTS owner_review_attestations (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            repository TEXT NOT NULL,
            pull_number INTEGER NOT NULL,
            run_id TEXT NOT NULL,
            actor TEXT NOT NULL,
            head_sha TEXT NOT NULL,
            base_sha TEXT NOT NULL,
            policy_digest TEXT NOT NULL,
            review_facts_digest TEXT NOT NULL UNIQUE,
            attestation_digest TEXT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS owner_review_attestations_for_pull
        ON owner_review_attestations(repository, pull_number, sequence DESC)
        """,
    ),
    13: (
        """
        CREATE TABLE IF NOT EXISTS harness_usage_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            run_id TEXT NOT NULL UNIQUE,
            work_item_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            run_stage TEXT NOT NULL,
            harness TEXT NOT NULL,
            model TEXT NOT NULL,
            session_resume TEXT NOT NULL,
            portable_context_fallback INTEGER NOT NULL,
            event_digest TEXT NOT NULL UNIQUE,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id),
            FOREIGN KEY(work_item_id) REFERENCES work_items(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS harness_usage_events_report
        ON harness_usage_events(repository, created_at, sequence)
        """,
        """
        CREATE INDEX IF NOT EXISTS harness_usage_events_for_work_item
        ON harness_usage_events(work_item_id, sequence)
        """,
    ),
    14: (
        """
        CREATE TABLE IF NOT EXISTS run_leases (
            scope TEXT PRIMARY KEY,
            owner TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK(generation >= 1),
            expires_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS run_lease_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            scope TEXT NOT NULL,
            owner TEXT NOT NULL,
            generation INTEGER NOT NULL,
            action TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS run_lease_events_for_scope
        ON run_lease_events(scope, sequence DESC)
        """,
    ),
    15: (
        """
        CREATE TABLE IF NOT EXISTS publication_attempts (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            attempt_id TEXT NOT NULL,
            step_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            actor TEXT NOT NULL,
            action TEXT NOT NULL,
            stage TEXT NOT NULL,
            outcome TEXT NOT NULL,
            destination TEXT NOT NULL,
            branch TEXT NOT NULL,
            head_sha TEXT NOT NULL,
            base_branch TEXT NOT NULL,
            expected_remote_sha TEXT NOT NULL DEFAULT '',
            target_pull_number INTEGER NOT NULL DEFAULT 0,
            lease_owner TEXT NOT NULL,
            lease_generation INTEGER NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS publication_attempts_for_run
        ON publication_attempts(run_id, sequence)
        """,
        """
        CREATE INDEX IF NOT EXISTS publication_attempts_for_repository
        ON publication_attempts(repository, issue_number, sequence DESC)
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS publication_attempts_stage_once
        ON publication_attempts(step_id, stage)
        """,
    ),
    16: (
        """
        CREATE TABLE IF NOT EXISTS queue_tasks (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            dedupe_key TEXT NOT NULL UNIQUE,
            repository TEXT NOT NULL,
            action TEXT NOT NULL,
            work_item_id TEXT,
            run_id TEXT,
            issue_number INTEGER NOT NULL DEFAULT 0,
            pull_number INTEGER NOT NULL DEFAULT 0,
            parameters TEXT NOT NULL,
            parameters_digest TEXT NOT NULL,
            idempotency_digest TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 0,
            state TEXT NOT NULL,
            depends_on_task_id TEXT,
            max_attempts INTEGER NOT NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            manual_required INTEGER NOT NULL DEFAULT 0,
            last_error_code TEXT NOT NULL DEFAULT '',
            lease_owner TEXT NOT NULL DEFAULT '',
            lease_generation INTEGER NOT NULL DEFAULT 0,
            lease_expires_at TEXT NOT NULL DEFAULT '',
            available_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(work_item_id) REFERENCES work_items(id),
            FOREIGN KEY(run_id) REFERENCES runs(id),
            FOREIGN KEY(depends_on_task_id) REFERENCES queue_tasks(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS queue_tasks_claim
        ON queue_tasks(
            state, manual_required, available_at, priority DESC, sequence
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS queue_tasks_for_repository
        ON queue_tasks(
            repository, state, manual_required, available_at,
            priority DESC, sequence
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS queue_tasks_expired_leases
        ON queue_tasks(state, lease_expires_at, attempt_count)
        """,
        """
        CREATE INDEX IF NOT EXISTS queue_tasks_for_dependency
        ON queue_tasks(depends_on_task_id, state)
        """,
        """
        CREATE TABLE IF NOT EXISTS queue_attempts (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            task_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            worker TEXT NOT NULL,
            event TEXT NOT NULL,
            outcome TEXT NOT NULL,
            payload TEXT NOT NULL,
            payload_digest TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(task_id) REFERENCES queue_tasks(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS queue_attempts_for_task
        ON queue_attempts(task_id, sequence)
        """,
    ),
    17: (
        """
        CREATE TABLE IF NOT EXISTS branch_cleanup_attempts (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            attempt_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            issue_number INTEGER NOT NULL,
            pull_number INTEGER NOT NULL,
            actor TEXT NOT NULL,
            branch TEXT NOT NULL,
            head_sha TEXT NOT NULL,
            plan_digest TEXT NOT NULL,
            stage TEXT NOT NULL,
            outcome TEXT NOT NULL,
            reasons TEXT NOT NULL,
            lease_owner TEXT NOT NULL,
            lease_generation INTEGER NOT NULL,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(run_id) REFERENCES runs(id)
        )
        """,
        """
        CREATE INDEX IF NOT EXISTS branch_cleanup_attempts_for_repository
        ON branch_cleanup_attempts(repository, sequence DESC)
        """,
        """
        CREATE INDEX IF NOT EXISTS branch_cleanup_attempts_for_run
        ON branch_cleanup_attempts(run_id, sequence)
        """,
        """
        CREATE UNIQUE INDEX IF NOT EXISTS branch_cleanup_attempts_stage_once
        ON branch_cleanup_attempts(attempt_id, stage)
        """,
    ),
}


def _canonical_json(value: object) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def _json_digest(value: object) -> str:
    return hashlib.sha256(_canonical_json(value).encode()).hexdigest()


def _is_lower_hex(value: str, length: int) -> bool:
    return len(value) == length and all(
        character in "0123456789abcdef" for character in value
    )


OWNER_REVIEW_FACT_KEYS = frozenset(
    {
        "repository",
        "pull_number",
        "run_id",
        "actor",
        "pull_author",
        "head_owner",
        "head_repository",
        "head_branch",
        "head_sha",
        "base_sha",
        "policy_digest",
        "review_decision",
        "diff_digest",
        "checks_digest",
        "conversation_digest",
        "dependency_digest",
        "activity_digest",
        "rules_digest",
    }
)

PUBLICATION_ACTIONS = frozenset({"push", "create", "reopen", "update", "close"})
PUBLICATION_COMPLETED_OUTCOMES = frozenset(
    {"succeeded", "reconciled", "already_current", "not_applied", "blocked", "failed"}
)
PUBLICATION_PAYLOAD_KEYS = frozenset(
    {
        "public_write",
        "remote_head_sha",
        "pull_number",
        "pull_url",
        "pull_state",
        "pull_draft",
        "reconciliation",
    }
)

QUEUE_ACTIONS = frozenset(
    {
        "prepare",
        "follow-up",
        "repair",
        "submit",
        "merge-decision",
        "merge-attest",
        "merge",
        "batch-advance",
    }
)
QUEUE_STATES = frozenset({"pending", "running", "completed", "failed", "cancelled"})
QUEUE_PARAMETER_KEYS = frozenset(
    {
        "reviewed_by",
        "decision_id",
        "reopen_pull_request",
        "batch_plan_digest",
        "batch_head_sha",
        "batch_base_sha",
        "batch_verified_base_sha",
    }
)
QUEUE_RESULT_KEYS = frozenset(
    {
        "run_id",
        "status",
        "stage",
        "pr_number",
        "pr_url",
        "decision_id",
        "merge_commit_sha",
        "merged",
        "idempotent",
        "public_write",
        "next_action",
        "error_code",
        "retryable",
        "manual_required",
    }
)
QUEUE_EVENTS = frozenset(
    {
        "enqueued",
        "claimed",
        "taken_over",
        "completed",
        "failed",
        "cancelled",
        "requeued",
        "attempts_exhausted",
    }
)

USAGE_METRIC_KEYS = frozenset(
    {
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "reasoning_output_tokens",
        "prompt_chars",
        "event_bytes",
        "stderr_bytes",
        "event_count",
        "tool_call_count",
        "duration_seconds",
    }
)


def apply_migration_statements(
    connection: sqlite3.Connection,
    version: int,
    *,
    error_cls: type[RuntimeError],
) -> None:
    """Apply one existing migration inside the caller's transaction."""
    if not connection.in_transaction:
        raise error_cls("database migration requires a transaction")
    statements = MIGRATIONS.get(version)
    if statements is None:
        raise error_cls(f"missing database migration {version}")
    for statement in statements:
        if version == 25 and statement.startswith("ALTER TABLE queue_tasks ADD COLUMN"):
            column = statement.split("ADD COLUMN", 1)[1].split()[0]
            existing = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(queue_tasks)")
            }
            if column in existing:
                continue
        if version == 7 and statement.startswith(
            "ALTER TABLE github_pr_events ADD COLUMN"
        ):
            column = statement.split("ADD COLUMN", 1)[1].split()[0]
            existing = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(github_pr_events)")
            }
            if column in existing:
                continue
        connection.execute(statement)
    connection.execute(f"PRAGMA user_version={version}")
