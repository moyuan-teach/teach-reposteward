from __future__ import annotations

import json
import math
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from reposteward.core.models import Candidate
from reposteward.core.protocol import validate_checkpoint, validate_context_pack
from reposteward.maintenance.feedback import (
    feedback_report,
    sync_feedback,
    verify_feedback,
)
from reposteward.storage.governance_repo import GovernanceStoreMixin
from reposteward.storage.queue_repo import QueueStoreMixin
from reposteward.storage.schema import (
    MIGRATIONS,
    USAGE_METRIC_KEYS,
    _canonical_json,
    _json_digest,
    apply_migration_statements,
)

SCHEMA_VERSION = 29


class StoreError(RuntimeError):
    """The local state database cannot be opened or migrated safely."""


def apply_migration(connection: sqlite3.Connection, version: int) -> None:
    """Apply one existing migration inside the caller's transaction."""
    apply_migration_statements(connection, version, error_cls=StoreError)


@dataclass(frozen=True, slots=True)
class RunLease:
    scope: str
    owner: str
    generation: int
    expires_at: str


@dataclass(frozen=True, slots=True)
class QueueLease:
    task_id: str
    worker: str
    generation: int
    expires_at: str


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


class Store(QueueStoreMixin, GovernanceStoreMixin):
    def __init__(self, path: Path, *, read_only: bool = False) -> None:
        self.path = path
        self.read_only = read_only
        self._atomic_connection: ContextVar[sqlite3.Connection | None] = ContextVar(
            f"reposteward_atomic_{id(self)}", default=None
        )
        self._run_lease_context: ContextVar[RunLease | None] = ContextVar(
            f"reposteward_run_lease_{id(self)}", default=None
        )
        if read_only:
            if not self.path.is_file():
                raise StoreError("local task database does not exist")
            with self._connection() as connection:
                version = int(connection.execute("PRAGMA user_version").fetchone()[0])
                if version != SCHEMA_VERSION:
                    raise StoreError(
                        "read-only task access needs the current schema; run an explicit local write to migrate"
                    )
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._initialize()

    @staticmethod
    def _begin_immediate(connection: sqlite3.Connection) -> None:
        if not connection.in_transaction:
            connection.execute("BEGIN IMMEDIATE")

    @contextmanager
    def _connection(
        self, *, guard_bound_lease: bool = True
    ) -> Iterator[sqlite3.Connection]:
        shared = self._atomic_connection.get()
        if shared is not None:
            yield shared
            return
        connection = sqlite3.connect(
            self.path.resolve().as_uri() + "?mode=ro" if self.read_only else self.path,
            uri=self.read_only,
        )
        connection.row_factory = sqlite3.Row
        if self.read_only:
            connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=5000")
        try:
            lease = self._run_lease_context.get() if guard_bound_lease else None
            if lease is not None:
                # Keep the fencing check and any following write in one short
                # transaction. The lock is released when this Store call returns;
                # it is never held across Harness, Docker, or GitHub operations.
                self._begin_immediate(connection)
                self._assert_run_lease_row(connection, lease)
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    @contextmanager
    def atomic(self) -> Iterator[None]:
        """Group local ledger updates; never hold this across network or agent work."""
        if self.read_only:
            raise StoreError("read-only Store cannot start a write transaction")
        if self._atomic_connection.get() is not None:
            yield
            return
        with self._connection() as connection:
            self._begin_immediate(connection)
            token = self._atomic_connection.set(connection)
            try:
                yield
            finally:
                self._atomic_connection.reset(token)

    def _initialize(self) -> None:
        connection = sqlite3.connect(self.path)
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA foreign_keys=ON")
            current = int(connection.execute("PRAGMA user_version").fetchone()[0])
            if current > SCHEMA_VERSION:
                raise StoreError(
                    f"database schema {current} is newer than supported "
                    f"schema {SCHEMA_VERSION}"
                )
            for version in range(current + 1, SCHEMA_VERSION + 1):
                statements = MIGRATIONS.get(version)
                if statements is None:
                    raise StoreError(f"missing database migration {version}")
                self._begin_immediate(connection)
                try:
                    apply_migration(connection, version)
                    connection.commit()
                except Exception:
                    connection.rollback()
                    raise
        finally:
            connection.close()

    def schema_version(self) -> int:
        with self._connection() as connection:
            row = connection.execute("PRAGMA user_version").fetchone()
        return int(row[0])

    def create_issue_draft(
        self, repository: str, title: str, body: str
    ) -> dict[str, Any]:
        draft_id = uuid.uuid4().hex
        now = utc_now()
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO issue_drafts(
                    id, repository, title, body, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'draft', ?, ?)
                """,
                (draft_id, repository.lower(), title, body, now, now),
            )
        return self.issue_draft(draft_id) or {}

    def issue_draft(self, draft_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM issue_drafts WHERE id=?", (draft_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def issue_drafts(self, *, limit: int = 30) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 100)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM issue_drafts
                ORDER BY updated_at DESC LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]

    def issue_proposal_for_draft(
        self, project_id: str, draft_id: str
    ) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT * FROM issue_proposals
                WHERE project_id=? AND draft_id=?
                """,
                (project_id, draft_id),
            ).fetchone()
        return dict(row) if row is not None else None

    def staged_issue_proposals(
        self, repository: str, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM issue_proposals
                WHERE repository=? AND status='staged'
                ORDER BY updated_at, project_item_id LIMIT ?
                """,
                (repository.casefold(), limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def record_issue_proposal(
        self,
        *,
        project_item_id: str,
        project_id: str,
        project_url: str,
        draft_id: str,
        repository: str,
        creator: str,
        content_digest: str,
    ) -> dict[str, Any]:
        now = utc_now()
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO issue_proposals(
                    project_item_id, project_id, project_url, draft_id,
                    repository, creator, content_digest, status,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'staged', ?, ?)
                ON CONFLICT(project_item_id) DO UPDATE SET
                    project_url=excluded.project_url,
                    repository=excluded.repository,
                    creator=excluded.creator,
                    content_digest=excluded.content_digest,
                    updated_at=excluded.updated_at
                """,
                (
                    project_item_id,
                    project_id,
                    project_url,
                    draft_id,
                    repository.casefold(),
                    creator,
                    content_digest,
                    now,
                    now,
                ),
            )
            row = connection.execute(
                "SELECT * FROM issue_proposals WHERE project_item_id=?",
                (project_item_id,),
            ).fetchone()
        assert row is not None
        return dict(row)

    def mark_issue_proposal_published(
        self, project_item_id: str, *, issue_number: int, issue_url: str
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE issue_proposals
                SET status='published', issue_number=?, issue_url=?, updated_at=?
                WHERE project_item_id=?
                """,
                (issue_number, issue_url, utc_now(), project_item_id),
            )

    def ensure_work_item(
        self,
        repository: str,
        *,
        kind: str,
        external_id: str,
        title: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        work_item_id = uuid.uuid4().hex
        now = utc_now()
        serialized = json.dumps(payload or {}, ensure_ascii=False)
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO work_items(
                    id, repository, kind, external_id, title, status,
                    payload, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?)
                ON CONFLICT(repository, kind, external_id) DO UPDATE SET
                    title=excluded.title,
                    payload=excluded.payload,
                    updated_at=excluded.updated_at
                """,
                (
                    work_item_id,
                    repository.lower(),
                    kind,
                    external_id,
                    title,
                    serialized,
                    now,
                    now,
                ),
            )
            row = connection.execute(
                """
                SELECT * FROM work_items
                WHERE repository=? AND kind=? AND external_id=?
                """,
                (repository.lower(), kind, external_id),
            ).fetchone()
        assert row is not None
        result = dict(row)
        result["payload"] = json.loads(result["payload"])
        return result

    def save_context_pack(
        self,
        *,
        pack_id: str,
        work_item_id: str,
        run_id: str,
        schema_version: int,
        source_digest: str,
        base_commit: str,
        payload: dict[str, Any],
    ) -> None:
        self._validate_context_record(
            pack_id=pack_id,
            work_item_id=work_item_id,
            run_id=run_id,
            schema_version=schema_version,
            source_digest=source_digest,
            base_commit=base_commit,
            payload=payload,
        )
        with self._connection() as connection:
            self._validate_run_work_item(
                connection, run_id, work_item_id, context_payload=payload
            )
            connection.execute(
                """
                INSERT INTO context_packs(
                    id, work_item_id, run_id, schema_version, source_digest,
                    base_commit, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pack_id,
                    work_item_id,
                    run_id,
                    schema_version,
                    source_digest,
                    base_commit,
                    json.dumps(payload, ensure_ascii=False),
                    utc_now(),
                ),
            )

    def save_context_run(
        self,
        *,
        pack_id: str,
        work_item_id: str,
        run_id: str,
        schema_version: int,
        source_digest: str,
        base_commit: str,
        payload: dict[str, Any],
        harness: str,
        model: str = "",
        native_session_id: str = "",
    ) -> None:
        self._validate_context_record(
            pack_id=pack_id,
            work_item_id=work_item_id,
            run_id=run_id,
            schema_version=schema_version,
            source_digest=source_digest,
            base_commit=base_commit,
            payload=payload,
        )
        now = utc_now()
        with self._connection() as connection:
            self._begin_immediate(connection)
            self._validate_run_work_item(
                connection, run_id, work_item_id, context_payload=payload
            )
            connection.execute(
                """
                INSERT INTO context_packs(
                    id, work_item_id, run_id, schema_version, source_digest,
                    base_commit, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    pack_id,
                    work_item_id,
                    run_id,
                    schema_version,
                    source_digest,
                    base_commit,
                    json.dumps(payload, ensure_ascii=False),
                    now,
                ),
            )
            connection.execute(
                """
                INSERT INTO harness_runs(
                    run_id, work_item_id, context_pack_id, harness, model,
                    native_session_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    work_item_id,
                    pack_id,
                    harness,
                    model,
                    native_session_id,
                    now,
                ),
            )

    @staticmethod
    def _validate_run_work_item(
        connection: sqlite3.Connection,
        run_id: str,
        work_item_id: str,
        *,
        context_payload: dict[str, Any] | None = None,
    ) -> None:
        row = connection.execute(
            """
            SELECT
                r.repository AS run_repository,
                r.issue_number,
                w.repository AS work_repository,
                w.kind,
                w.external_id
            FROM runs r JOIN work_items w ON w.id=?
            WHERE r.id=?
            """,
            (work_item_id, run_id),
        ).fetchone()
        if row is None:
            raise KeyError(f"run or work item not found: {run_id}, {work_item_id}")
        if (
            str(row["run_repository"]).casefold()
            != str(row["work_repository"]).casefold()
            or str(row["kind"]) != "github_issue"
            or str(row["issue_number"]) != str(row["external_id"])
        ):
            raise StoreError("run and work item refer to different GitHub issues")
        if context_payload is None:
            return
        project = context_payload.get("project")
        task = context_payload.get("task")
        if not isinstance(project, dict) or not isinstance(task, dict):
            raise StoreError("context pack does not contain project and task scopes")
        if (
            str(project.get("repository", "")).casefold()
            != str(row["work_repository"]).casefold()
            or str(task.get("kind", "")) != str(row["kind"])
            or str(task.get("external_id", "")) != str(row["external_id"])
        ):
            raise StoreError("context pack scope does not match its run and work item")

    @staticmethod
    def _validate_context_record(
        *,
        pack_id: str,
        work_item_id: str,
        run_id: str,
        schema_version: int,
        source_digest: str,
        base_commit: str,
        payload: dict[str, Any],
    ) -> None:
        validate_context_pack(payload)
        if payload.get("id") != pack_id:
            raise StoreError("context pack payload id does not match its record id")
        if payload.get("work_item_id") != work_item_id:
            raise StoreError("context pack payload references a different work item")
        if payload.get("schema_version") != schema_version:
            raise StoreError("context pack payload has a different schema version")
        if payload.get("source_digest") != source_digest:
            raise StoreError("context pack payload has a different source digest")
        project = payload.get("project")
        if not isinstance(project, dict) or project.get("base_commit") != base_commit:
            raise StoreError("context pack payload has a different base commit")
        provenance = payload.get("provenance")
        if not isinstance(provenance, dict) or provenance.get("run_id") != run_id:
            raise StoreError("context pack payload references a different run")

    def bind_harness_run(
        self,
        run_id: str,
        *,
        work_item_id: str,
        context_pack_id: str,
        harness: str,
        model: str = "",
        native_session_id: str = "",
    ) -> None:
        with self._connection() as connection:
            self._begin_immediate(connection)
            context = connection.execute(
                """
                SELECT work_item_id, run_id FROM context_packs WHERE id=?
                """,
                (context_pack_id,),
            ).fetchone()
            if context is None:
                raise KeyError(f"context pack not found: {context_pack_id}")
            if (
                str(context["work_item_id"]) != work_item_id
                or str(context["run_id"]) != run_id
            ):
                raise StoreError(
                    "harness context pack belongs to a different work item or run"
                )
            connection.execute(
                """
                INSERT INTO harness_runs(
                    run_id, work_item_id, context_pack_id, harness, model,
                    native_session_id, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    work_item_id,
                    context_pack_id,
                    harness,
                    model,
                    native_session_id,
                    utc_now(),
                ),
            )

    def update_harness_session(self, run_id: str, native_session_id: str) -> None:
        self.update_harness_run(run_id, native_session_id=native_session_id)

    def update_harness_run(
        self,
        run_id: str,
        *,
        harness: str | None = None,
        model: str | None = None,
        native_session_id: str | None = None,
    ) -> None:
        assignments: list[str] = []
        values: list[str] = []
        for column, value in (
            ("harness", harness),
            ("model", model),
            ("native_session_id", native_session_id),
        ):
            if value is not None:
                assignments.append(f"{column}=?")
                values.append(value)
        if not assignments:
            return
        values.append(run_id)
        with self._connection() as connection:
            cursor = connection.execute(
                f"UPDATE harness_runs SET {', '.join(assignments)} WHERE run_id=?",
                values,
            )
            if cursor.rowcount != 1:
                raise KeyError(f"harness run not found: {run_id}")

    def record_harness_usage(
        self,
        *,
        run_id: str,
        run_stage: str,
        harness: str,
        model: str,
        session_resume: str,
        portable_context_fallback: bool,
        metrics: dict[str, Any],
        budget: dict[str, Any],
    ) -> dict[str, Any]:
        """Persist one bounded, prompt-free usage event for a Harness run."""
        if set(metrics) != USAGE_METRIC_KEYS:
            raise StoreError("Harness usage metrics have an unexpected shape")
        integer_metrics = USAGE_METRIC_KEYS - {"duration_seconds"}
        for key in integer_metrics:
            value = metrics[key]
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ValueError(f"Harness usage metric {key} must be non-negative")
        duration = metrics["duration_seconds"]
        if duration is not None and (
            isinstance(duration, bool)
            or not isinstance(duration, (int, float))
            or not math.isfinite(duration)
            or duration < 0
        ):
            raise ValueError("Harness usage duration_seconds must be non-negative")
        if run_stage not in {"prepare", "repair"}:
            raise ValueError("unsupported Harness usage run stage")
        if not isinstance(portable_context_fallback, bool):
            raise TypeError("portable_context_fallback must be a boolean")
        if session_resume not in {
            "not_requested",
            "resumed",
            "fallback_new_session",
            "unavailable",
        }:
            raise ValueError("unsupported Harness session resume outcome")
        if not harness or not isinstance(budget, dict):
            raise ValueError("Harness usage harness and budget are required")
        expected_budget_keys = {
            "budget_tokens",
            "estimated_tokens",
            "trim_reasons",
        }
        if set(budget) != expected_budget_keys:
            raise StoreError("Harness usage budget has an unexpected shape")
        for key in ("budget_tokens", "estimated_tokens"):
            value = budget[key]
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 0
            ):
                raise ValueError(f"Harness usage {key} must be non-negative")
        trim_reasons = budget["trim_reasons"]
        if not isinstance(trim_reasons, dict) or any(
            not isinstance(key, str)
            or isinstance(value, bool)
            or not isinstance(value, int)
            or value < 0
            for key, value in trim_reasons.items()
        ):
            raise ValueError("Harness usage trim_reasons must be non-negative counts")

        with self._connection() as connection:
            self._begin_immediate(connection)
            scope = connection.execute(
                """
                SELECT h.work_item_id, h.harness, h.model,
                       r.repository, r.issue_number
                FROM harness_runs h JOIN runs r ON r.id=h.run_id
                WHERE h.run_id=?
                """,
                (run_id,),
            ).fetchone()
            if scope is None:
                raise StoreError("Harness usage references an unknown run")
            expected = {
                "harness": harness,
                "model": model,
            }
            if any(str(scope[key]) != value for key, value in expected.items()):
                raise StoreError("Harness usage identity differs from its run")
            material = {
                "schema_version": 1,
                "run_id": run_id,
                "work_item_id": str(scope["work_item_id"]),
                "repository": str(scope["repository"]),
                "issue_number": int(scope["issue_number"]),
                "run_stage": run_stage,
                "harness": harness,
                "model": model,
                "session_resume": session_resume,
                "portable_context_fallback": portable_context_fallback,
                "metrics": metrics,
                "budget": budget,
            }
            event_digest = _json_digest(material)
            previous = connection.execute(
                "SELECT * FROM harness_usage_events WHERE run_id=?", (run_id,)
            ).fetchone()
            if previous is not None:
                value = self._harness_usage_event(previous)
                if str(value["event_digest"]) != event_digest:
                    raise StoreError("Harness usage was already recorded differently")
                return {**value, "idempotent": True}
            event_id = uuid.uuid4().hex
            now = utc_now()
            connection.execute(
                """
                INSERT INTO harness_usage_events(
                    id, run_id, work_item_id, repository, issue_number,
                    run_stage, harness, model, session_resume,
                    portable_context_fallback, event_digest, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    run_id,
                    material["work_item_id"],
                    material["repository"],
                    material["issue_number"],
                    run_stage,
                    harness,
                    model,
                    session_resume,
                    int(portable_context_fallback),
                    event_digest,
                    _canonical_json(material),
                    now,
                ),
            )
        return {
            "id": event_id,
            **material,
            "event_digest": event_digest,
            "created_at": now,
            "idempotent": False,
        }

    @staticmethod
    def _harness_usage_event(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        try:
            payload = json.loads(str(value["payload"]))
        except json.JSONDecodeError as exc:
            raise StoreError("Harness usage ledger was modified") from exc
        if not isinstance(payload, dict):
            raise StoreError("Harness usage ledger was modified")
        scope = {
            "run_id": str(value["run_id"]),
            "work_item_id": str(value["work_item_id"]),
            "repository": str(value["repository"]),
            "issue_number": int(value["issue_number"]),
            "run_stage": str(value["run_stage"]),
            "harness": str(value["harness"]),
            "model": str(value["model"]),
            "session_resume": str(value["session_resume"]),
            "portable_context_fallback": bool(value["portable_context_fallback"]),
        }
        if (
            any(payload.get(key) != expected for key, expected in scope.items())
            or payload.get("schema_version") != 1
            or not isinstance(payload.get("metrics"), dict)
            or set(payload["metrics"]) != USAGE_METRIC_KEYS
            or not isinstance(payload.get("budget"), dict)
            or _json_digest(payload) != str(value["event_digest"])
        ):
            raise StoreError("Harness usage ledger was modified")
        return {
            "id": str(value["id"]),
            **payload,
            "event_digest": str(value["event_digest"]),
            "created_at": str(value["created_at"]),
        }

    @staticmethod
    def _legacy_usage_metrics(details: dict[str, Any]) -> dict[str, Any]:
        raw = details.get("agent_metrics")
        if not isinstance(raw, dict):
            raw = {}
        result: dict[str, Any] = {}
        for key in USAGE_METRIC_KEYS:
            value = raw.get(key)
            if key == "duration_seconds":
                valid = (
                    not isinstance(value, bool)
                    and isinstance(value, (int, float))
                    and value >= 0
                )
            else:
                valid = (
                    not isinstance(value, bool)
                    and isinstance(value, int)
                    and value >= 0
                )
            result[key] = value if valid else None
        return result

    @staticmethod
    def _legacy_usage_budget(details: dict[str, Any]) -> dict[str, Any]:
        raw = details.get("context_budget")
        if not isinstance(raw, dict):
            raw = {}
        trim_reasons: dict[str, int] = {}
        for key, initial_key, retained_key in (
            ("events", "initial_events", "retained_events"),
            ("diff_snippets", "initial_diff_snippets", "retained_diff_snippets"),
        ):
            initial = raw.get(initial_key)
            retained = raw.get(retained_key)
            if (
                isinstance(initial, int)
                and not isinstance(initial, bool)
                and isinstance(retained, int)
                and not isinstance(retained, bool)
                and initial > retained
            ):
                trim_reasons[key] = initial - retained
        omitted = raw.get("issue_description_omitted_chars")
        if isinstance(omitted, int) and not isinstance(omitted, bool) and omitted > 0:
            trim_reasons["issue_description_chars"] = omitted

        def non_negative_int(name: str) -> int | None:
            raw_value = raw.get(name)
            return (
                raw_value
                if isinstance(raw_value, int)
                and not isinstance(raw_value, bool)
                and raw_value >= 0
                else None
            )

        return {
            "budget_tokens": non_negative_int("budget_tokens"),
            "estimated_tokens": non_negative_int("estimated_tokens"),
            "trim_reasons": trim_reasons,
        }

    def harness_usage_rows(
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
        limit: int = 10_001,
    ) -> list[dict[str, Any]]:
        """Read compact lifecycle usage facts, including compatible legacy runs."""
        limit = min(max(limit, 1), 10_001)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT r.id AS run_id, r.repository, r.issue_number,
                       r.stage AS current_stage, r.status, r.details,
                       r.created_at AS run_created_at,
                       r.updated_at AS run_updated_at,
                       h.work_item_id, h.harness, h.model,
                       h.native_session_id, h.created_at AS harness_created_at,
                       s.pr_url AS submission_pr_url,
                       e.sequence AS usage_sequence, e.payload AS usage_payload,
                       e.event_digest AS usage_event_digest,
                       e.created_at AS usage_created_at
                FROM harness_runs h
                JOIN runs r ON r.id=h.run_id
                LEFT JOIN submissions s
                  ON s.repository=r.repository AND s.issue_number=r.issue_number
                LEFT JOIN harness_usage_events e ON e.run_id=h.run_id
                WHERE r.repository=?
                  AND (?=0 OR r.issue_number=?)
                  AND (
                      ?=0
                      OR CAST(
                          json_extract(r.details, '$.repair_guard.pull_number')
                          AS INTEGER
                      )=?
                      OR rtrim(
                          COALESCE(json_extract(r.details, '$.pr_url'), ''), '/'
                      ) LIKE ?
                      OR rtrim(COALESCE(s.pr_url, ''), '/') LIKE ?
                  )
                  AND (?='' OR h.harness=?)
                  AND (?='' OR h.model=?)
                  AND (?='' OR h.created_at>=?)
                  AND (?='' OR h.created_at<?)
                ORDER BY h.created_at, r.id LIMIT ?
                """,
                (
                    repository.casefold(),
                    issue_number,
                    issue_number,
                    pull_number,
                    pull_number,
                    f"%/pull/{pull_number}",
                    f"%/pull/{pull_number}",
                    harness,
                    harness,
                    model,
                    model,
                    since,
                    since,
                    until,
                    until,
                    limit,
                ),
            ).fetchall()
        if len(rows) >= limit:
            raise StoreError(
                "Harness usage query exceeded 10000 runs; narrow its filters"
            )
        result: list[dict[str, Any]] = []
        for row in rows:
            raw = dict(row)
            try:
                details = json.loads(str(raw["details"]))
            except json.JSONDecodeError as exc:
                raise StoreError("run details were modified") from exc
            if not isinstance(details, dict):
                raise StoreError("run details were modified")
            pr_url = str(details.get("pr_url") or raw["submission_pr_url"] or "")
            parsed_pull = 0
            if "/pull/" in pr_url:
                tail = pr_url.rsplit("/pull/", 1)[1].rstrip("/")
                parsed_pull = int(tail) if tail.isdigit() else 0
            repair_guard = details.get("repair_guard")
            if not parsed_pull and isinstance(repair_guard, dict):
                guard_pull = repair_guard.get("pull_number")
                if isinstance(guard_pull, int) and not isinstance(guard_pull, bool):
                    parsed_pull = guard_pull
            if pull_number and parsed_pull != pull_number:
                continue
            event: dict[str, Any] | None = None
            if raw["usage_sequence"] is not None:
                try:
                    event_payload = json.loads(str(raw["usage_payload"]))
                except json.JSONDecodeError as exc:
                    raise StoreError("Harness usage ledger was modified") from exc
                event_scope = {
                    "run_id": str(raw["run_id"]),
                    "work_item_id": str(raw["work_item_id"]),
                    "repository": str(raw["repository"]),
                    "issue_number": int(raw["issue_number"]),
                    "harness": str(raw["harness"]),
                    "model": str(raw["model"]),
                }
                if (
                    not isinstance(event_payload, dict)
                    or any(
                        event_payload.get(key) != expected
                        for key, expected in event_scope.items()
                    )
                    or _json_digest(event_payload) != str(raw["usage_event_digest"])
                ):
                    raise StoreError("Harness usage ledger was modified")
                event = {"payload": event_payload}
            if event is not None:
                payload = event["payload"]
                stage = str(payload["run_stage"])
                metrics = dict(payload["metrics"])
                budget = dict(payload["budget"])
                session_resume = str(payload["session_resume"])
                portable_fallback: bool | None = bool(
                    payload["portable_context_fallback"]
                )
                source = "ledger"
            else:
                stage = (
                    "repair"
                    if details.get("source_run_id") or isinstance(repair_guard, dict)
                    else (
                        "adopt"
                        if str(raw["harness"]) == "external-workspace"
                        else "prepare"
                    )
                )
                metrics = self._legacy_usage_metrics(details)
                budget = self._legacy_usage_budget(details)
                session_resume = "unknown"
                portable_fallback = None
                source = "legacy"
            if run_stage and stage != run_stage:
                continue
            result.append(
                {
                    "run_id": str(raw["run_id"]),
                    "work_item_id": str(raw["work_item_id"]),
                    "repository": str(raw["repository"]),
                    "issue_number": int(raw["issue_number"]),
                    "pull_number": parsed_pull or None,
                    "run_stage": stage,
                    "current_stage": str(raw["current_stage"]),
                    "status": str(raw["status"]),
                    "harness": str(raw["harness"]),
                    "model": str(raw["model"]),
                    "created_at": str(raw["harness_created_at"]),
                    "metrics": metrics,
                    "budget": budget,
                    "session_resume": session_resume,
                    "portable_context_fallback": portable_fallback,
                    "source": source,
                }
            )
        return result

    @staticmethod
    def _validate_checkpoint_record(
        *,
        work_item_id: str,
        run_id: str,
        context_pack_id: str,
        status: str,
        payload: dict[str, Any],
    ) -> None:
        expected = {
            "work_item_id": work_item_id,
            "run_id": run_id,
            "context_pack_id": context_pack_id,
            "status": status,
        }
        mismatched = [
            key for key, value in expected.items() if payload.get(key) != value
        ]
        if mismatched:
            raise StoreError(
                "checkpoint payload does not match its record: " + ", ".join(mismatched)
            )
        validate_checkpoint(payload)

    @staticmethod
    def _insert_checkpoint(
        connection: sqlite3.Connection,
        *,
        work_item_id: str,
        run_id: str,
        context_pack_id: str,
        status: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        context = connection.execute(
            """
            SELECT work_item_id, run_id FROM context_packs WHERE id=?
            """,
            (context_pack_id,),
        ).fetchone()
        if context is None:
            raise KeyError(f"context pack not found: {context_pack_id}")
        if (
            str(context["work_item_id"]) != work_item_id
            or str(context["run_id"]) != run_id
        ):
            raise StoreError(
                "checkpoint context pack belongs to a different work item or run"
            )
        row = connection.execute(
            """
            SELECT COALESCE(MAX(sequence), 0) + 1 AS next_sequence
            FROM checkpoints WHERE run_id=?
            """,
            (run_id,),
        ).fetchone()
        assert row is not None
        sequence = int(row["next_sequence"])
        checkpoint_id = uuid.uuid4().hex
        now = utc_now()
        materialized = {
            **payload,
            "id": checkpoint_id,
            "sequence": sequence,
            "created_at": now,
        }
        connection.execute(
            """
            INSERT INTO checkpoints(
                id, work_item_id, run_id, context_pack_id, sequence,
                status, payload, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                checkpoint_id,
                work_item_id,
                run_id,
                context_pack_id,
                sequence,
                status,
                json.dumps(materialized, ensure_ascii=False),
                now,
            ),
        )
        return materialized

    def save_checkpoint(
        self,
        *,
        work_item_id: str,
        run_id: str,
        context_pack_id: str,
        status: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        self._validate_checkpoint_record(
            work_item_id=work_item_id,
            run_id=run_id,
            context_pack_id=context_pack_id,
            status=status,
            payload=payload,
        )
        with self._connection() as connection:
            self._begin_immediate(connection)
            return self._insert_checkpoint(
                connection,
                work_item_id=work_item_id,
                run_id=run_id,
                context_pack_id=context_pack_id,
                status=status,
                payload=payload,
            )

    @staticmethod
    def _github_event_values(
        activity: dict[str, Any],
    ) -> list[dict[str, str]]:
        pull = activity.get("pull_request")
        if not isinstance(pull, dict):
            raise StoreError("GitHub activity is missing its pull request")
        head_sha = str(pull.get("head_sha", ""))
        collections: tuple[tuple[str, object], ...] = (
            ("pull_request", (pull,)),
            ("issue_comment", activity.get("comments")),
            ("review", activity.get("reviews")),
            ("review_comment", activity.get("review_comments")),
            ("check", activity.get("checks")),
        )
        result: list[dict[str, str]] = []
        for event_type, raw_values in collections:
            if not isinstance(raw_values, (list, tuple)):
                raise StoreError(f"GitHub {event_type} activity is not a list")
            for value in raw_values:
                if not isinstance(value, dict):
                    raise StoreError(f"GitHub {event_type} event is not an object")
                external_value = (
                    value.get("number")
                    if event_type == "pull_request"
                    else value.get("id")
                )
                external_id = str(external_value or "").strip()
                if not external_id:
                    raise StoreError(f"GitHub {event_type} event has no stable ID")
                result.append(
                    {
                        "event_type": event_type,
                        "external_id": external_id,
                        "version_digest": _json_digest(value),
                        "head_sha": head_sha,
                        "source_created_at": str(
                            value.get("created_at") or value.get("submitted_at") or ""
                        ),
                        "source_updated_at": str(
                            value.get("updated_at") or value.get("submitted_at") or ""
                        ),
                        "source_actor": str(value.get("author") or ""),
                        "source_state": str(
                            value.get("state")
                            or value.get("status")
                            or value.get("conclusion")
                            or ""
                        ),
                        "payload": _canonical_json(value),
                    }
                )
        return result

    def ingest_github_pr_activity(
        self,
        *,
        run_id: str,
        repository: str,
        pull_number: int,
        activity: dict[str, Any],
    ) -> dict[str, Any]:
        """Persist immutable event versions and return those after the run watermark."""
        repository = repository.casefold()
        if pull_number < 1:
            raise ValueError("pull_number must be positive")
        event_values = self._github_event_values(activity)
        now = utc_now()
        with self._connection() as connection:
            self._begin_immediate(connection)
            run = connection.execute(
                "SELECT repository, details FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            if run is None:
                raise KeyError(f"run not found: {run_id}")
            if str(run["repository"]).casefold() != repository:
                raise StoreError("GitHub activity belongs to a different repository")
            details = json.loads(str(run["details"]))
            pr_url = str(details.get("pr_url", "")).rstrip("/")
            if pr_url and not pr_url.endswith(f"/pull/{pull_number}"):
                raise StoreError("GitHub activity belongs to a different pull request")
            connection.execute(
                """
                INSERT INTO github_pr_watermarks(
                    run_id, repository, pull_number, sequence,
                    batch_digest, updated_at
                ) VALUES (?, ?, ?, 0, '', ?)
                ON CONFLICT(run_id) DO NOTHING
                """,
                (run_id, repository, pull_number, now),
            )
            watermark = connection.execute(
                """
                SELECT repository, pull_number, sequence
                FROM github_pr_watermarks WHERE run_id=?
                """,
                (run_id,),
            ).fetchone()
            assert watermark is not None
            if (
                str(watermark["repository"]).casefold() != repository
                or int(watermark["pull_number"]) != pull_number
            ):
                raise StoreError("GitHub watermark belongs to a different pull request")
            for event in event_values:
                payload_bytes = event["payload"].encode()
                tombstone = connection.execute(
                    "SELECT digest FROM content_blob_tombstones WHERE digest=?",
                    (event["version_digest"],),
                ).fetchone()
                if tombstone is None:
                    connection.execute(
                        """
                        INSERT INTO content_blobs(
                            digest, payload, size_bytes, created_at
                        ) VALUES (?, ?, ?, ?)
                        ON CONFLICT(digest) DO NOTHING
                        """,
                        (
                            event["version_digest"],
                            payload_bytes,
                            len(payload_bytes),
                            now,
                        ),
                    )
                    stored_blob = connection.execute(
                        "SELECT payload FROM content_blobs WHERE digest=?",
                        (event["version_digest"],),
                    ).fetchone()
                    if (
                        stored_blob is None
                        or bytes(stored_blob["payload"]) != payload_bytes
                    ):
                        raise StoreError("content blob digest collision or corruption")
                connection.execute(
                    """
                    INSERT INTO github_pr_events(
                        repository, pull_number, event_type, external_id,
                        version_digest, head_sha, source_trust, source_created_at,
                        source_updated_at, payload, ingested_at, payload_digest,
                        source_actor, source_state
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?, 'github_untrusted', ?, ?, '', ?, ?, ?, ?
                    )
                    ON CONFLICT(
                        repository, pull_number, event_type,
                        external_id, version_digest
                    ) DO NOTHING
                    """,
                    (
                        repository,
                        pull_number,
                        event["event_type"],
                        event["external_id"],
                        event["version_digest"],
                        event["head_sha"],
                        event["source_created_at"],
                        event["source_updated_at"],
                        now,
                        event["version_digest"],
                        event["source_actor"],
                        event["source_state"],
                    ),
                )
            sync_feedback(connection, repository, pull_number, now)
            previous_sequence = int(watermark["sequence"])
            rows = connection.execute(
                """
                SELECT e.*, b.payload AS blob_payload
                FROM github_pr_events e
                LEFT JOIN content_blobs b ON b.digest=e.payload_digest
                WHERE e.repository=? AND e.pull_number=? AND e.sequence>?
                ORDER BY sequence
                """,
                (repository, pull_number, previous_sequence),
            ).fetchall()
        events = []
        for row in rows:
            event = dict(row)
            blob_payload = event.pop("blob_payload")
            event["payload_available"] = blob_payload is not None
            event["payload"] = (
                json.loads(bytes(blob_payload))
                if blob_payload is not None
                else self._expired_event_payload(event)
            )
            events.append(event)
        through_sequence = int(events[-1]["sequence"]) if events else previous_sequence
        batch_digest = _json_digest(
            [
                {
                    "sequence": value["sequence"],
                    "event_type": value["event_type"],
                    "external_id": value["external_id"],
                    "version_digest": value["version_digest"],
                }
                for value in events
            ]
        )
        return {
            "previous_sequence": previous_sequence,
            "through_sequence": through_sequence,
            "batch_digest": batch_digest,
            "events": events,
        }

    def pending_feedback(
        self, repository: str, pull_number: int, *, limit: int = 1000
    ) -> dict[str, Any]:
        with self._connection() as connection:
            return feedback_report(
                connection, repository.casefold(), pull_number, limit=limit
            )

    def defer_feedback(
        self,
        repository: str,
        pull_number: int,
        sequences: tuple[int, ...],
        *,
        reason: str,
    ) -> None:
        if reason not in {"path_outside_existing_pull_request_scope", "context_budget"}:
            raise ValueError("invalid feedback deferral reason")
        with self._connection() as connection:
            self._begin_immediate(connection)
            for sequence in sequences:
                connection.execute(
                    """UPDATE feedback_items SET status='deferred',reason=?,updated_at=?
                    WHERE event_sequence=? AND status IN ('pending','deferred') AND EXISTS (
                    SELECT 1 FROM github_pr_events e WHERE e.sequence=event_sequence
                    AND e.repository=? AND e.pull_number=?)""",
                    (reason, utc_now(), sequence, repository.casefold(), pull_number),
                )

    def seed_github_pr_watermark(
        self,
        *,
        run_id: str,
        repository: str,
        pull_number: int,
        sequence: int,
        batch_digest: str,
    ) -> dict[str, Any]:
        """Start a successor run at an already committed event boundary."""
        repository = repository.casefold()
        if pull_number < 1 or sequence < 0:
            raise ValueError("pull number must be positive and sequence non-negative")
        with self._connection() as connection:
            self._begin_immediate(connection)
            run = connection.execute(
                "SELECT repository FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            if run is None:
                raise KeyError(f"run not found: {run_id}")
            if str(run["repository"]).casefold() != repository:
                raise StoreError("GitHub watermark belongs to a different repository")
            if sequence:
                event = connection.execute(
                    """
                    SELECT sequence FROM github_pr_events
                    WHERE repository=? AND pull_number=? AND sequence=?
                    """,
                    (repository, pull_number, sequence),
                ).fetchone()
                if event is None:
                    raise StoreError(
                        "GitHub watermark does not reference a stored event"
                    )
            connection.execute(
                """
                INSERT INTO github_pr_watermarks(
                    run_id, repository, pull_number, sequence,
                    batch_digest, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO NOTHING
                """,
                (run_id, repository, pull_number, sequence, batch_digest, utc_now()),
            )
            row = connection.execute(
                "SELECT * FROM github_pr_watermarks WHERE run_id=?", (run_id,)
            ).fetchone()
            assert row is not None
            if (
                str(row["repository"]).casefold() != repository
                or int(row["pull_number"]) != pull_number
                or int(row["sequence"]) != sequence
                or str(row["batch_digest"]) != batch_digest
            ):
                raise StoreError("successor GitHub watermark already has another scope")
        return dict(row)

    def commit_github_follow_up(
        self,
        *,
        run_id: str,
        repository: str,
        pull_number: int,
        previous_sequence: int,
        through_sequence: int,
        batch_digest: str,
        checkpoint: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Advance a PR watermark and append its Review Checkpoint atomically."""
        repository = repository.casefold()
        checkpoint_args: dict[str, str] | None = None
        if checkpoint is not None:
            checkpoint_args = {
                "work_item_id": str(checkpoint.get("work_item_id", "")),
                "run_id": str(checkpoint.get("run_id", "")),
                "context_pack_id": str(checkpoint.get("context_pack_id", "")),
                "status": str(checkpoint.get("status", "")),
            }
            self._validate_checkpoint_record(payload=checkpoint, **checkpoint_args)
        with self._connection() as connection:
            self._begin_immediate(connection)
            watermark = connection.execute(
                "SELECT * FROM github_pr_watermarks WHERE run_id=?", (run_id,)
            ).fetchone()
            if watermark is None:
                raise KeyError(f"GitHub watermark not found for run: {run_id}")
            if (
                str(watermark["repository"]).casefold() != repository
                or int(watermark["pull_number"]) != pull_number
            ):
                raise StoreError("GitHub watermark belongs to a different pull request")
            current_sequence = int(watermark["sequence"])
            if current_sequence != previous_sequence:
                if current_sequence >= through_sequence:
                    return {
                        "idempotent": True,
                        "sequence": current_sequence,
                        "checkpoint": None,
                    }
                raise StoreError("GitHub watermark changed during follow-up")
            if through_sequence < previous_sequence:
                raise StoreError("GitHub watermark cannot move backwards")
            if through_sequence > previous_sequence:
                event = connection.execute(
                    """
                    SELECT sequence FROM github_pr_events
                    WHERE repository=? AND pull_number=? AND sequence=?
                    """,
                    (repository, pull_number, through_sequence),
                ).fetchone()
                if event is None:
                    raise StoreError(
                        "GitHub watermark does not reference a stored event"
                    )
            materialized = None
            if checkpoint is not None:
                assert checkpoint_args is not None
                materialized = self._insert_checkpoint(
                    connection, payload=checkpoint, **checkpoint_args
                )
            connection.execute(
                """
                UPDATE github_pr_watermarks
                SET sequence=?, batch_digest=?, updated_at=? WHERE run_id=?
                """,
                (through_sequence, batch_digest, utc_now(), run_id),
            )
        return {
            "idempotent": False,
            "sequence": through_sequence,
            "checkpoint": materialized,
        }

    def github_pr_events(
        self, repository: str, pull_number: int
    ) -> list[dict[str, Any]]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT e.*, b.payload AS blob_payload
                FROM github_pr_events e
                LEFT JOIN content_blobs b ON b.digest=e.payload_digest
                WHERE e.repository=? AND e.pull_number=? ORDER BY e.sequence
                """,
                (repository.casefold(), pull_number),
            ).fetchall()
        result = []
        for row in rows:
            event = dict(row)
            blob_payload = event.pop("blob_payload")
            event["payload_available"] = blob_payload is not None
            event["payload"] = (
                json.loads(bytes(blob_payload))
                if blob_payload is not None
                else self._expired_event_payload(event)
            )
            result.append(event)
        return result

    @staticmethod
    def _expired_event_payload(event: dict[str, Any]) -> dict[str, Any]:
        external_id = str(event.get("external_id", ""))
        return {
            "id": int(external_id) if external_id.isdecimal() else external_id,
            "author": str(event.get("source_actor", "")),
            "state": str(event.get("source_state", "")),
            "created_at": str(event.get("source_created_at", "")),
            "updated_at": str(event.get("source_updated_at", "")),
            "payload_unavailable": True,
        }

    def content_blob(self, digest: str) -> bytes | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT payload FROM content_blobs WHERE digest=?", (digest,)
            ).fetchone()
        return bytes(row["payload"]) if row is not None else None

    def storage_statistics(
        self, *, repository: str = "", cutoff: str = ""
    ) -> list[dict[str, Any]]:
        """Return logical payload usage grouped by repository and data category."""
        repository = repository.casefold()
        definitions = (
            (
                "github_event_index",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(
                           length(CAST(repository AS BLOB)) +
                           length(CAST(event_type AS BLOB)) +
                           length(CAST(external_id AS BLOB)) +
                           length(CAST(version_digest AS BLOB)) +
                           length(CAST(head_sha AS BLOB)) +
                           length(CAST(source_actor AS BLOB)) +
                           length(CAST(source_state AS BLOB))
                       ), 0) AS bytes,
                       MIN(ingested_at) AS oldest_at, MAX(ingested_at) AS newest_at
                FROM github_pr_events
                WHERE (?='' OR repository=?) AND (?='' OR ingested_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "github_event_payload",
                """
                SELECT refs.repository, COUNT(*) AS records,
                       COALESCE(SUM(b.size_bytes), 0) AS bytes,
                       MIN(refs.oldest_at) AS oldest_at,
                       MAX(refs.newest_at) AS newest_at
                FROM (
                    SELECT repository, payload_digest,
                           MIN(ingested_at) AS oldest_at,
                           MAX(ingested_at) AS newest_at
                    FROM github_pr_events
                    WHERE payload_digest<>'' AND (?='' OR repository=?)
                      AND (?='' OR ingested_at>=?)
                    GROUP BY repository, payload_digest
                ) refs JOIN content_blobs b ON b.digest=refs.payload_digest
                GROUP BY refs.repository
                """,
            ),
            (
                "run_metadata",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(details AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(updated_at) AS newest_at
                FROM runs
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "context_pack",
                """
                SELECT r.repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(p.payload AS BLOB))), 0) AS bytes,
                       MIN(p.created_at) AS oldest_at, MAX(p.created_at) AS newest_at
                FROM context_packs p JOIN runs r ON r.id=p.run_id
                WHERE (?='' OR r.repository=?) AND (?='' OR p.created_at>=?)
                GROUP BY r.repository
                """,
            ),
            (
                "checkpoint",
                """
                SELECT r.repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(c.payload AS BLOB))), 0) AS bytes,
                       MIN(c.created_at) AS oldest_at, MAX(c.created_at) AS newest_at
                FROM checkpoints c JOIN runs r ON r.id=c.run_id
                WHERE (?='' OR r.repository=?) AND (?='' OR c.created_at>=?)
                GROUP BY r.repository
                """,
            ),
            (
                "merge_decision_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM merge_decisions
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "merge_execution_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM merge_executions
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "publication_attempt_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM publication_attempts
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "branch_cleanup_attempt_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(
                           length(CAST(reasons AS BLOB)) +
                           length(CAST(payload AS BLOB))
                       ), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM branch_cleanup_attempts
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "task_queue_control",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(parameters AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(updated_at) AS newest_at
                FROM queue_tasks
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "task_queue_attempt_audit",
                """
                SELECT tasks.repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(attempts.payload AS BLOB))), 0) AS bytes,
                       MIN(attempts.created_at) AS oldest_at,
                       MAX(attempts.created_at) AS newest_at
                FROM queue_attempts attempts
                JOIN queue_tasks tasks ON tasks.id=attempts.task_id
                WHERE (?='' OR tasks.repository=?)
                  AND (?='' OR attempts.created_at>=?)
                GROUP BY tasks.repository
                """,
            ),
            (
                "portfolio_dependency_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM portfolio_dependency_events
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "owner_review_attestation_audit",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM owner_review_attestations
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "harness_usage_ledger",
                """
                SELECT repository, COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM harness_usage_events
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
            (
                "storage_gc_audit",
                """
                SELECT CASE WHEN repository='' THEN '*' ELSE repository END AS repository,
                       COUNT(*) AS records,
                       COALESCE(SUM(length(CAST(payload AS BLOB))), 0) AS bytes,
                       MIN(created_at) AS oldest_at, MAX(created_at) AS newest_at
                FROM storage_gc_runs
                WHERE (?='' OR repository=?) AND (?='' OR created_at>=?)
                GROUP BY repository
                """,
            ),
        )
        result: list[dict[str, Any]] = []
        parameters = (repository, repository, cutoff, cutoff)
        with self._connection() as connection:
            for category, query in definitions:
                for row in connection.execute(query, parameters).fetchall():
                    result.append(
                        {
                            "repository": str(row["repository"]),
                            "category": category,
                            "records": int(row["records"]),
                            "bytes": int(row["bytes"]),
                            "oldest_at": str(row["oldest_at"] or ""),
                            "newest_at": str(row["newest_at"] or ""),
                        }
                    )
        return sorted(
            result, key=lambda value: (value["repository"], value["category"])
        )

    def run_repositories(self) -> dict[str, str]:
        with self._connection() as connection:
            rows = connection.execute("SELECT id, repository FROM runs").fetchall()
        return {str(row["id"]): str(row["repository"]) for row in rows}

    def run_gc_safety(self) -> dict[str, dict[str, Any]]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT r.id, r.repository, r.status, r.worktree, r.details,
                       r.updated_at,
                       EXISTS(
                           SELECT 1 FROM checkpoints c
                           WHERE c.run_id=r.id
                             AND c.status IN ('ready', 'submitted', 'failed')
                       ) AS terminal_checkpoint
                FROM runs r
                """
            ).fetchall()
        result = {}
        for row in rows:
            try:
                details = json.loads(str(row["details"]))
            except json.JSONDecodeError as exc:
                raise StoreError("run details were modified") from exc
            if not isinstance(details, dict):
                raise StoreError("run details were modified")
            result[str(row["id"])] = {
                "repository": str(row["repository"]),
                "status": str(row["status"]),
                "worktree": str(row["worktree"]),
                "updated_at": str(row["updated_at"]),
                "head_commit": str(details.get("commit_sha") or ""),
                "terminal_checkpoint": bool(row["terminal_checkpoint"]),
            }
        return result

    def record_storage_gc(
        self,
        *,
        repository: str,
        actor: str,
        stage: str,
        plan_digest: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        if stage not in {"applying", "completed"}:
            raise ValueError("storage GC stage must be applying or completed")
        record_id = uuid.uuid4().hex
        created_at = utc_now()
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO storage_gc_runs(
                    id, repository, actor, stage, plan_digest, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record_id,
                    repository.casefold(),
                    actor,
                    stage,
                    plan_digest,
                    _canonical_json(payload),
                    created_at,
                ),
            )
        return {"id": record_id, "stage": stage, "created_at": created_at}

    def storage_gc_runs(self, *, limit: int = 30) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 100)
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT * FROM storage_gc_runs ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        result = []
        for row in rows:
            value = dict(row)
            value["payload"] = json.loads(value["payload"])
            result.append(value)
        return result

    @staticmethod
    def _event_payload_gc_inventory(
        connection: sqlite3.Connection, retention_cutoffs: dict[str, str]
    ) -> dict[str, list[dict[str, Any]]]:
        rows = connection.execute(
            """
            SELECT b.digest, b.size_bytes, b.created_at,
                   e.repository, e.pull_number, e.sequence, e.ingested_at,
                   f.status AS feedback_status,
                   EXISTS(SELECT 1 FROM external_task_sources t WHERE t.digest=b.digest) AS task_reference,
                   COALESCE(w.watermark_count, 0) AS watermark_count,
                   COALESCE(w.minimum_watermark, 0) AS minimum_watermark
            FROM content_blobs b
            LEFT JOIN github_pr_events e ON e.payload_digest=b.digest
            LEFT JOIN feedback_items f ON f.event_sequence=e.sequence
            LEFT JOIN (
                SELECT repository, pull_number,
                       COUNT(*) AS watermark_count,
                       MIN(sequence) AS minimum_watermark
                FROM github_pr_watermarks
                GROUP BY repository, pull_number
            ) w ON w.repository=e.repository AND w.pull_number=e.pull_number
            ORDER BY b.created_at, b.digest, e.sequence
            """
        ).fetchall()
        grouped: dict[str, dict[str, Any]] = {}
        for row in rows:
            digest = str(row["digest"])
            value = grouped.setdefault(
                digest,
                {
                    "kind": "github_event_payload",
                    "digest": digest,
                    "bytes": int(row["size_bytes"]),
                    "created_at": str(row["created_at"]),
                    "repositories": set(),
                    "reference_count": 0,
                    "reasons": set(),
                },
            )
            if row["task_reference"]:
                value["reasons"].add("external_task_source_reference")
            if row["repository"] is None:
                value["reasons"].add("unreferenced_content_blob")
                continue
            repository = str(row["repository"])
            value["repositories"].add(repository)
            value["reference_count"] += 1
            if row["feedback_status"] in {"pending", "deferred", "addressed"}:
                value["reasons"].add("unresolved_feedback_reference")
            cutoff = retention_cutoffs.get(repository)
            if not cutoff:
                value["reasons"].add("no_explicit_event_retention")
            elif str(row["ingested_at"]) >= cutoff:
                value["reasons"].add("within_event_retention")
            if int(row["watermark_count"] or 0) < 1 or int(
                row["minimum_watermark"] or 0
            ) < int(row["sequence"]):
                value["reasons"].add("not_checkpointed_by_every_run")
        candidates = []
        retained = []
        for value in grouped.values():
            reasons = set(value.pop("reasons"))
            value["repositories"] = sorted(value["repositories"])
            if reasons == {"unreferenced_content_blob"}:
                value["reason"] = "unreferenced_content_blob"
                candidates.append(value)
            elif not reasons:
                value["reason"] = "explicit_retention_elapsed_and_checkpointed"
                candidates.append(value)
            else:
                value["reasons"] = sorted(reasons)
                retained.append(value)
        key = lambda item: (item["created_at"], item["digest"])
        return {
            "candidates": sorted(candidates, key=key),
            "retained": sorted(retained, key=key),
        }

    def event_payload_gc_inventory(
        self, retention_cutoffs: dict[str, str]
    ) -> dict[str, list[dict[str, Any]]]:
        normalized = {
            repository.casefold(): cutoff
            for repository, cutoff in retention_cutoffs.items()
        }
        with self._connection() as connection:
            return self._event_payload_gc_inventory(connection, normalized)

    def delete_event_payloads(
        self, digests: tuple[str, ...], *, retention_cutoffs: dict[str, str]
    ) -> dict[str, Any]:
        requested = set(digests)
        if not requested:
            return {"deleted": [], "skipped": []}
        normalized = {
            repository.casefold(): cutoff
            for repository, cutoff in retention_cutoffs.items()
        }
        deleted = []
        with self._connection() as connection:
            self._begin_immediate(connection)
            inventory = self._event_payload_gc_inventory(connection, normalized)
            eligible = {value["digest"]: value for value in inventory["candidates"]}
            for digest in sorted(requested & eligible.keys()):
                value = eligible[digest]
                connection.execute(
                    """
                    INSERT INTO content_blob_tombstones(
                        digest, category, size_bytes, reason, deleted_at
                    ) VALUES (?, 'github_event_payload', ?, ?, ?)
                    ON CONFLICT(digest) DO NOTHING
                    """,
                    (digest, value["bytes"], value["reason"], utc_now()),
                )
                cursor = connection.execute(
                    "DELETE FROM content_blobs WHERE digest=?", (digest,)
                )
                if cursor.rowcount:
                    deleted.append(value)
        return {
            "deleted": deleted,
            "skipped": sorted(requested - {value["digest"] for value in deleted}),
        }

    def github_pr_watermark(self, run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM github_pr_watermarks WHERE run_id=?", (run_id,)
            ).fetchone()
        return dict(row) if row is not None else None

    def update_work_item_status(self, work_item_id: str, status: str) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE work_items SET status=?, updated_at=? WHERE id=?
                """,
                (status, utc_now(), work_item_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"work item not found: {work_item_id}")

    def update_work_item_status_for_run(self, run_id: str, status: str) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE work_items SET status=?, updated_at=?
                WHERE id=(SELECT work_item_id FROM harness_runs WHERE run_id=?)
                """,
                (status, utc_now(), run_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"work item for run not found: {run_id}")

    def context_bundle(self, run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT
                    h.harness,
                    h.model,
                    h.native_session_id,
                    h.created_at AS harness_created_at,
                    w.id AS work_item_id,
                    w.repository,
                    w.kind,
                    w.external_id,
                    w.title,
                    w.status AS work_item_status,
                    w.payload AS work_item_payload,
                    p.id AS context_pack_id,
                    p.schema_version,
                    p.source_digest,
                    p.base_commit,
                    p.payload AS context_payload,
                    p.created_at AS context_created_at
                FROM harness_runs h
                JOIN work_items w ON w.id=h.work_item_id
                JOIN context_packs p ON p.id=h.context_pack_id
                WHERE h.run_id=?
                """,
                (run_id,),
            ).fetchone()
            if row is None:
                return None
            checkpoint = connection.execute(
                """
                SELECT payload FROM checkpoints
                WHERE run_id=? ORDER BY sequence DESC LIMIT 1
                """,
                (run_id,),
            ).fetchone()
        result = dict(row)
        return {
            "work_item": {
                "id": result["work_item_id"],
                "repository": result["repository"],
                "kind": result["kind"],
                "external_id": result["external_id"],
                "title": result["title"],
                "status": result["work_item_status"],
                "payload": json.loads(result["work_item_payload"]),
            },
            "harness_run": {
                "run_id": run_id,
                "harness": result["harness"],
                "model": result["model"],
                "native_session_id": result["native_session_id"],
                "created_at": result["harness_created_at"],
            },
            "context_pack": json.loads(result["context_payload"]),
            "context_metadata": {
                "id": result["context_pack_id"],
                "schema_version": result["schema_version"],
                "source_digest": result["source_digest"],
                "base_commit": result["base_commit"],
                "created_at": result["context_created_at"],
            },
            "checkpoint": (
                json.loads(checkpoint["payload"]) if checkpoint is not None else None
            ),
        }

    def latest_checkpoint_for_work_item(
        self, work_item_id: str
    ) -> dict[str, Any] | None:
        with self._connection() as connection:
            local = connection.execute(
                """
                SELECT payload, created_at FROM checkpoints
                WHERE work_item_id=?
                ORDER BY created_at DESC, rowid DESC LIMIT 1
                """,
                (work_item_id,),
            ).fetchone()
            imported = connection.execute(
                """
                SELECT payload, imported_at FROM context_imports
                WHERE work_item_id=?
                ORDER BY imported_at DESC, rowid DESC LIMIT 1
                """,
                (work_item_id,),
            ).fetchone()
        if local is None and imported is None:
            return None
        if imported is not None and (
            local is None or str(imported["imported_at"]) >= str(local["created_at"])
        ):
            bundle = json.loads(imported["payload"])
            checkpoint = bundle.get("checkpoint")
            return checkpoint if isinstance(checkpoint, dict) else None
        assert local is not None
        return json.loads(local["payload"])

    def latest_harness_session(self, work_item_id: str, harness: str) -> str:
        with self._connection() as connection:
            local = connection.execute(
                """
                SELECT native_session_id, created_at FROM harness_runs
                WHERE work_item_id=? AND harness=? AND native_session_id<>''
                ORDER BY created_at DESC, rowid DESC LIMIT 1
                """,
                (work_item_id, harness),
            ).fetchone()
            imported_rows = connection.execute(
                """
                SELECT payload, imported_at FROM context_imports
                WHERE work_item_id=? ORDER BY imported_at DESC, rowid DESC LIMIT 20
                """,
                (work_item_id,),
            ).fetchall()
        imported_session = ""
        imported_at = ""
        for row in imported_rows:
            bundle = json.loads(row["payload"])
            harness_run = bundle.get("harness_run")
            if not isinstance(harness_run, dict):
                continue
            if harness_run.get("harness") != harness:
                continue
            value = str(harness_run.get("native_session_id", ""))
            if value:
                imported_session = value
                imported_at = str(row["imported_at"])
                break
        if imported_session and (
            local is None or imported_at >= str(local["created_at"])
        ):
            return imported_session
        return str(local["native_session_id"]) if local is not None else ""

    def import_context_bundle(self, bundle: dict[str, Any]) -> dict[str, Any]:
        from reposteward.core.protocol import validate_context_bundle

        validate_context_bundle(bundle, require_checkpoint=True)
        source_work_item = bundle["work_item"]
        harness_run = bundle["harness_run"]
        bundle_digest = str(bundle["bundle_digest"])
        import_id = uuid.uuid4().hex
        work_item_id = uuid.uuid4().hex
        now = utc_now()
        repository = str(source_work_item["repository"]).lower()
        kind = str(source_work_item["kind"])
        external_id = str(source_work_item["external_id"])
        title = str(source_work_item["title"])
        work_item_payload = json.dumps(
            source_work_item.get("payload", {}), ensure_ascii=False
        )
        serialized = json.dumps(bundle, ensure_ascii=False)
        with self._connection() as connection:
            self._begin_immediate(connection)
            existing = connection.execute(
                """
                SELECT id, work_item_id, imported_at FROM context_imports
                WHERE bundle_digest=?
                """,
                (bundle_digest,),
            ).fetchone()
            if existing is not None:
                return {
                    "id": str(existing["id"]),
                    "imported": False,
                    "bundle_digest": bundle_digest,
                    "work_item_id": str(existing["work_item_id"]),
                    "repository": repository,
                    "kind": kind,
                    "external_id": external_id,
                    "source_run_id": str(harness_run["run_id"]),
                    "checkpoint_status": str(bundle["checkpoint"]["status"]),
                    "imported_at": str(existing["imported_at"]),
                }
            connection.execute(
                """
                INSERT INTO work_items(
                    id, repository, kind, external_id, title, status,
                    payload, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'imported', ?, ?, ?)
                ON CONFLICT(repository, kind, external_id) DO NOTHING
                """,
                (
                    work_item_id,
                    repository,
                    kind,
                    external_id,
                    title,
                    work_item_payload,
                    now,
                    now,
                ),
            )
            row = connection.execute(
                """
                SELECT id FROM work_items
                WHERE repository=? AND kind=? AND external_id=?
                """,
                (repository, kind, external_id),
            ).fetchone()
            assert row is not None
            work_item_id = str(row["id"])
            connection.execute(
                """
                INSERT INTO context_imports(
                    id, bundle_digest, work_item_id, source_run_id,
                    payload, imported_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(bundle_digest) DO NOTHING
                """,
                (
                    import_id,
                    bundle_digest,
                    work_item_id,
                    str(harness_run["run_id"]),
                    serialized,
                    now,
                ),
            )
        return {
            "id": import_id,
            "imported": True,
            "bundle_digest": bundle_digest,
            "work_item_id": work_item_id,
            "repository": repository,
            "kind": kind,
            "external_id": external_id,
            "source_run_id": str(harness_run["run_id"]),
            "checkpoint_status": str(bundle["checkpoint"]["status"]),
            "imported_at": now,
        }

    def upsert_candidate(self, candidate: Candidate) -> None:
        now = utc_now()
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO candidates(
                    repository, issue_number, payload, score, blocked,
                    status, discovered_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'candidate', ?, ?)
                ON CONFLICT(repository, issue_number) DO UPDATE SET
                    payload=excluded.payload,
                    score=excluded.score,
                    blocked=excluded.blocked,
                    discovered_at=excluded.discovered_at,
                    updated_at=excluded.updated_at
                """,
                (
                    candidate.issue.repository.lower(),
                    candidate.issue.number,
                    json.dumps(candidate.to_dict(), ensure_ascii=False),
                    candidate.score,
                    int(bool(candidate.blockers)),
                    candidate.discovered_at or now,
                    now,
                ),
            )

    def candidate(self, repository: str, issue_number: int) -> Candidate | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT payload FROM candidates WHERE repository=? AND issue_number=?",
                (repository.lower(), issue_number),
            ).fetchone()
        if row is None:
            return None
        return Candidate.from_dict(json.loads(row["payload"]))

    def candidates(
        self,
        *,
        include_blocked: bool = False,
        status: str = "candidate",
        limit: int = 50,
        auto_prepare_repositories: tuple[str, ...] = (),
        min_score: float | None = None,
    ) -> list[tuple[Candidate, str]]:
        clauses = ["status=?"]
        parameters: list[Any] = [status]
        if not include_blocked:
            clauses.append("blocked=0")
        if auto_prepare_repositories:
            placeholders = ",".join("?" for _ in auto_prepare_repositories)
            clauses.append(f"repository IN ({placeholders})")
            parameters.extend(value.lower() for value in auto_prepare_repositories)
        if min_score is not None:
            clauses.append("score>=?")
            parameters.append(min_score)
        parameters.append(limit)
        sql = (
            "SELECT payload, status FROM candidates WHERE "
            + " AND ".join(clauses)
            + " ORDER BY score DESC, updated_at DESC LIMIT ?"
        )
        with self._connection() as connection:
            rows = connection.execute(sql, parameters).fetchall()
        return [
            (Candidate.from_dict(json.loads(row["payload"])), str(row["status"]))
            for row in rows
        ]

    def set_candidate_status(
        self, repository: str, issue_number: int, status: str
    ) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE candidates SET status=?, updated_at=?
                WHERE repository=? AND issue_number=?
                """,
                (status, utc_now(), repository.lower(), issue_number),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"candidate not found: {repository}#{issue_number}")

    @staticmethod
    def _lease_inputs(
        scope: str,
        owner: str,
        ttl_seconds: int,
        now: datetime | None,
    ) -> tuple[str, str, datetime, str, str]:
        normalized_scope = scope.strip().casefold()
        normalized_owner = owner.strip()
        if not normalized_scope or len(normalized_scope) > 500:
            raise ValueError("run lease scope must contain at most 500 characters")
        if not normalized_owner or len(normalized_owner) > 128:
            raise ValueError("run lease owner must contain at most 128 characters")
        if isinstance(ttl_seconds, bool) or not 5 <= ttl_seconds <= 86_400:
            raise ValueError("run lease ttl_seconds must be between 5 and 86400")
        current = now or datetime.now(UTC)
        if current.tzinfo is None:
            raise ValueError("run lease time must include a timezone")
        current = current.astimezone(UTC)
        current_text = current.isoformat(timespec="microseconds")
        expires_at = (current + timedelta(seconds=ttl_seconds)).isoformat(
            timespec="microseconds"
        )
        return (
            normalized_scope,
            normalized_owner,
            current,
            current_text,
            expires_at,
        )

    @staticmethod
    def _append_run_lease_event(
        connection: sqlite3.Connection,
        lease: RunLease,
        action: str,
        created_at: str,
    ) -> None:
        connection.execute(
            """
            INSERT INTO run_lease_events(
                scope, owner, generation, action, expires_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                lease.scope,
                lease.owner,
                lease.generation,
                action,
                lease.expires_at,
                created_at,
            ),
        )

    def acquire_run_lease(
        self,
        scope: str,
        *,
        owner: str,
        ttl_seconds: int = 90,
        now: datetime | None = None,
    ) -> RunLease:
        normalized_scope, normalized_owner, _, current_text, expires_at = (
            self._lease_inputs(scope, owner, ttl_seconds, now)
        )
        with self._connection(guard_bound_lease=False) as connection:
            self._begin_immediate(connection)
            row = connection.execute(
                "SELECT * FROM run_leases WHERE scope=?", (normalized_scope,)
            ).fetchone()
            if row is None:
                generation = 1
                action = "acquired"
                connection.execute(
                    """
                    INSERT INTO run_leases(
                        scope, owner, generation, expires_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        normalized_scope,
                        normalized_owner,
                        generation,
                        expires_at,
                        current_text,
                    ),
                )
            else:
                current_owner = str(row["owner"])
                active = str(row["expires_at"]) > current_text
                if active and current_owner != normalized_owner:
                    raise StoreError(
                        f"run lease is already held for {normalized_scope}"
                    )
                generation = int(row["generation"])
                if not active:
                    generation += 1
                    action = (
                        "taken_over"
                        if current_owner != normalized_owner
                        else "reacquired"
                    )
                else:
                    action = "renewed"
                connection.execute(
                    """
                    UPDATE run_leases
                    SET owner=?, generation=?, expires_at=?, updated_at=?
                    WHERE scope=?
                    """,
                    (
                        normalized_owner,
                        generation,
                        expires_at,
                        current_text,
                        normalized_scope,
                    ),
                )
            lease = RunLease(normalized_scope, normalized_owner, generation, expires_at)
            self._append_run_lease_event(connection, lease, action, current_text)
        return lease

    def renew_run_lease(
        self,
        lease: RunLease,
        *,
        ttl_seconds: int = 90,
        now: datetime | None = None,
    ) -> RunLease:
        scope, owner, _, current_text, expires_at = self._lease_inputs(
            lease.scope, lease.owner, ttl_seconds, now
        )
        renewed = RunLease(scope, owner, lease.generation, expires_at)
        with self._connection(guard_bound_lease=False) as connection:
            self._begin_immediate(connection)
            cursor = connection.execute(
                """
                UPDATE run_leases SET expires_at=?, updated_at=?
                WHERE scope=? AND owner=? AND generation=? AND expires_at>?
                """,
                (
                    expires_at,
                    current_text,
                    scope,
                    owner,
                    lease.generation,
                    current_text,
                ),
            )
            if cursor.rowcount != 1:
                raise StoreError(f"run lease is stale for {scope}")
            self._append_run_lease_event(connection, renewed, "renewed", current_text)
        return renewed

    @staticmethod
    def _assert_run_lease_row(
        connection: sqlite3.Connection,
        lease: RunLease,
        *,
        now: datetime | None = None,
    ) -> None:
        current = now or datetime.now(UTC)
        if current.tzinfo is None:
            raise ValueError("run lease time must include a timezone")
        current_text = current.astimezone(UTC).isoformat(timespec="microseconds")
        row = connection.execute(
            """
            SELECT 1 FROM run_leases
            WHERE scope=? AND owner=? AND generation=? AND expires_at>?
            """,
            (lease.scope, lease.owner, lease.generation, current_text),
        ).fetchone()
        if row is None:
            raise StoreError(f"run lease is stale for {lease.scope}")

    def validate_run_lease(
        self, lease: RunLease, *, now: datetime | None = None
    ) -> None:
        with self._connection(guard_bound_lease=False) as connection:
            self._assert_run_lease_row(connection, lease, now=now)

    def release_run_lease(self, lease: RunLease) -> None:
        created_at = utc_now()
        released = RunLease(lease.scope, lease.owner, lease.generation, created_at)
        with self._connection(guard_bound_lease=False) as connection:
            self._begin_immediate(connection)
            cursor = connection.execute(
                """
                UPDATE run_leases SET expires_at=?, updated_at=?
                WHERE scope=? AND owner=? AND generation=?
                """,
                (
                    created_at,
                    created_at,
                    lease.scope,
                    lease.owner,
                    lease.generation,
                ),
            )
            if cursor.rowcount != 1:
                raise StoreError(f"run lease is stale for {lease.scope}")
            self._append_run_lease_event(connection, released, "released", created_at)

    @contextmanager
    def bind_run_lease(self, lease: RunLease) -> Iterator[None]:
        """Require guarded run updates in the current execution context."""
        token = self._run_lease_context.set(lease)
        try:
            yield
        finally:
            self._run_lease_context.reset(token)

    def run_lease_events(self, scope: str, *, limit: int = 100) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM run_lease_events
                WHERE scope=? ORDER BY sequence DESC LIMIT ?
                """,
                (scope.strip().casefold(), limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def start_run(self, repository: str, issue_number: int, stage: str) -> str:
        run_id = uuid.uuid4().hex
        now = utc_now()
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO runs(
                    id, repository, issue_number, stage, status, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'running', ?, ?)
                """,
                (run_id, repository.lower(), issue_number, stage, now, now),
            )
        return run_id

    def update_run(
        self,
        run_id: str,
        *,
        status: str,
        stage: str | None = None,
        worktree: str | None = None,
        details: dict[str, Any] | None = None,
        lease: RunLease | None = None,
    ) -> None:
        assignments = ["status=?", "updated_at=?"]
        values: list[Any] = [status, utc_now()]
        if stage is not None:
            assignments.append("stage=?")
            values.append(stage)
        if worktree is not None:
            assignments.append("worktree=?")
            values.append(worktree)
        if details is not None:
            assignments.append("details=?")
            values.append(json.dumps(details, ensure_ascii=False))
        values.append(run_id)
        with self._connection() as connection:
            effective_lease = lease
            if effective_lease is not None:
                if self._run_lease_context.get() is None:
                    self._begin_immediate(connection)
                self._assert_run_lease_row(connection, effective_lease)
            connection.execute(
                f"UPDATE runs SET {', '.join(assignments)} WHERE id=?", values
            )
            if status == "ready" and details is not None:
                verify_feedback(connection, run_id, details, utc_now())

    def latest_run(self, repository: str, issue_number: int) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT * FROM runs
                WHERE repository=? AND issue_number=?
                ORDER BY created_at DESC LIMIT 1
                """,
                (repository.lower(), issue_number),
            ).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["details"] = json.loads(result["details"])
        return result

    def run(self, run_id: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM runs WHERE id=?", (run_id,)
            ).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["details"] = json.loads(result["details"])
        return result

    def latest_runs_for_repository(
        self, repository: str, *, limit: int = 500, include_external: bool = True
    ) -> list[dict[str, Any]]:
        """Return one latest run per Issue without N+1 queries."""
        limit = min(max(limit, 1), 1_000)
        with self._connection() as connection:
            rows = connection.execute(
                """
                WITH ranked AS (
                    SELECT r.*, r.rowid AS run_rowid,
                           ROW_NUMBER() OVER (
                               PARTITION BY repository, issue_number
                               ORDER BY created_at DESC, r.rowid DESC
                           ) AS run_rank
                    FROM runs r WHERE repository=? AND (? OR stage<>'external')
                )
                SELECT ranked.*, submissions.pr_url AS submission_pr_url
                FROM ranked
                LEFT JOIN submissions
                  ON submissions.repository=ranked.repository
                 AND submissions.issue_number=ranked.issue_number
                WHERE run_rank=1
                ORDER BY updated_at, id LIMIT ?
                """,
                (repository.casefold(), include_external, limit),
            ).fetchall()
        result = []
        for row in rows:
            value = dict(row)
            value.pop("run_rank", None)
            value.pop("run_rowid", None)
            value["details"] = json.loads(str(value["details"]))
            result.append(value)
        return result
