"""Governance, owner-review, merge, publication & branch-cleanup ledger mixin."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from reposteward.storage.store import RunLease

from reposteward.storage.schema import (
    OWNER_REVIEW_FACT_KEYS,
    PUBLICATION_ACTIONS,
    PUBLICATION_COMPLETED_OUTCOMES,
    PUBLICATION_PAYLOAD_KEYS,
    _canonical_json,
    _is_lower_hex,
    _json_digest,
)


def _store_mod() -> Any:
    from reposteward.storage import store

    return store


class GovernanceStoreMixin:
    def append_owner_review_attestation(
        self, *, facts: dict[str, Any]
    ) -> dict[str, Any]:
        """Append one immutable owner review bound to exact merge facts."""
        if set(facts) != OWNER_REVIEW_FACT_KEYS:
            raise _store_mod().StoreError("owner review facts have an unexpected shape")
        normalized = dict(facts)
        if isinstance(facts["pull_number"], bool) or not isinstance(
            facts["pull_number"], int
        ):
            raise TypeError("owner review pull_number must be an integer")
        string_keys = OWNER_REVIEW_FACT_KEYS - {"pull_number"}
        if any(not isinstance(facts[key], str) for key in string_keys):
            raise TypeError("owner review fact values must be strings")
        normalized["repository"] = str(facts["repository"]).casefold()
        normalized["actor"] = str(facts["actor"]).strip()
        if int(normalized["pull_number"]) < 1:
            raise ValueError("owner review pull_number must be positive")
        if not normalized["run_id"] or not normalized["actor"]:
            raise ValueError("owner review run and actor must not be empty")
        for key in ("head_sha", "base_sha"):
            value = str(normalized[key])
            if not _is_lower_hex(value, 40):
                raise ValueError(f"owner review {key} must be 40 lowercase hex chars")
        for key in (
            "policy_digest",
            "diff_digest",
            "checks_digest",
            "conversation_digest",
            "dependency_digest",
            "activity_digest",
            "rules_digest",
        ):
            value = str(normalized[key])
            if not _is_lower_hex(value, 64):
                raise ValueError(f"owner review {key} must be 64 lowercase hex chars")
        review_facts_digest = _json_digest(normalized)
        material = {
            "schema_version": 1,
            "source": "owner_attestation",
            "facts": normalized,
            "review_facts_digest": review_facts_digest,
        }
        attestation_digest = _json_digest(material)
        now = _store_mod().utc_now()
        attestation_id = _store_mod().uuid.uuid4().hex
        with self._connection() as connection:
            self._begin_immediate(connection)
            run = connection.execute(
                "SELECT repository FROM runs WHERE id=?", (normalized["run_id"],)
            ).fetchone()
            if run is None or str(run["repository"]) != normalized["repository"]:
                raise _store_mod().StoreError(
                    "owner review does not match its tracked run"
                )
            previous = connection.execute(
                """
                SELECT * FROM owner_review_attestations
                WHERE review_facts_digest=?
                """,
                (review_facts_digest,),
            ).fetchone()
            if previous is not None:
                value = self._owner_review_attestation(previous)
                return {**value, "idempotent": True}
            connection.execute(
                """
                INSERT INTO owner_review_attestations(
                    id, repository, pull_number, run_id, actor, head_sha,
                    base_sha, policy_digest, review_facts_digest,
                    attestation_digest, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    attestation_id,
                    normalized["repository"],
                    int(normalized["pull_number"]),
                    normalized["run_id"],
                    normalized["actor"],
                    normalized["head_sha"],
                    normalized["base_sha"],
                    normalized["policy_digest"],
                    review_facts_digest,
                    attestation_digest,
                    _canonical_json(material),
                    now,
                ),
            )
        return {
            "id": attestation_id,
            **material,
            "attestation_digest": attestation_digest,
            "created_at": now,
            "idempotent": False,
        }

    @staticmethod
    def _owner_review_attestation(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        payload = json.loads(str(value["payload"]))
        if not isinstance(payload, dict):
            raise _store_mod().StoreError("owner review attestation was modified")
        facts = payload.get("facts")
        if not isinstance(facts, dict) or set(facts) != OWNER_REVIEW_FACT_KEYS:
            raise _store_mod().StoreError("owner review attestation was modified")
        review_facts_digest = _json_digest(facts)
        material = {
            "schema_version": 1,
            "source": "owner_attestation",
            "facts": facts,
            "review_facts_digest": review_facts_digest,
        }
        scope = {
            "repository": str(value["repository"]),
            "pull_number": int(value["pull_number"]),
            "run_id": str(value["run_id"]),
            "actor": str(value["actor"]),
            "head_sha": str(value["head_sha"]),
            "base_sha": str(value["base_sha"]),
            "policy_digest": str(value["policy_digest"]),
        }
        if (
            payload != material
            or any(facts.get(key) != expected for key, expected in scope.items())
            or str(value["review_facts_digest"]) != review_facts_digest
            or str(value["attestation_digest"]) != _json_digest(material)
        ):
            raise _store_mod().StoreError("owner review attestation was modified")
        value["payload"] = payload
        value["facts"] = facts
        return value

    def latest_owner_review_attestation(
        self, repository: str, pull_number: int
    ) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT * FROM owner_review_attestations
                WHERE repository=? AND pull_number=?
                ORDER BY sequence DESC LIMIT 1
                """,
                (repository.casefold(), pull_number),
            ).fetchone()
        return self._owner_review_attestation(row) if row is not None else None

    def owner_review_attestations(
        self, repository: str, pull_number: int, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM owner_review_attestations
                WHERE repository=? AND pull_number=?
                ORDER BY sequence DESC LIMIT ?
                """,
                (repository.casefold(), pull_number, limit),
            ).fetchall()
        return [self._owner_review_attestation(row) for row in rows]

    def append_merge_decision(
        self,
        *,
        repository: str,
        pull_number: int,
        head_sha: str,
        base_sha: str,
        policy_digest: str,
        decision: dict[str, Any],
    ) -> dict[str, Any]:
        """Append one immutable merge evaluation, including repeated evaluations."""
        if pull_number < 1:
            raise ValueError("pull_number must be positive")
        decision_id = _store_mod().uuid.uuid4().hex
        now = _store_mod().utc_now()
        payload = _canonical_json(decision)
        snapshot_digest = str(decision.get("snapshot_digest", ""))
        decision_digest = str(decision.get("decision_digest", ""))
        if not snapshot_digest or not decision_digest:
            raise _store_mod().StoreError("merge decision is missing its audit digests")
        snapshot = decision.get("snapshot")
        if not isinstance(snapshot, dict) or _json_digest(snapshot) != snapshot_digest:
            raise _store_mod().StoreError(
                "merge decision snapshot does not match its digest"
            )
        expected_scope = {
            "repository": repository.casefold(),
            "pull_number": pull_number,
            "head_sha": head_sha,
            "base_sha": base_sha,
            "policy_digest": policy_digest,
        }
        if any(snapshot.get(key) != value for key, value in expected_scope.items()):
            raise _store_mod().StoreError(
                "merge decision snapshot does not match its audit scope"
            )
        decision_material = {
            key: decision.get(key)
            for key in (
                "eligible",
                "reasons",
                "risk_categories",
                "risk_files",
                "snapshot_digest",
            )
        }
        if _json_digest(decision_material) != decision_digest:
            raise _store_mod().StoreError("merge decision does not match its digest")
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO merge_decisions(
                    id, repository, pull_number, head_sha, base_sha,
                    policy_digest, snapshot_digest, eligible,
                    decision_digest, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    decision_id,
                    repository.casefold(),
                    pull_number,
                    head_sha,
                    base_sha,
                    policy_digest,
                    snapshot_digest,
                    int(bool(decision.get("eligible"))),
                    decision_digest,
                    payload,
                    now,
                ),
            )
        return {
            "id": decision_id,
            "repository": repository.casefold(),
            "pull_number": pull_number,
            "decision_digest": decision_digest,
            "created_at": now,
        }

    def append_portfolio_dependency_event(
        self,
        *,
        repository: str,
        pull_number: int,
        dependency_number: int,
        head_sha: str,
        action: str,
        actor: str,
    ) -> dict[str, Any]:
        """Append one head-bound maintainer dependency attestation."""
        normalized_repository = repository.casefold()
        normalized_action = action.casefold()
        normalized_actor = actor.strip()
        if pull_number < 1 or dependency_number < 1:
            raise ValueError("dependency pull numbers must be positive")
        if pull_number == dependency_number:
            raise ValueError("a pull request cannot depend on itself")
        if normalized_action not in {"confirm", "revoke"}:
            raise ValueError("dependency action must be confirm or revoke")
        if not normalized_actor:
            raise ValueError("dependency actor must not be empty")
        if len(head_sha) != 40 or any(
            value not in "0123456789abcdef" for value in head_sha
        ):
            raise ValueError("dependency head_sha must be 40 lowercase hex chars")
        with self._connection() as connection:
            self._begin_immediate(connection)
            previous = connection.execute(
                """
                SELECT id, head_sha, action, actor, source,
                       event_digest, payload, created_at
                FROM portfolio_dependency_events
                WHERE repository=? AND pull_number=? AND dependency_number=?
                ORDER BY sequence DESC LIMIT 1
                """,
                (normalized_repository, pull_number, dependency_number),
            ).fetchone()
            if previous is not None and (
                str(previous["head_sha"]) == head_sha
                and str(previous["action"]) == normalized_action
                and str(previous["actor"]) == normalized_actor
                and str(previous["source"]) == "maintainer_attestation"
            ):
                previous_payload = json.loads(str(previous["payload"]))
                expected_previous = {
                    "schema_version": 1,
                    "repository": normalized_repository,
                    "pull_number": pull_number,
                    "dependency_number": dependency_number,
                    "head_sha": head_sha,
                    "action": normalized_action,
                    "actor": normalized_actor,
                    "source": "maintainer_attestation",
                    "previous_event_id": (
                        str(previous_payload.get("previous_event_id") or "")
                        if isinstance(previous_payload, dict)
                        else ""
                    ),
                }
                if previous_payload != expected_previous or _json_digest(
                    expected_previous
                ) != str(previous["event_digest"]):
                    raise _store_mod().StoreError(
                        "portfolio dependency audit was modified"
                    )
                return {
                    "id": str(previous["id"]),
                    **previous_payload,
                    "event_digest": str(previous["event_digest"]),
                    "created_at": str(previous["created_at"]),
                    "idempotent": True,
                }
            material = {
                "schema_version": 1,
                "repository": normalized_repository,
                "pull_number": pull_number,
                "dependency_number": dependency_number,
                "head_sha": head_sha,
                "action": normalized_action,
                "actor": normalized_actor,
                "source": "maintainer_attestation",
                "previous_event_id": str(previous["id"]) if previous else "",
            }
            event_digest = _json_digest(material)
            payload = _canonical_json(material)
            event_id = _store_mod().uuid.uuid4().hex
            now = _store_mod().utc_now()
            connection.execute(
                """
                INSERT OR IGNORE INTO portfolio_dependency_events(
                    id, repository, pull_number, dependency_number, head_sha,
                    action, actor, source, event_digest, payload, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    normalized_repository,
                    pull_number,
                    dependency_number,
                    head_sha,
                    normalized_action,
                    normalized_actor,
                    "maintainer_attestation",
                    event_digest,
                    payload,
                    now,
                ),
            )
            stored = connection.execute(
                """
                SELECT id, created_at FROM portfolio_dependency_events
                WHERE event_digest=?
                """,
                (event_digest,),
            ).fetchone()
            assert stored is not None
            return {
                "id": str(stored["id"]),
                **material,
                "event_digest": event_digest,
                "created_at": str(stored["created_at"]),
                "idempotent": str(stored["id"]) != event_id,
            }

    def latest_portfolio_dependency_events(
        self, repository: str, *, pull_number: int = 0
    ) -> list[dict[str, Any]]:
        """Return the latest append-only action for every dependency pair."""
        normalized_repository = repository.casefold()
        with self._connection() as connection:
            rows = connection.execute(
                """
                WITH ranked AS (
                    SELECT *, ROW_NUMBER() OVER (
                        PARTITION BY repository, pull_number, dependency_number
                        ORDER BY sequence DESC
                    ) AS dependency_rank
                    FROM portfolio_dependency_events
                    WHERE repository=? AND (?=0 OR pull_number=?)
                )
                SELECT * FROM ranked
                WHERE dependency_rank=1
                ORDER BY pull_number, dependency_number
                """,
                (normalized_repository, pull_number, pull_number),
            ).fetchall()
        return [self._portfolio_dependency_event(row) for row in rows]

    @staticmethod
    def _portfolio_dependency_event(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        value.pop("dependency_rank", None)
        payload = json.loads(str(value["payload"]))
        if not isinstance(payload, dict):
            raise _store_mod().StoreError("portfolio dependency audit was modified")
        material = {
            "schema_version": 1,
            "repository": str(value["repository"]),
            "pull_number": int(value["pull_number"]),
            "dependency_number": int(value["dependency_number"]),
            "head_sha": str(value["head_sha"]),
            "action": str(value["action"]),
            "actor": str(value["actor"]),
            "source": str(value["source"]),
            "previous_event_id": str(payload.get("previous_event_id") or ""),
        }
        if payload != material or _json_digest(material) != str(value["event_digest"]):
            raise _store_mod().StoreError("portfolio dependency audit was modified")
        value["payload"] = payload
        return value

    def portfolio_dependency_events(
        self, repository: str, *, pull_number: int = 0, limit: int = 100
    ) -> list[dict[str, Any]]:
        """Read recent dependency audit events without collapsing their history."""
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM portfolio_dependency_events
                WHERE repository=? AND (?=0 OR pull_number=?)
                ORDER BY sequence DESC LIMIT ?
                """,
                (repository.casefold(), pull_number, pull_number, limit),
            ).fetchall()
        return [self._portfolio_dependency_event(row) for row in rows]

    def merge_decisions(
        self, repository: str, pull_number: int, *, limit: int = 30
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 100)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM merge_decisions
                WHERE repository=? AND pull_number=?
                ORDER BY created_at DESC LIMIT ?
                """,
                (repository.casefold(), pull_number, limit),
            ).fetchall()
        result = []
        for row in rows:
            value = dict(row)
            value["eligible"] = bool(value["eligible"])
            value["payload"] = json.loads(value["payload"])
            result.append(value)
        return result

    def merge_decision(self, decision_id: str) -> dict[str, Any] | None:
        """Read one merge decision and reject any materialized audit mismatch."""
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM merge_decisions WHERE id=?", (decision_id,)
            ).fetchone()
        if row is None:
            return None
        value = dict(row)
        payload = json.loads(str(value["payload"]))
        snapshot = payload.get("snapshot")
        if not isinstance(snapshot, dict):
            raise _store_mod().StoreError("merge decision audit has no snapshot")
        if _json_digest(snapshot) != str(value["snapshot_digest"]):
            raise _store_mod().StoreError("merge decision audit snapshot was modified")
        scope = {
            "repository": str(value["repository"]),
            "pull_number": int(value["pull_number"]),
            "head_sha": str(value["head_sha"]),
            "base_sha": str(value["base_sha"]),
            "policy_digest": str(value["policy_digest"]),
        }
        if any(snapshot.get(key) != expected for key, expected in scope.items()):
            raise _store_mod().StoreError("merge decision audit scope was modified")
        material = {
            key: payload.get(key)
            for key in (
                "eligible",
                "reasons",
                "risk_categories",
                "risk_files",
                "snapshot_digest",
            )
        }
        if _json_digest(material) != str(value["decision_digest"]):
            raise _store_mod().StoreError("merge decision audit result was modified")
        if bool(value["eligible"]) != bool(payload.get("eligible")):
            raise _store_mod().StoreError(
                "merge decision audit eligibility was modified"
            )
        value["eligible"] = bool(value["eligible"])
        value["payload"] = payload
        return value

    def append_publication_attempt(
        self,
        *,
        attempt_id: str,
        step_id: str,
        run_id: str,
        repository: str,
        issue_number: int,
        actor: str,
        action: str,
        stage: str,
        outcome: str,
        destination: str,
        branch: str,
        head_sha: str,
        base_branch: str,
        expected_remote_sha: str = "",
        target_pull_number: int = 0,
        lease: RunLease,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Append one bounded publication intent or reconciliation result."""
        if not attempt_id or not step_id or not run_id:
            raise ValueError("publication attempt identities must not be empty")
        repository = repository.casefold()
        destination = destination.casefold()
        actor = actor.strip()
        if (
            not repository
            or not destination
            or not actor
            or not branch
            or not base_branch
        ):
            raise ValueError("publication attempt fields must not be empty")
        if issue_number < 1 or target_pull_number < 0:
            raise ValueError("publication issue and pull numbers must be valid")
        expected_lease_scope = f"issue:{repository}#{issue_number}"
        if lease.scope != expected_lease_scope:
            raise _store_mod().StoreError(
                "publication lease does not match its repository and issue"
            )
        if action not in PUBLICATION_ACTIONS:
            raise ValueError(f"unsupported publication action: {action!r}")
        if stage not in {"applying", "completed"}:
            raise ValueError(f"unsupported publication stage: {stage!r}")
        allowed_outcomes = (
            {"pending"} if stage == "applying" else PUBLICATION_COMPLETED_OUTCOMES
        )
        if outcome not in allowed_outcomes:
            raise ValueError("publication stage and outcome do not match")
        if not _is_lower_hex(head_sha, 40):
            raise ValueError("publication head_sha must be a lowercase Git SHA")
        if expected_remote_sha and not _is_lower_hex(expected_remote_sha, 40):
            raise ValueError(
                "publication expected_remote_sha must be empty or a lowercase Git SHA"
            )
        if len(branch) > 255 or len(base_branch) > 255:
            raise ValueError("publication branch names are too long")
        if not isinstance(payload, dict):
            raise TypeError("publication payload must be an object")
        unknown_payload = set(payload) - PUBLICATION_PAYLOAD_KEYS
        if unknown_payload:
            raise ValueError(
                "publication payload contains unsupported fields: "
                + ", ".join(sorted(unknown_payload))
            )
        if any(not isinstance(value, (str, int, bool)) for value in payload.values()):
            raise TypeError("publication payload values must be bounded scalars")
        encoded_payload = _canonical_json(payload)
        if len(encoded_payload.encode()) > 4_096:
            raise ValueError("publication payload exceeds 4096 bytes")
        record_id = _store_mod().uuid.uuid4().hex
        now = _store_mod().utc_now()
        with self._connection() as connection:
            self._begin_immediate(connection)
            self._assert_run_lease_row(connection, lease)
            run = connection.execute(
                "SELECT repository, issue_number FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            if run is None:
                raise _store_mod().StoreError(
                    "publication attempt references a missing run"
                )
            if (
                str(run["repository"]) != repository
                or int(run["issue_number"]) != issue_number
            ):
                raise _store_mod().StoreError(
                    "publication attempt does not match its run"
                )
            previous = connection.execute(
                """
                SELECT attempt_id, run_id, repository, issue_number, actor, action,
                       destination, branch, head_sha, base_branch,
                       expected_remote_sha, target_pull_number
                FROM publication_attempts WHERE step_id=? LIMIT 1
                """,
                (step_id,),
            ).fetchone()
            identity = {
                "attempt_id": attempt_id,
                "run_id": run_id,
                "repository": repository,
                "issue_number": issue_number,
                "actor": actor,
                "action": action,
                "destination": destination,
                "branch": branch,
                "head_sha": head_sha,
                "base_branch": base_branch,
                "expected_remote_sha": expected_remote_sha,
                "target_pull_number": target_pull_number,
            }
            if previous is not None and any(
                previous[key] != value for key, value in identity.items()
            ):
                raise _store_mod().StoreError("publication step identity changed")
            try:
                connection.execute(
                    """
                    INSERT INTO publication_attempts(
                        id, attempt_id, step_id, run_id, repository, issue_number,
                        actor, action, stage, outcome, destination, branch, head_sha,
                        base_branch, expected_remote_sha, target_pull_number,
                        lease_owner, lease_generation, payload, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record_id,
                        attempt_id,
                        step_id,
                        run_id,
                        repository,
                        issue_number,
                        actor,
                        action,
                        stage,
                        outcome,
                        destination,
                        branch,
                        head_sha,
                        base_branch,
                        expected_remote_sha,
                        target_pull_number,
                        lease.owner,
                        lease.generation,
                        encoded_payload,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise _store_mod().StoreError(
                    "publication step already contains this stage"
                ) from exc
        return {
            "id": record_id,
            "attempt_id": attempt_id,
            "step_id": step_id,
            "action": action,
            "stage": stage,
            "outcome": outcome,
            "lease_owner": lease.owner,
            "lease_generation": lease.generation,
            "created_at": now,
        }

    @staticmethod
    def _publication_attempt(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        value["payload"] = json.loads(str(value["payload"]))
        return value

    def publication_attempts(
        self, run_id: str, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM publication_attempts
                WHERE run_id=? ORDER BY sequence ASC LIMIT ?
                """,
                (run_id, limit),
            ).fetchall()
        return [self._publication_attempt(row) for row in rows]

    def incomplete_publication_attempts(
        self, run_id: str, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT applying.*
                FROM publication_attempts applying
                WHERE applying.run_id=? AND applying.stage='applying'
                  AND NOT EXISTS (
                      SELECT 1 FROM publication_attempts completed
                      WHERE completed.step_id=applying.step_id
                        AND completed.stage='completed'
                  )
                ORDER BY applying.sequence ASC LIMIT ?
                """,
                (run_id, limit),
            ).fetchall()
        return [self._publication_attempt(row) for row in rows]

    def publication_action_completed(
        self,
        run_id: str,
        *,
        action: str,
        target_pull_number: int = 0,
    ) -> bool:
        if action not in PUBLICATION_ACTIONS:
            raise ValueError(f"unsupported publication action: {action!r}")
        if target_pull_number < 0:
            raise ValueError("publication pull number must not be negative")
        with self._connection() as connection:
            row = connection.execute(
                """
                SELECT 1 FROM publication_attempts
                WHERE run_id=? AND action=? AND stage='completed'
                  AND outcome IN ('succeeded', 'reconciled', 'already_current')
                  AND (?=0 OR target_pull_number=?)
                LIMIT 1
                """,
                (run_id, action, target_pull_number, target_pull_number),
            ).fetchone()
        return row is not None

    def branch_cleanup_runs(
        self, repository: str, *, limit: int = 500
    ) -> list[dict[str, Any]]:
        """Return every bounded submitted run with authoritative merge outcomes."""
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                WITH ranked_merges AS (
                    SELECT m.*,
                           ROW_NUMBER() OVER (
                               PARTITION BY run_id
                               ORDER BY created_at DESC, rowid DESC
                           ) AS merge_rank
                    FROM merge_executions m WHERE stage='completed'
                ),
                ranked_cleanup AS (
                    SELECT c.*,
                           ROW_NUMBER() OVER (
                               PARTITION BY run_id
                               ORDER BY created_at DESC, rowid DESC
                           ) AS cleanup_rank
                    FROM branch_cleanup_attempts c WHERE stage='completed'
                )
                SELECT r.id, r.repository, r.issue_number, r.status, r.details,
                       r.created_at, s.pr_url,
                       m.pull_number AS merge_pull_number,
                       m.outcome AS merge_outcome,
                       m.head_sha AS merge_head_sha,
                       c.outcome AS cleanup_outcome
                FROM runs r
                LEFT JOIN submissions s
                  ON s.repository=r.repository AND s.issue_number=r.issue_number
                LEFT JOIN ranked_merges m
                  ON m.run_id=r.id AND m.merge_rank=1
                LEFT JOIN ranked_cleanup c
                  ON c.run_id=r.id AND c.cleanup_rank=1
                WHERE r.repository=? AND r.status='submitted'
                ORDER BY r.created_at, r.id LIMIT ?
                """,
                (repository.casefold(), limit + 1),
            ).fetchall()
        if len(rows) > limit:
            raise _store_mod().StoreError(
                "branch cleanup backlog exceeded 500 runs; narrow repository state"
            )
        result = []
        for row in rows:
            value = dict(row)
            try:
                details = json.loads(str(value.pop("details")))
            except json.JSONDecodeError as exc:
                raise _store_mod().StoreError(
                    "branch cleanup run details were modified"
                ) from exc
            if not isinstance(details, dict):
                raise _store_mod().StoreError(
                    "branch cleanup run details were modified"
                )
            pr_url = str(details.get("pr_url") or value.pop("pr_url") or "")
            pull_number = int(value.pop("merge_pull_number") or 0)
            if not pull_number and "/pull/" in pr_url:
                tail = pr_url.rsplit("/pull/", 1)[1].rstrip("/")
                pull_number = int(tail) if tail.isdecimal() else 0
            result.append(
                {
                    "run_id": str(value["id"]),
                    "repository": str(value["repository"]),
                    "issue_number": int(value["issue_number"]),
                    "status": str(value["status"]),
                    "branch": str(details.get("branch") or ""),
                    "head_sha": str(details.get("commit_sha") or ""),
                    "pull_number": pull_number,
                    "pr_url": pr_url,
                    "merge_outcome": str(value.pop("merge_outcome") or ""),
                    "merge_head_sha": str(value.pop("merge_head_sha") or ""),
                    "cleanup_outcome": str(value.pop("cleanup_outcome") or ""),
                    "created_at": str(value["created_at"]),
                }
            )
        return result

    def append_branch_cleanup_attempt(
        self,
        *,
        attempt_id: str,
        run_id: str,
        repository: str,
        issue_number: int,
        pull_number: int,
        actor: str,
        branch: str,
        head_sha: str,
        plan_digest: str,
        stage: str,
        outcome: str,
        reasons: tuple[str, ...] = (),
        lease: RunLease,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Append one lease-bound branch cleanup intent or terminal result."""
        repository = repository.casefold()
        actor = actor.strip()
        if (
            not _is_lower_hex(attempt_id, 32)
            or not _is_lower_hex(run_id, 32)
            or not repository
            or not actor
            or len(actor) > 128
            or not branch
        ):
            raise ValueError("branch cleanup identities must not be empty")
        if issue_number < 1 or pull_number < 1:
            raise ValueError("branch cleanup issue and pull numbers must be positive")
        if not _is_lower_hex(head_sha, 40) or not _is_lower_hex(plan_digest, 64):
            raise ValueError("branch cleanup SHA or plan digest is invalid")
        if len(branch) > 255:
            raise ValueError("branch cleanup branch name is too long")
        if stage not in {"applying", "completed"}:
            raise ValueError("branch cleanup stage is unsupported")
        completed = {
            "deleted",
            "already_absent",
            "reconciled_deleted",
            "blocked",
            "failed",
        }
        if (stage == "applying" and outcome != "pending") or (
            stage == "completed" and outcome not in completed
        ):
            raise ValueError("branch cleanup stage and outcome do not match")
        normalized_reasons = tuple(str(value)[:200] for value in reasons[:16])
        if any(not value for value in normalized_reasons):
            raise ValueError("branch cleanup reasons must not be empty")
        if set(payload) != {"public_write", "reconciliation", "observed_by"}:
            raise ValueError("branch cleanup payload contains unsupported fields")
        if (
            not isinstance(payload["public_write"], bool)
            or not isinstance(payload["reconciliation"], str)
            or not isinstance(payload["observed_by"], str)
            or not payload["observed_by"].strip()
            or len(payload["observed_by"]) > 128
        ):
            raise TypeError("branch cleanup payload values must be bounded scalars")
        encoded_payload = _canonical_json(payload)
        if len(encoded_payload.encode()) > 2_048:
            raise ValueError("branch cleanup payload exceeds 2048 bytes")
        if lease.scope != f"issue:{repository}#{issue_number}":
            raise _store_mod().StoreError(
                "branch cleanup lease does not match its Issue"
            )

        record_id = _store_mod().uuid.uuid4().hex
        now = _store_mod().utc_now()
        with self._connection() as connection:
            self._begin_immediate(connection)
            self._assert_run_lease_row(connection, lease)
            run = connection.execute(
                "SELECT repository, issue_number FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            if run is None or (
                str(run["repository"]) != repository
                or int(run["issue_number"]) != issue_number
            ):
                raise _store_mod().StoreError(
                    "branch cleanup attempt does not match its run"
                )
            merged = connection.execute(
                """
                SELECT 1 FROM merge_executions
                WHERE run_id=? AND repository=? AND pull_number=?
                  AND head_sha=? AND stage='completed'
                  AND outcome IN ('merged', 'already_merged')
                LIMIT 1
                """,
                (run_id, repository, pull_number, head_sha),
            ).fetchone()
            if merged is None:
                raise _store_mod().StoreError(
                    "branch cleanup lacks an exact successful merge audit"
                )
            previous = connection.execute(
                """
                SELECT run_id, repository, issue_number, pull_number, actor,
                       branch, head_sha, plan_digest, stage
                FROM branch_cleanup_attempts WHERE attempt_id=? LIMIT 1
                """,
                (attempt_id,),
            ).fetchone()
            identity = {
                "run_id": run_id,
                "repository": repository,
                "issue_number": issue_number,
                "pull_number": pull_number,
                "actor": actor,
                "branch": branch,
                "head_sha": head_sha,
                "plan_digest": plan_digest,
            }
            if previous is not None and any(
                previous[key] != value for key, value in identity.items()
            ):
                raise _store_mod().StoreError("branch cleanup attempt identity changed")
            if stage == "applying" and previous is not None:
                raise _store_mod().StoreError(
                    "branch cleanup attempt is already terminal"
                )
            if (
                stage == "completed"
                and outcome
                in {
                    "deleted",
                    "reconciled_deleted",
                }
                and (previous is None or str(previous["stage"]) != "applying")
            ):
                raise _store_mod().StoreError(
                    "branch cleanup deletion outcome lacks an applying intent"
                )
            try:
                connection.execute(
                    """
                    INSERT INTO branch_cleanup_attempts(
                        id, attempt_id, run_id, repository, issue_number,
                        pull_number, actor, branch, head_sha, plan_digest,
                        stage, outcome, reasons, lease_owner, lease_generation,
                        payload, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record_id,
                        attempt_id,
                        run_id,
                        repository,
                        issue_number,
                        pull_number,
                        actor,
                        branch,
                        head_sha,
                        plan_digest,
                        stage,
                        outcome,
                        _canonical_json(normalized_reasons),
                        lease.owner,
                        lease.generation,
                        encoded_payload,
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise _store_mod().StoreError(
                    "branch cleanup attempt already contains this stage"
                ) from exc
        return {
            "id": record_id,
            "attempt_id": attempt_id,
            "stage": stage,
            "outcome": outcome,
            "created_at": now,
        }

    @staticmethod
    def _branch_cleanup_attempt(row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        value["reasons"] = json.loads(str(value["reasons"]))
        value["payload"] = json.loads(str(value["payload"]))
        return value

    def incomplete_branch_cleanup_attempts(
        self, repository: str, *, limit: int = 500
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT applying.* FROM branch_cleanup_attempts applying
                WHERE applying.repository=? AND applying.stage='applying'
                  AND NOT EXISTS (
                      SELECT 1 FROM branch_cleanup_attempts completed
                      WHERE completed.attempt_id=applying.attempt_id
                        AND completed.stage='completed'
                  )
                ORDER BY applying.sequence LIMIT ?
                """,
                (repository.casefold(), limit),
            ).fetchall()
        return [self._branch_cleanup_attempt(row) for row in rows]

    def branch_cleanup_attempts(
        self, run_id: str, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 500)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM branch_cleanup_attempts
                WHERE run_id=? ORDER BY sequence LIMIT ?
                """,
                (run_id, limit),
            ).fetchall()
        return [self._branch_cleanup_attempt(row) for row in rows]

    def append_merge_execution(
        self,
        *,
        attempt_id: str,
        run_id: str,
        decision_id: str,
        repository: str,
        pull_number: int,
        actor: str,
        merge_method: str,
        stage: str,
        outcome: str,
        reason: str,
        decision_digest: str,
        head_sha: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Append one intent or result record for a merge execution attempt."""
        if not attempt_id or not run_id or not decision_id:
            raise ValueError("merge execution identities must not be empty")
        repository = repository.casefold()
        actor = actor.strip()
        if not repository or not actor or not decision_digest or not head_sha:
            raise ValueError("merge execution audit fields must not be empty")
        if pull_number < 1:
            raise ValueError("pull_number must be positive")
        if stage not in {"applying", "completed"}:
            raise ValueError(f"unsupported merge execution stage: {stage!r}")
        if outcome not in {"pending", "merged", "already_merged", "blocked", "failed"}:
            raise ValueError(f"unsupported merge execution outcome: {outcome!r}")
        if (stage == "applying") != (outcome == "pending"):
            raise ValueError("merge execution stage and outcome do not match")
        if merge_method not in {"merge", "squash", "rebase"}:
            raise ValueError(f"unsupported merge method: {merge_method!r}")
        if not isinstance(payload, dict):
            raise TypeError("merge execution payload must be an object")
        record_id = _store_mod().uuid.uuid4().hex
        now = _store_mod().utc_now()
        with self._connection() as connection:
            run = connection.execute(
                "SELECT repository FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            decision = connection.execute(
                """
                SELECT repository, pull_number, decision_digest, head_sha
                FROM merge_decisions WHERE id=?
                """,
                (decision_id,),
            ).fetchone()
            if run is None or decision is None:
                raise _store_mod().StoreError(
                    "merge execution references missing audit material"
                )
            expected = {
                "repository": repository,
                "pull_number": pull_number,
                "decision_digest": decision_digest,
                "head_sha": head_sha,
            }
            if str(run["repository"]) != repository or any(
                decision[key] != value for key, value in expected.items()
            ):
                raise _store_mod().StoreError(
                    "merge execution does not match its run and decision"
                )
            previous = connection.execute(
                """
                SELECT run_id, decision_id, repository, pull_number, actor,
                       merge_method, decision_digest, head_sha
                FROM merge_executions WHERE attempt_id=? LIMIT 1
                """,
                (attempt_id,),
            ).fetchone()
            identity = {
                "run_id": run_id,
                "decision_id": decision_id,
                "repository": repository,
                "pull_number": pull_number,
                "actor": actor,
                "merge_method": merge_method,
                "decision_digest": decision_digest,
                "head_sha": head_sha,
            }
            if previous is not None and any(
                previous[key] != value for key, value in identity.items()
            ):
                raise _store_mod().StoreError(
                    "merge execution attempt identity changed"
                )
            try:
                connection.execute(
                    """
                    INSERT INTO merge_executions(
                        id, attempt_id, run_id, decision_id, repository,
                        pull_number, actor, merge_method, stage, outcome,
                        reason, decision_digest, head_sha, payload, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record_id,
                        attempt_id,
                        run_id,
                        decision_id,
                        repository,
                        pull_number,
                        actor,
                        merge_method,
                        stage,
                        outcome,
                        str(reason)[:2_000],
                        decision_digest,
                        head_sha,
                        _canonical_json(payload),
                        now,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise _store_mod().StoreError(
                    "merge execution attempt already contains this stage"
                ) from exc
        return {
            "id": record_id,
            "attempt_id": attempt_id,
            "stage": stage,
            "outcome": outcome,
            "created_at": now,
        }

    def merge_executions(
        self, repository: str, pull_number: int, *, limit: int = 30
    ) -> list[dict[str, Any]]:
        limit = min(max(limit, 1), 100)
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM merge_executions
                WHERE repository=? AND pull_number=?
                ORDER BY created_at DESC LIMIT ?
                """,
                (repository.casefold(), pull_number, limit),
            ).fetchall()
        result = []
        for row in rows:
            value = dict(row)
            value["payload"] = json.loads(str(value["payload"]))
            result.append(value)
        return result

    def latest_merge_outcomes(self, repository: str) -> dict[int, str]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                WITH ranked AS (
                    SELECT pull_number, outcome,
                           ROW_NUMBER() OVER (
                               PARTITION BY repository, pull_number
                               ORDER BY created_at DESC, rowid DESC
                           ) AS outcome_rank
                    FROM merge_executions
                    WHERE repository=? AND stage='completed'
                )
                SELECT pull_number, outcome FROM ranked WHERE outcome_rank=1
                """,
                (repository.casefold(),),
            ).fetchall()
        return {int(row["pull_number"]): str(row["outcome"]) for row in rows}

    def record_submission(
        self, repository: str, issue_number: int, pr_url: str
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT OR REPLACE INTO submissions(
                    repository, issue_number, pr_url, created_at
                ) VALUES (?, ?, ?, ?)
                """,
                (repository.lower(), issue_number, pr_url, _store_mod().utc_now()),
            )

    def recent_submission_count(self, *, hours: int = 24) -> int:
        cutoff = (datetime.now(UTC) - timedelta(hours=hours)).isoformat()
        with self._connection() as connection:
            row = connection.execute(
                "SELECT COUNT(*) AS count FROM submissions WHERE created_at>=?",
                (cutoff,),
            ).fetchone()
        return int(row["count"])
