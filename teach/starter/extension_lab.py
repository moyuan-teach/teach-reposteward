#!/usr/bin/env python3
"""Starter scaffold for RepoSteward control-plane extension contracts.

Complete the TODOs below while reading Chapters 1-8, then run `python starter/verify.py` from the project root.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

EXPECTED_COMMIT = "a5b80fb1d05802f227761d9b2ba78fb875159911"

EXPECTED_MCP_TOOLS: Tuple[str, ...] = (
    "operation",
    "understanding",
    "project",
    "context",
    "evidence",
    "checkpoint",
    "verification",
)


def canonical_digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class ContextBudgetOverflowError(RuntimeError):
    """Raised when required Context Pack materials alone exceed the token budget."""


@dataclass(frozen=True)
class ContextItem:
    item_id: str
    kind: str
    content: str
    required: bool
    source_path: str = ""

    @property
    def estimated_tokens(self) -> int:
        return max(1, (len(self.content.encode("utf-8")) + 3) // 4)


def assemble_context_pack(
    items: Sequence[ContextItem],
    *,
    token_budget: int,
) -> Dict[str, Any]:
    """Ch2 TODO:
    1. Validate token_budget is int >= 16.
    2. Sum required items' estimated_tokens; raise ContextBudgetOverflowError if > token_budget.
    3. Include optional items greedily while used + cost <= token_budget; record omitted items
       in `retrieval_clues` with reason='budget_exhausted'.
    4. Return dict with token_budget, tokens_used, included_count, omitted_count, items,
       retrieval_clues, and canonical_digest(included) as pack_digest.
    """
    raise NotImplementedError("Complete assemble_context_pack for Chapter 2")


class OptimisticConflictError(RuntimeError):
    """Raised when expected_revision or expected_snapshot mismatches authoritative task state."""


@dataclass
class TaskLedgerState:
    run_id: str
    revision: int
    snapshot_digest: str
    checkpoints: List[Dict[str, Any]] = field(default_factory=list)
    idempotency_index: Dict[str, Tuple[str, Dict[str, Any]]] = field(default_factory=dict)

    def save_checkpoint(
        self,
        *,
        expected_revision: int,
        expected_snapshot: str,
        idempotency_key: str,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Ch3 TODO:
        1. Compute canonical_digest of (expected_revision, expected_snapshot, payload).
        2. If idempotency_key was seen: replay cached record with replayed=True if digest matches,
           else raise OptimisticConflictError.
        3. Enforce expected_revision == self.revision and expected_snapshot == self.snapshot_digest.
        4. Require non-empty payload['next_action']; bump self.revision and record checkpoint
           with verified=False, grants_publication_authority=False, replayed=False.
        """
        raise NotImplementedError("Complete save_checkpoint for Chapter 3")


@dataclass(frozen=True)
class VerificationEvidence:
    evidence_id: str
    source_snapshot_digest: str
    profile_name: str
    profile_digest: str
    status: str

    def evaluate_applicability(
        self,
        *,
        current_snapshot_digest: str,
        current_profile_digest: str,
    ) -> Dict[str, Any]:
        """Ch4 TODO:
        Return applicable/freshness/allows_merge dict:
        - source_snapshot_digest mismatch -> freshness='stale_source_changed', applicable=False, allows_merge=False
        - profile_digest mismatch -> freshness='stale_profile_changed', applicable=False, allows_merge=False
        - status != 'passed' -> freshness='fresh', applicable=True, allows_merge=False
        - otherwise -> freshness='fresh', applicable=True, allows_merge=True
        """
        raise NotImplementedError("Complete evaluate_applicability for Chapter 4")


def evaluate_delivery_gate(
    *,
    has_prepared_patch: bool,
    agent_claimed_done: bool,
    evidence: Optional[VerificationEvidence],
    current_snapshot_digest: str,
    current_profile_digest: str,
    owner_reviewed: bool,
    pr_published: bool,
) -> Dict[str, Any]:
    """Ch6 TODO:
    Never trust agent_claimed_done alone!
    - verified_fresh requires non-null evidence whose evaluate_applicability()['allows_merge'] is True.
    - can_publish_pr = has_prepared_patch and verified_fresh.
    - can_merge = can_publish_pr and pr_published and owner_reviewed.
    - Populate explicit blockers list for any missing gate condition.
    """
    raise NotImplementedError("Complete evaluate_delivery_gate for Chapter 6")
