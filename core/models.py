"""JSON records shared by the meeting controller and its callers."""

from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
import re
from uuid import uuid4

from .deliberation import ensure_deliberation_defaults, make_empty_deliberation_state


AGENTS = ("neon", "codex")
ROOM_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$")
DEFAULT_ROOM_BUDGET = {
    "max_auto_steps_per_turn": 4,
    "max_high_effort_per_turn": 2,
    "max_total_auto_calls": 20,
}
DEFAULT_ROOM_BUDGET_USAGE = {
    "auto_steps_used": 0,
    "high_effort_used": 0,
    "total_auto_calls": 0,
}
INITIAL_ROOMS = (
    (
        "room-a", "案件A",
        "同じ会議画面でNEONと2往復し、回答後にCodexが自動で異議確認する最小デモを検証する",
        ("追加の従量課金なし", "GUI自動操作・非公式フック禁止", "採択はOwnerのみ", "AI同士の無制限自動反論禁止"),
    ),
    (
        "room-b", "案件B",
        "並行案件の検討（案件Aと下書き・宛先・結果を混線させない）",
        ("案件Aと完全分離", "宛先と所属を送信時に固定"),
    ),
)


class ConnectionState(StrEnum):
    DISCONNECTED = "disconnected"
    IDLE = "idle"
    RUNNING = "running"
    STOPPED = "stopped"
    ERROR = "error"


class ExecutionState(StrEnum):
    """Controller-owned execution/delivery facts, strictly separate from AI stance."""

    NOT_SCHEDULED = "not_scheduled"
    QUEUED = "queued"
    DISPATCHING = "dispatching"
    RUNNING = "running"
    DELIVERY_UNKNOWN = "delivery_unknown"
    COMPLETED = "completed"
    CANCELLED = "cancelled"
    FAILED = "failed"
    QUARANTINED_AFTER_RESTART = "quarantined_after_restart"
    STALE_ISOLATED = "stale_isolated"


class ReviewStatus(StrEnum):
    UNREVIEWED = "unreviewed"
    QUEUED = "queued"
    REVIEWING = "reviewing"
    REVIEWED_NO_OBJECTION = "reviewed_no_objection"
    WATCH_SILENT = "watch_silent"
    OBJECTION_RAISED = "objection_raised"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    FAILED = "failed"
    CANCELLED = "cancelled"


RESULT_STATUSES = {
    ReviewStatus.REVIEWED_NO_OBJECTION, ReviewStatus.WATCH_SILENT,
    ReviewStatus.OBJECTION_RAISED, ReviewStatus.INSUFFICIENT_EVIDENCE,
    ReviewStatus.FAILED,
}


def timestamp() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


def new_id() -> str:
    return uuid4().hex


@dataclass(kw_only=True)
class VersionedRecord:
    room_id: str
    context_revision: int
    board_revision: int

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(kw_only=True)
class ContextSnapshot(VersionedRecord):
    up_to_draft_seq: int
    memo_ids: list[str]
    combined_text: str
    goal: str
    constraints: list[str]
    target: str
    committed_at: str = field(default_factory=timestamp)


@dataclass(kw_only=True)
class DispatchJob(VersionedRecord):
    kind: str
    target: str
    is_simulated: bool
    room_epoch: int = 0
    input_cutoff_seq: int = 0
    dispatch_id: str = field(default_factory=new_id)
    attempt_id: str | None = None
    created_at: str = field(default_factory=timestamp)
    dispatch_intent_persisted_at: str | None = None
    status: str = "queued"
    execution_state: str = ExecutionState.QUEUED
    stop_requested: bool = False
    cancel_tombstone: bool = False
    had_delivery_unknown: bool = False
    host_accepted_at: str | None = None
    model_started_at: str | None = None
    delivered_trigger_ids: list[str] = field(default_factory=list)
    delivered_triggers: list[dict] = field(default_factory=list)
    delivered_deliberation_context: dict | None = None
    input_event_id: str | None = None
    submitted_actor: str = "owner"
    metadata: dict = field(default_factory=dict)


@dataclass(kw_only=True)
class Artifact(VersionedRecord):
    dispatch_id: str
    speaker: str
    content: str
    is_simulated: bool
    arrived_after_stop: bool
    usage_observable: dict | None
    room_epoch: int = 0
    input_cutoff_seq: int = 0
    accepted_into_current_view: bool = True
    isolation_reasons: list[str] = field(default_factory=list)
    artifact_id: str = field(default_factory=new_id)
    created_at: str = field(default_factory=timestamp)
    status: str = "completed"


@dataclass(kw_only=True)
class ReviewRecord(VersionedRecord):
    lead_artifact_id: str
    reviewer_id: str
    policy_version: str
    dedupe_key: str
    is_simulated: bool
    room_epoch: int = 0
    input_cutoff_seq: int = 0
    request_id: str = field(default_factory=new_id)
    attempt_id: str | None = None
    reserved_effort: str | None = None
    reserved_is_high_effort: bool = False
    claimed_brake_generation: int = 0
    cancelled_by_silence_brake: bool = False
    status: str = ReviewStatus.QUEUED
    execution_state: str = ExecutionState.QUEUED
    created_at: str = field(default_factory=timestamp)
    started_at: str | None = None
    completed_at: str | None = None
    deadline_at: str | None = None
    stop_requested: bool = False
    cancel_tombstone: bool = False
    had_delivery_unknown: bool = False
    arrived_after_stop: bool = False
    accepted_into_current_view: bool = True
    isolation_reasons: list[str] = field(default_factory=list)
    summary: str = ""
    rationale: str = ""
    target_claim: str = ""
    evidence: list[str] = field(default_factory=list)
    assumptions: list[str] = field(default_factory=list)
    scene_snapshot: dict | None = None
    usage_observable: dict | None = None


@dataclass(kw_only=True)
class JoinRequest:
    """Persistent NEON join (`new-conversation`) attempt tracked in the single JSON store (Round4 P1-6)."""

    room_id: str
    room_epoch: int
    session_generation: int
    model: str
    room_name: str
    title: str
    join_request_id: str = field(default_factory=lambda: f"join-{uuid4().hex[:10]}")
    attempt_id: str | None = None
    status: str = "queued"
    execution_state: str = ExecutionState.QUEUED
    stop_requested: bool = False
    cancel_tombstone: bool = False
    had_delivery_unknown: bool = False
    created_at: str = field(default_factory=timestamp)
    dispatch_intent_persisted_at: str | None = None
    launch_authorized_at: str | None = None
    completed_at: str | None = None
    expires_at_utc: str | None = None
    conversation_id: str | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)


def make_empty_external_session(lane: str) -> dict:
    """Single-store external session slot bound to a room lane (Round4 single-store consolidation)."""
    return {
        "lane": lane,
        "session_id": None,
        "bound_epoch": 0,
        "bound_generation": 0,
        "bound_context_revision": 0,
        "bound_attempt_id": None,
        "tainted": False,
        "tainted_reason": None,
        "tainted_at": None,
        "retired_ids": [],
        "origin_verified": True,
        "updated_at": None,
    }


def version_of(record: dict) -> dict:
    return {key: record[key] for key in ("room_id", "context_revision", "board_revision")}


def with_staleness(record: dict, room: dict) -> dict:
    stale = (record["context_revision"] != room["active_context_revision"]
             or record["board_revision"] != room["board_revision"])
    return dict(record, is_stale=stale)


def make_room_bundle(
    *,
    room_id: str,
    name: str,
    order_index: int,
    goal: str,
    constraints: list[str] | tuple[str, ...],
    max_auto_reviews: int,
    experiment_mode: bool = False,
) -> dict:
    budget = dict(DEFAULT_ROOM_BUDGET)
    budget["max_total_auto_calls"] = max_auto_reviews
    budget["budget_migration_version"] = 2
    budget["explicitly_configured"] = False
    return {
        "room": {
            "room_id": room_id,
            "name": name,
            "order_index": order_index,
            "goal": goal,
            "constraints": list(constraints),
            "active_context_revision": 0,
            "board_revision": 0,
            "last_delivered_draft_seq": 0,
            "room_epoch": 0,
            "experiment_mode": bool(experiment_mode),
            "archived": False,
            "room_budget": budget,
            "room_budget_usage": dict(DEFAULT_ROOM_BUDGET_USAGE),
            "delivery_unknown_lanes": {},
            "session_generation": dict.fromkeys(AGENTS, 0),
            "external_sessions": {agent: make_empty_external_session(agent) for agent in AGENTS},
            "ui_disconnected_hold": False,
            "ui_hold_reason": None,
            "stopped": False,
            "quota_halted": False,
            "halt_reason": None,
            "auto_review_count": 0,
            "max_auto_reviews": max_auto_reviews,
            "connection_state": dict.fromkeys(AGENTS, ConnectionState.DISCONNECTED),
        },
        "memos": [],
        "snapshots": [],
        "audit_events": [],
        "board": {"room_id": room_id, "board_revision": 0, "items": [], "adoption_records": []},
        "deliberation": make_empty_deliberation_state(),
    }


def ensure_state_defaults(state: dict) -> dict:
    """Safely populate Stage A safety fields on legacy JSON states without destroying data.

    Budget migration contract (P2-1 / Round2 P2-6):
      - Legacy `max_auto_reviews` and `auto_review_count` represent the historical total
        automated review cap and consumption for the room.
      - When migrating a legacy room lacking `room_budget` / `room_budget_usage`, inherit
        `max_total_auto_calls = max_auto_reviews` and `total_auto_calls = auto_review_count`.
      - When migrating a room written by an earlier buggy Stage A build (`budget_migration_version < 2`
        and not `explicitly_configured`), reconcile overwritten default cap (20) / under-counted usage (0)
        against `max_auto_reviews` and `auto_review_count` while leaving explicitly configured rooms intact.
    """
    for bundle in state.get("rooms", {}).values():
        room = bundle["room"]
        room.setdefault("room_epoch", 0)
        room.setdefault("experiment_mode", False)
        room.setdefault("archived", False)
        legacy_max = int(room.get("max_auto_reviews", DEFAULT_ROOM_BUDGET["max_total_auto_calls"]))
        legacy_used = int(room.get("auto_review_count", 0))
        if not isinstance(room.get("room_budget"), dict):
            budget = dict(DEFAULT_ROOM_BUDGET)
            budget["max_total_auto_calls"] = legacy_max
            budget["budget_migration_version"] = 2
            budget["explicitly_configured"] = False
            room["room_budget"] = budget
        else:
            budget = room["room_budget"]
            budget.setdefault("max_auto_steps_per_turn", DEFAULT_ROOM_BUDGET["max_auto_steps_per_turn"])
            budget.setdefault("max_high_effort_per_turn", DEFAULT_ROOM_BUDGET["max_high_effort_per_turn"])
            budget.setdefault("max_total_auto_calls", legacy_max)
            budget.setdefault("explicitly_configured", False)
        if not isinstance(room.get("room_budget_usage"), dict):
            usage = dict(DEFAULT_ROOM_BUDGET_USAGE)
            usage["total_auto_calls"] = legacy_used
            room["room_budget_usage"] = usage
        else:
            usage = room["room_budget_usage"]
            usage.setdefault("auto_steps_used", 0)
            usage.setdefault("high_effort_used", 0)
            usage.setdefault("total_auto_calls", legacy_used)

        # Round2 P2-6 / Round4 P2-6: Reconcile v1 migration bug (20/0 overwrite) ONLY in the stricter
        # (tightening) direction for unversioned, non-explicitly-configured rooms. NEVER auto-expand a cap!
        if int(budget.get("budget_migration_version", 1)) < 2:
            if not budget.get("explicitly_configured"):
                reconciled = False
                cap_not_expanded = False
                current_cap = int(budget.get("max_total_auto_calls", legacy_max))
                if (
                    current_cap == DEFAULT_ROOM_BUDGET["max_total_auto_calls"]
                    and legacy_max < current_cap
                ):
                    budget["max_total_auto_calls"] = legacy_max
                    reconciled = True
                elif legacy_max > current_cap:
                    # Do NOT auto-expand an existing lower cap; flag for inspection only.
                    cap_not_expanded = True
                if int(usage.get("total_auto_calls", 0)) < legacy_used:
                    usage["total_auto_calls"] = legacy_used
                    reconciled = True
                if cap_not_expanded:
                    budget["budget_migration_note"] = "unverified_legacy_cap_not_expanded"
                elif reconciled:
                    budget["budget_migration_note"] = "reconciled_from_legacy_counts"
                elif current_cap == DEFAULT_ROOM_BUDGET["max_total_auto_calls"] and legacy_max == current_cap:
                    budget.setdefault("budget_migration_note", "unverified_legacy_default_cap_preserved")
            budget["budget_migration_version"] = 2

        room.setdefault("delivery_unknown_lanes", {})
        gen = room.setdefault("session_generation", dict.fromkeys(AGENTS, 0))
        if not isinstance(gen, dict):
            gen = dict.fromkeys(AGENTS, 0)
            room["session_generation"] = gen
        for agent_id in AGENTS:
            gen.setdefault(agent_id, 0)
        ext_sessions = room.get("external_sessions")
        if not isinstance(ext_sessions, dict):
            ext_sessions = {}
            room["external_sessions"] = ext_sessions
        for agent_id in AGENTS:
            slot = ext_sessions.get(agent_id)
            if not isinstance(slot, dict):
                ext_sessions[agent_id] = make_empty_external_session(agent_id)
            else:
                defaults = make_empty_external_session(agent_id)
                for k, v in defaults.items():
                    slot.setdefault(k, v if not isinstance(v, list) else list(v))
                if not isinstance(slot.get("retired_ids"), list):
                    slot["retired_ids"] = []
        room.setdefault("ui_disconnected_hold", False)
        room.setdefault("ui_hold_reason", None)
        ensure_deliberation_defaults(bundle)

    join_requests = state.setdefault("join_requests", {})
    if not isinstance(join_requests, dict):
        join_requests = {}
        state["join_requests"] = join_requests
    for jreq in join_requests.values():
        if not isinstance(jreq, dict):
            continue
        jreq.setdefault("room_epoch", 0)
        jreq.setdefault("session_generation", 0)
        jreq.setdefault("attempt_id", None)
        jreq.setdefault("status", "queued")
        jreq.setdefault("execution_state", ExecutionState.QUEUED)
        jreq.setdefault("stop_requested", False)
        jreq.setdefault("cancel_tombstone", bool(jreq.get("stop_requested", False)))
        jreq.setdefault("had_delivery_unknown", jreq.get("status") == "delivery_unknown")
        jreq.setdefault("dispatch_intent_persisted_at", None)
        jreq.setdefault("launch_authorized_at", None)
        jreq.setdefault("completed_at", None)
        jreq.setdefault("expires_at_utc", None)
        jreq.setdefault("conversation_id", None)
        jreq.setdefault("error", None)

    dispatches = state.get("dispatches", {})
    for job in dispatches.values():
        job.setdefault("room_epoch", 0)
        job.setdefault("input_cutoff_seq", int(job.get("context_revision", 0)))
        job.setdefault("attempt_id", None)
        job.setdefault("dispatch_intent_persisted_at", None)
        job.setdefault("cancel_tombstone", bool(job.get("stop_requested", False)))
        inferred_unknown = (
            job.get("status") == "delivery_unknown"
            or job.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
            or bool(job.get("delivery_unknown_resolved_by"))
            or job.get("quarantined_previous_status") in ("delivery_unknown", "dispatching")
        )
        job.setdefault("had_delivery_unknown", inferred_unknown)
        if inferred_unknown and not job["had_delivery_unknown"]:
            job["had_delivery_unknown"] = True
        if "execution_state" not in job:
            status = job.get("status", "queued")
            if status == "stopped_before_start":
                job["execution_state"] = ExecutionState.CANCELLED
            elif status in (
                ExecutionState.QUEUED, ExecutionState.DISPATCHING, ExecutionState.RUNNING,
                ExecutionState.DELIVERY_UNKNOWN, ExecutionState.COMPLETED, ExecutionState.FAILED,
                ExecutionState.QUARANTINED_AFTER_RESTART,
            ):
                job["execution_state"] = status
            else:
                job["execution_state"] = ExecutionState.QUEUED

    artifacts = state.get("artifacts", {})
    for artifact in artifacts.values():
        artifact.setdefault("room_epoch", 0)
        artifact.setdefault("input_cutoff_seq", int(artifact.get("context_revision", 0)))
        artifact.setdefault("accepted_into_current_view", not bool(artifact.get("arrived_after_stop", False)))
        artifact.setdefault("isolation_reasons", [])
        # Round2 P1-2: Reconcile migrated artifacts against their source dispatch's delivery_unknown / isolation history.
        src_job = dispatches.get(artifact.get("dispatch_id", ""))
        if isinstance(src_job, dict):
            reasons = list(artifact.get("isolation_reasons") or [])
            if src_job.get("had_delivery_unknown"):
                artifact["accepted_into_current_view"] = False
                if "delivery_unknown_origin" not in reasons:
                    reasons.append("delivery_unknown_origin")
                artifact["isolation_reasons"] = reasons
            elif artifact.get("accepted_into_current_view") is True and (
                src_job.get("stop_requested")
                or src_job.get("cancel_tombstone")
                or src_job.get("status") in ("stopped_before_start", "quarantined_after_restart", "delivery_unknown")
                or src_job.get("execution_state") in (
                    ExecutionState.DELIVERY_UNKNOWN,
                    ExecutionState.QUARANTINED_AFTER_RESTART,
                    ExecutionState.STALE_ISOLATED,
                )
            ):
                artifact["accepted_into_current_view"] = False
                if "migrated_from_isolated_dispatch" not in reasons:
                    reasons.append("migrated_from_isolated_dispatch")
                artifact["isolation_reasons"] = reasons

    for review in state.get("reviews", {}).values():
        review.setdefault("room_epoch", 0)
        review.setdefault("input_cutoff_seq", int(review.get("context_revision", 0)))
        review.setdefault("attempt_id", None)
        review.setdefault("reserved_effort", None)
        review.setdefault("reserved_is_high_effort", False)
        review.setdefault("cancel_tombstone", bool(review.get("stop_requested", False)))
        inferred_rev_unknown = (
            review.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
            or bool(review.get("delivery_unknown_resolved_by"))
        )
        review.setdefault("had_delivery_unknown", inferred_rev_unknown)
        if inferred_rev_unknown and not review["had_delivery_unknown"]:
            review["had_delivery_unknown"] = True
        review.setdefault("accepted_into_current_view", not bool(review.get("arrived_after_stop", False)))
        review.setdefault("isolation_reasons", [])
        if "execution_state" not in review:
            status = review.get("status", ReviewStatus.QUEUED)
            if status == ReviewStatus.QUEUED:
                review["execution_state"] = ExecutionState.QUEUED
            elif status == ReviewStatus.REVIEWING:
                review["execution_state"] = ExecutionState.RUNNING
            elif status == ReviewStatus.CANCELLED:
                review["execution_state"] = ExecutionState.CANCELLED
            elif status == ReviewStatus.FAILED:
                review["execution_state"] = ExecutionState.FAILED
            else:
                review["execution_state"] = ExecutionState.COMPLETED
        src_art = artifacts.get(review.get("lead_artifact_id", ""))
        if isinstance(src_art, dict) and src_art.get("accepted_into_current_view") is False:
            if review.get("accepted_into_current_view") is not False:
                reasons = list(review.get("isolation_reasons") or [])
                if "unaccepted_source_artifact" not in reasons:
                    reasons.append("unaccepted_source_artifact")
                review["accepted_into_current_view"] = False
                review["isolation_reasons"] = reasons
    return state


def initial_state(max_auto_reviews: int) -> dict:
    rooms = {}
    for index, (room_id, name, goal, constraints) in enumerate(INITIAL_ROOMS):
        rooms[room_id] = make_room_bundle(
            room_id=room_id,
            name=name,
            order_index=index,
            goal=goal,
            constraints=constraints,
            max_auto_reviews=max_auto_reviews,
            experiment_mode=False,
        )
    return {"rooms": rooms, "dispatches": {}, "artifacts": {}, "reviews": {}, "join_requests": {}}
