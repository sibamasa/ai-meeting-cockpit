"""Local meeting state transitions. No method invokes an AI or a transport.

Architecture (Dual-Layer Separation — Spec §3.0):
  - Outer Hard Locks: immutable safety guarantees enforced atomically inside the
    single JSON store (`cockpit_state.json`) — stop/epoch isolation, pre-dispatch
    budget reservation, persistent delivery_unknown lane locks, UI disconnect hold,
    adoption protection, cross-room isolation, and atomic session integrity.
  - Inner Variable Valve (`ContextValve`): replaceable context selection and
    recallable-fragment surface for collaborative thinking. Preserves warm
    external sessions across normal turns and clean pauses/resumes; only taints
    and rotates sessions on real transport/delivery uncertainty.
"""

import copy
from datetime import UTC, datetime, timedelta
import inspect
import json
from pathlib import Path
from uuid import uuid4

from .deliberation import (
    ALLOWED_OWNER_SIGNALS,
    ALLOWED_REALITY_KINDS,
    DELIVERED_EXCERPT_LIMIT,
    DELIVERED_OBJECTION_LIMIT,
    DELIVERED_SIGNAL_LIMIT,
    MAX_REALITY_EXCERPT_BYTES,
    MAX_REALITY_METADATA_BYTES,
    MAX_REALITY_TITLE_CHARS,
    MAX_SIGNAL_NOTE_CHARS,
    MAX_SILENCE_REASON_CHARS,
    MAX_SOURCE_REF_CHARS,
    DeterministicMetaObserver,
    InfoLayer,
    MetaObserverProtocol,
    NonverbalStance,
    OwnerSignalKind,
    ReflexKind,
    SilencePhase,
    TimelineEventType,
    _fragment_mode_metrics,
    append_timeline_event,
    build_delivered_triggers_from_scoped,
    build_handoff_anchor,
    compute_decayed_activation,
    compute_sha256,
    ensure_deliberation_defaults,
    event_in_scope,
    find_latest_trigger_event,
    fragment_in_scope,
    make_self_report_optional,
    normalize_iso_utc,
    observe_ai_turn_reflex,
    parse_iso_utc,
    resolve_effective_simulation_mode,
    sanitize_prior_scene_snapshot,
)
from .models import (
    AGENTS, RESULT_STATUSES, ROOM_ID_RE, Artifact, ConnectionState, ContextSnapshot, DispatchJob,
    ExecutionState, JoinRequest, ReviewRecord, ReviewStatus, ensure_state_defaults, initial_state,
    make_empty_external_session, make_room_bundle, new_id, timestamp, version_of, with_staleness,
)
from .store import JsonStore


HARD_SESSION_TAINT_REASONS = frozenset({
    "room_stopped",
    "quota_halted",
    "epoch_mismatch",
    "stop_requested",
    "cancel_tombstone",
    "delivery_unknown_origin",
})


def _parse_iso_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _records(state: dict, collection: str, room_id: str):
    return (item for item in state[collection].values() if item["room_id"] == room_id)


def _audit(bundle: dict, event_type: str, payload: dict) -> dict:
    event = {"event_id": new_id(), "room_id": bundle["room"]["room_id"],
             "event_type": event_type, "timestamp": timestamp(), "payload": payload}
    bundle["audit_events"].append(event)
    return event


def _add_memo(bundle: dict, text: str) -> dict:
    if not text.strip():
        raise ValueError("empty memo")
    memos = bundle["memos"]
    memo = {"memo_id": new_id(), "room_id": bundle["room"]["room_id"],
            "draft_seq": len(memos) + 1, "text": text, "created_at": timestamp(),
            "committed_in_revision": None}
    memos.append(memo)
    return memo


def _cancel_queued_reviews(state: dict, room_id: str, *, tombstone: bool = False) -> None:
    for review in _records(state, "reviews", room_id):
        if review["status"] == ReviewStatus.QUEUED:
            review["status"] = ReviewStatus.CANCELLED
            review["execution_state"] = ExecutionState.CANCELLED
            if tombstone:
                review["cancel_tombstone"] = True


def _isolate_stale_queued_direct_dispatches(state: dict, room_id: str) -> list[str]:
    """Terminate queued direct Codex dispatches superseded by a newer context/board revision (Round4 P1-9)."""
    bundle = state["rooms"][room_id]
    room = bundle["room"]
    isolated: list[str] = []
    for job in _records(state, "dispatches", room_id):
        if (
            job["status"] == "queued"
            and job["kind"] == "direct_codex"
            and (
                with_staleness(job, room)["is_stale"]
                or int(job.get("room_epoch", 0)) != int(room["room_epoch"])
                or job.get("cancel_tombstone")
                or job.get("had_delivery_unknown")
            )
        ):
            job.update(
                status="cancelled",
                execution_state=ExecutionState.STALE_ISOLATED,
                cancel_tombstone=True,
                completed_at=timestamp(),
            )
            isolated.append(job["dispatch_id"])
            _audit(bundle, "stale_queued_dispatch_isolated", {
                "dispatch_id": job["dispatch_id"],
                "target": job["target"],
                "context_revision": job["context_revision"],
                "current_context_revision": room["active_context_revision"],
            })
    return isolated


def _evaluate_acceptance(record: dict, room: dict, *, check_stale: bool = True) -> tuple[bool, list[str]]:
    """Single acceptance gate (F10): checks epoch, stop, cancel tombstone, delivery_unknown origin, terminal state, and revision staleness."""
    reasons: list[str] = []
    if room.get("stopped"):
        reasons.append("room_stopped")
    if room.get("quota_halted"):
        reasons.append("quota_halted")
    if int(record.get("room_epoch", 0)) != int(room.get("room_epoch", 0)):
        reasons.append("epoch_mismatch")
    if record.get("stop_requested"):
        reasons.append("stop_requested")
    if record.get("cancel_tombstone"):
        reasons.append("cancel_tombstone")
    if (
        record.get("had_delivery_unknown")
        or record.get("status") == "delivery_unknown"
        or record.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
    ):
        reasons.append("delivery_unknown_origin")
    if record.get("status") in ("stopped_before_start", "cancelled", "quarantined_after_restart"):
        reasons.append(f"terminal_status:{record.get('status')}")
    if check_stale and with_staleness(record, room)["is_stale"]:
        reasons.append("stale_revision")
    return (len(reasons) == 0), reasons


def _bump_session_generation(room: dict, *targets: str) -> None:
    gen = room.setdefault("session_generation", dict.fromkeys(AGENTS, 0))
    for tgt in targets:
        if tgt in AGENTS:
            gen[tgt] = int(gen.get(tgt, 0)) + 1


def _taint_external_session(room: dict, lane: str, reason: str) -> None:
    """Mark a room's single-store external session as tainted and retire its active ID (Round4 single-store)."""
    if lane not in AGENTS:
        return
    ext = room.setdefault("external_sessions", {})
    slot = ext.get(lane)
    if not isinstance(slot, dict):
        slot = make_empty_external_session(lane)
        ext[lane] = slot
    sid = slot.get("session_id")
    retired = list(slot.get("retired_ids") or [])
    if sid and str(sid) not in retired:
        retired.append(str(sid))
    slot["retired_ids"] = retired
    slot["tainted"] = True
    slot["tainted_reason"] = reason
    slot["tainted_at"] = timestamp()
    slot["updated_at"] = timestamp()


def _bump_and_taint_session(room: dict, lane: str, reason: str) -> None:
    """Atomically advance session_generation AND taint/retire the lane's external session on uncertainty."""
    _bump_session_generation(room, lane)
    _taint_external_session(room, lane, reason)


def _active_external_session_in_state(room: dict, lane: str) -> str | None:
    """Return reusable external session ID if untainted, verified, and bound to current session_generation.

    Inner Variable Valve policy (Spec §3.0):
      - Warm sessions survive normal revision advances and clean idle stop/resume cycles
        because `session_generation` only advances on real transport/delivery uncertainty.
      - Tainted, unverified-origin, or older-generation sessions always return None so the
        next turn cleanly switches to a fresh external session.
    """
    if lane not in AGENTS:
        return None
    slot = (room.get("external_sessions") or {}).get(lane)
    if not isinstance(slot, dict):
        return None
    sid = slot.get("session_id")
    if not sid:
        return None
    if slot.get("tainted") or not slot.get("origin_verified", False):
        return None
    cur_gen = int((room.get("session_generation") or {}).get(lane, 0))
    if int(slot.get("bound_generation", -1)) != cur_gen:
        return None
    return str(sid)


def _find_other_room_session_conflict(state: dict, room_id: str, lane: str, session_id: str) -> str | None:
    for other_rid, other_bundle in state.get("rooms", {}).items():
        if other_rid == room_id:
            continue
        other_slot = (other_bundle["room"].get("external_sessions") or {}).get(lane)
        if not isinstance(other_slot, dict):
            continue
        if other_slot.get("session_id") and str(other_slot["session_id"]) == session_id:
            return other_rid
        if session_id in (other_slot.get("retired_ids") or []):
            return other_rid
    return None


def _register_external_session_in_state(
    state: dict,
    *,
    room_id: str,
    lane: str,
    session_id: str,
    expected_epoch: int | None = None,
    expected_generation: int | None = None,
    require_generation: bool = False,
    dispatch_id: str | None = None,
    join_request_id: str | None = None,
    expected_context_revision: int | None = None,
    attempt_id: str | None = None,
    method: str = "lazy_new_conversation",
) -> dict:
    """Atomically validate and register a room's external session inside the single store (Round4 P1-3/P1-4)."""
    sid = session_id.strip()
    if not sid:
        raise ValueError("session_id is required")
    if lane not in AGENTS:
        raise ValueError(f"unknown lane: {lane}")

    bundle = state["rooms"][room_id]
    room = bundle["room"]
    cur_epoch = int(room["room_epoch"])
    cur_gen = int((room.get("session_generation") or {}).get(lane, 0))

    if expected_epoch is not None and int(expected_epoch) != cur_epoch:
        _audit(bundle, "late_session_isolated", {
            "lane": lane, "session_id": sid, "expected_epoch": expected_epoch,
            "current_epoch": cur_epoch, "dispatch_id": dispatch_id, "join_request_id": join_request_id,
        })
        return {"ok": False, "reason": "epoch_mismatch", "isolated": True}
    if require_generation and expected_generation is None:
        _audit(bundle, "late_session_isolated", {
            "lane": lane, "session_id": sid, "reason": "missing_session_generation",
            "dispatch_id": dispatch_id, "join_request_id": join_request_id,
        })
        return {"ok": False, "reason": "missing_session_generation", "isolated": True}
    if expected_generation is not None and int(expected_generation) != cur_gen:
        _audit(bundle, "late_session_isolated", {
            "lane": lane, "session_id": sid, "expected_generation": expected_generation,
            "current_generation": cur_gen, "dispatch_id": dispatch_id, "join_request_id": join_request_id,
        })
        return {"ok": False, "reason": "session_generation_mismatch", "isolated": True}
    if room.get("stopped") or room.get("quota_halted"):
        _audit(bundle, "late_session_isolated", {
            "lane": lane, "session_id": sid, "reason": "room_stopped",
            "dispatch_id": dispatch_id, "join_request_id": join_request_id,
        })
        return {"ok": False, "reason": "room_stopped", "isolated": True}
    if expected_context_revision is not None and int(expected_context_revision) != int(room["active_context_revision"]):
        _audit(bundle, "late_session_isolated", {
            "lane": lane, "session_id": sid, "reason": "stale_context_revision",
            "expected_context_revision": expected_context_revision,
            "current_context_revision": room["active_context_revision"],
            "dispatch_id": dispatch_id,
        })
        return {"ok": False, "reason": "stale_context_revision", "isolated": True}
    if dispatch_id:
        src_job = state["dispatches"].get(dispatch_id)
        if (
            src_job is None
            or src_job["room_id"] != room_id
            or src_job.get("cancel_tombstone")
            or src_job.get("stop_requested")
            or src_job.get("had_delivery_unknown")
            or src_job.get("status") in ("stopped_before_start", "quarantined_after_restart", "delivery_unknown", "failed", "cancelled")
            or with_staleness(src_job, room)["is_stale"]
        ):
            _audit(bundle, "late_session_isolated", {
                "lane": lane, "session_id": sid, "reason": "invalid_or_stale_dispatch_origin",
                "dispatch_id": dispatch_id,
            })
            return {"ok": False, "reason": "invalid_dispatch_origin", "isolated": True}
        if attempt_id and src_job.get("attempt_id") and str(attempt_id) != str(src_job["attempt_id"]):
            _audit(bundle, "late_session_isolated", {
                "lane": lane, "session_id": sid, "reason": "dispatch_attempt_mismatch",
                "dispatch_id": dispatch_id, "attempt_id": attempt_id,
                "expected_attempt_id": src_job.get("attempt_id"),
            })
            return {"ok": False, "reason": "dispatch_attempt_mismatch", "isolated": True}

    conflict_room = _find_other_room_session_conflict(state, room_id, lane, sid)
    if conflict_room is not None:
        _audit(bundle, f"{lane}_session_conflict_rejected", {
            "lane": lane, "session_id": sid, "conversation_id": sid,
            "conflict_room_id": conflict_room, "method": method, "dispatch_id": dispatch_id,
        })
        return {
            "ok": False,
            "reason": "conversation_id_already_bound_to_other_room",
            "conflict_room_id": conflict_room,
        }

    ext = room.setdefault("external_sessions", {})
    slot = ext.get(lane)
    if not isinstance(slot, dict):
        slot = make_empty_external_session(lane)
        ext[lane] = slot

    prev_sid = slot.get("session_id")
    retired = list(slot.get("retired_ids") or [])
    same_room_rejected = False
    if sid in retired:
        same_room_rejected = True
    elif prev_sid and str(prev_sid) == sid:
        if (
            slot.get("tainted")
            or not slot.get("origin_verified", False)
            or int(slot.get("bound_generation", -1)) != cur_gen
        ):
            same_room_rejected = True

    if same_room_rejected:
        _audit(bundle, f"{lane}_session_conflict_rejected", {
            "lane": lane, "session_id": sid, "conversation_id": sid,
            "reason": "tainted_or_retired_conversation_id", "method": method, "dispatch_id": dispatch_id,
        })
        return {"ok": False, "reason": "tainted_or_retired_conversation_id", "isolated": True}

    if prev_sid and str(prev_sid) != sid and str(prev_sid) not in retired:
        retired.append(str(prev_sid))

    now_ts = timestamp()
    ext[lane] = {
        "lane": lane,
        "session_id": sid,
        "bound_epoch": cur_epoch,
        "bound_generation": cur_gen,
        "bound_context_revision": int(room["active_context_revision"]),
        "bound_attempt_id": attempt_id,
        "tainted": False,
        "tainted_reason": None,
        "tainted_at": None,
        "retired_ids": retired,
        "origin_verified": True,
        "updated_at": now_ts,
    }
    if lane == "neon":
        _settle_connection(state, room, "neon", "idle")
        _audit(bundle, "neon_joined", {
            "conversation_id": sid, "method": method, "dispatch_id": dispatch_id,
            "join_request_id": join_request_id, "room_epoch": cur_epoch, "session_generation": cur_gen,
        })
    return {
        "ok": True,
        "room_id": room_id,
        "lane": lane,
        "session_id": sid,
        "conversation_id": sid,
        "room_epoch": cur_epoch,
        "session_generation": cur_gen,
    }


class ContextValve:
    """Inner Variable Valve (Spec §3.0): separates prompt-context selection & recallable fragments from hard safety locks.

    Design intent:
      - Hard safety exclusions (delivery_unknown_origin, arrived_after_stop, mode mismatch,
        epoch mismatch) are never injected automatically into the current turn prompt.
      - Slightly-older-revision responses (`stale_revision`) are preserved as immutable,
        labeled fragments accessible via `list_recallable_fragments()` for Stage B's
        `context_view` / `RECALL` / collaborative comparison without losing thinking history.
    """

    @staticmethod
    def _dispatch_origin_is_clean(dispatches_by_id: dict[str, dict], dispatch_id: str | None) -> bool:
        if not dispatch_id:
            return True
        d_obj = dispatches_by_id.get(dispatch_id)
        if not d_obj:
            return True
        if (
            d_obj.get("had_delivery_unknown")
            or d_obj.get("cancel_tombstone")
            or d_obj.get("stop_requested")
            or d_obj.get("status") in ("stopped_before_start", "quarantined_after_restart", "delivery_unknown")
        ):
            return False
        return True

    @classmethod
    def select_neon_context(
        cls,
        room_state: dict,
        *,
        room_epoch: int,
        is_simulated: bool,
        max_items: int = 4,
    ) -> tuple[list[dict], list[dict]]:
        dispatches_by_id = {d["dispatch_id"]: d for d in room_state["dispatches"]}
        artifacts_by_id = {a["artifact_id"]: a for a in room_state["artifacts"]}

        recent_turns = [
            {
                "artifact_id": a.get("artifact_id"),
                "speaker": a.get("speaker"),
                "context_revision": a.get("context_revision"),
                "room_epoch": int(a.get("room_epoch", 0)),
                "is_simulated": bool(a.get("is_simulated", False)),
                "accepted_into_current_view": True,
                "content": a.get("content", ""),
            }
            for a in room_state["artifacts"]
            if a.get("accepted_into_current_view") is True
            and not a.get("arrived_after_stop", False)
            and not a.get("isolation_reasons")
            and int(a.get("room_epoch", 0)) == int(room_epoch)
            and bool(a.get("is_simulated", False)) == bool(is_simulated)
            and cls._dispatch_origin_is_clean(dispatches_by_id, a.get("dispatch_id"))
        ][-max_items:]

        recent_reviews = [
            {
                "context_revision": r.get("context_revision"),
                "room_epoch": int(r.get("room_epoch", 0)),
                "is_simulated": bool(r.get("is_simulated", False)),
                "accepted_into_current_view": True,
                "status": r.get("status"),
                "summary": r.get("summary", ""),
            }
            for r in room_state["reviews"]
            if r.get("status") in ("reviewed_no_objection", "watch_silent", "objection_raised", "insufficient_evidence")
            and r.get("accepted_into_current_view") is True
            and not r.get("arrived_after_stop", False)
            and not r.get("isolation_reasons")
            and not r.get("had_delivery_unknown", False)
            and int(r.get("room_epoch", 0)) == int(room_epoch)
            and bool(r.get("is_simulated", False)) == bool(is_simulated)
            and (
                artifacts_by_id.get(r.get("lead_artifact_id", "")) is None
                or (
                    artifacts_by_id[r["lead_artifact_id"]].get("accepted_into_current_view") is True
                    and cls._dispatch_origin_is_clean(
                        dispatches_by_id,
                        artifacts_by_id[r["lead_artifact_id"]].get("dispatch_id"),
                    )
                )
            )
        ][-max_items:]
        return recent_turns, recent_reviews

    @classmethod
    def select_codex_prior_snapshots(
        cls,
        room_state: dict,
        *,
        exclude_request_id: str,
        room_epoch: int,
        is_simulated: bool,
    ) -> list[dict]:
        dispatches_by_id = {d["dispatch_id"]: d for d in room_state["dispatches"]}
        artifacts_by_id = {a["artifact_id"]: a for a in room_state["artifacts"]}

        def _review_origin_is_clean(rev_obj: dict) -> bool:
            if rev_obj.get("had_delivery_unknown") or rev_obj.get("cancel_tombstone"):
                return False
            art_obj = artifacts_by_id.get(rev_obj.get("lead_artifact_id", ""))
            if art_obj is not None:
                if art_obj.get("accepted_into_current_view") is not True or art_obj.get("arrived_after_stop"):
                    return False
                if not cls._dispatch_origin_is_clean(dispatches_by_id, art_obj.get("dispatch_id")):
                    return False
            return True

        cleaned: list[dict] = []
        for r in room_state["reviews"]:
            if (
                r["request_id"] != exclude_request_id
                and isinstance(r.get("scene_snapshot"), dict)
                and bool(r.get("is_simulated")) == bool(is_simulated)
                and r.get("accepted_into_current_view") is True
                and not r.get("arrived_after_stop", False)
                and not r.get("isolation_reasons")
                and int(r.get("room_epoch", 0)) == int(room_epoch)
                and _review_origin_is_clean(r)
            ):
                # P1-2: Strip unverified AI self-reports (`self_stance` / `re_evaluation`) before prompt re-injection.
                sanitized = sanitize_prior_scene_snapshot(r["scene_snapshot"])
                if sanitized is not None:
                    cleaned.append(sanitized)
        return cleaned

    @classmethod
    def list_recallable_fragments(
        cls,
        room_state: dict,
        *,
        is_simulated: bool | None = None,
    ) -> list[dict]:
        """Return immutable, labeled historical fragments (including stale-revision late replies) for Stage B RECALL."""
        fragments: list[dict] = []
        dispatches_by_id = {d["dispatch_id"]: d for d in room_state["dispatches"]}
        for a in room_state["artifacts"]:
            if is_simulated is not None and bool(a.get("is_simulated", False)) != bool(is_simulated):
                continue
            reasons = list(a.get("isolation_reasons") or [])
            d_obj = dispatches_by_id.get(a.get("dispatch_id", ""))
            from_du = (
                "delivery_unknown_origin" in reasons
                or bool(d_obj and d_obj.get("had_delivery_unknown"))
            )
            fragments.append({
                "kind": "artifact",
                "fragment_id": a["artifact_id"],
                "dispatch_id": a.get("dispatch_id"),
                "speaker": a.get("speaker"),
                "context_revision": a.get("context_revision"),
                "board_revision": a.get("board_revision"),
                "room_epoch": int(a.get("room_epoch", 0)),
                "is_simulated": bool(a.get("is_simulated", False)),
                "accepted_into_current_view": bool(a.get("accepted_into_current_view", False)),
                "isolation_reasons": reasons,
                "from_delivery_unknown": from_du,
                "created_at": a.get("created_at"),
                "content": a.get("content", ""),
            })
        for r in room_state["reviews"]:
            if r.get("status") not in RESULT_STATUSES:
                continue
            if is_simulated is not None and bool(r.get("is_simulated", False)) != bool(is_simulated):
                continue
            reasons = list(r.get("isolation_reasons") or [])
            from_du = "delivery_unknown_origin" in reasons or bool(r.get("had_delivery_unknown"))
            fragments.append({
                "kind": "review",
                "fragment_id": r["request_id"],
                "lead_artifact_id": r.get("lead_artifact_id"),
                "speaker": r.get("reviewer_id"),
                "status": r.get("status"),
                "context_revision": r.get("context_revision"),
                "board_revision": r.get("board_revision"),
                "room_epoch": int(r.get("room_epoch", 0)),
                "is_simulated": bool(r.get("is_simulated", False)),
                "accepted_into_current_view": bool(r.get("accepted_into_current_view", False)),
                "isolation_reasons": reasons,
                "from_delivery_unknown": from_du,
                "created_at": r.get("completed_at") or r.get("created_at"),
                "summary": r.get("summary", ""),
                "rationale": r.get("rationale", ""),
            })
        return fragments

    @classmethod
    def build_deliberation_context(
        cls,
        room_state: dict,
        *,
        room_epoch: int,
        is_simulated: bool,
        now_utc: str | None = None,
        max_facts: int = 5,
        max_signals: int = 5,
        max_resurfaced: int = 4,
    ) -> dict:
        """Assemble a 4-layer separated deliberation slice for prompt assembly (Spec v1.2).

        Hard boundaries:
          - Never promotes AI `self_report_optional` into `facts` or `adopted_anchors`.
          - Never leaks isolated, `delivery_unknown`, wrong-epoch, or cross-mode AI fragments.
        """
        delib = room_state.get("deliberation") or {}
        all_events = list(delib.get("timeline_events") or [])
        events = [
            evt
            for evt in all_events
            if event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=is_simulated)
        ]
        now_dt = parse_iso_utc(now_utc) or datetime.now(UTC)

        facts = [
            {
                "event_id": evt["event_id"],
                "timestamp": evt["timestamp"],
                "artifact_kind": (evt.get("reality_meta") or {}).get("artifact_kind", "other"),
                "title": (evt.get("reality_meta") or {}).get("title", ""),
                "source_ref": (evt.get("reality_meta") or {}).get("source_ref", ""),
                "content_sha256": (evt.get("reality_meta") or {}).get("content_sha256", ""),
                "excerpt": evt.get("content", "")[:DELIVERED_EXCERPT_LIMIT],
            }
            for evt in events
            if evt.get("layer") == InfoLayer.FACT and evt.get("event_type") == TimelineEventType.REALITY_INJECTION
        ][-max_facts:]

        owner_signals = [
            {
                "event_id": evt["event_id"],
                "timestamp": evt["timestamp"],
                "signal_kind": (evt.get("signal_meta") or {}).get("signal_kind"),
                "note": evt.get("content", "")[:DELIVERED_SIGNAL_LIMIT],
            }
            for evt in events
            if evt.get("layer") == InfoLayer.OWNER and evt.get("event_type") == TimelineEventType.OWNER_SIGNAL
        ][-max_signals:]

        recent_objections = [
            {
                "event_id": evt["event_id"],
                "timestamp": evt["timestamp"],
                "actor_id": evt.get("actor_id", "codex"),
                "summary": evt.get("content", "")[:DELIVERED_OBJECTION_LIMIT],
            }
            for evt in events
            if evt.get("event_type") == TimelineEventType.CROSS_AUDIT
            and (evt.get("nonverbal") or {}).get("stance") == NonverbalStance.OBJECTION
        ][-4:]

        adopted_anchors = [
            {
                "item_id": item.get("item_id"),
                "title": item.get("title", ""),
                "content": item.get("content", "")[:300],
                "board_revision": item.get("board_revision"),
            }
            for item in (room_state.get("board") or {}).get("items", [])
        ]

        resurfaced_fragments: list[dict] = []
        for frag in delib.get("field_fragments") or []:
            if not fragment_in_scope(frag, room_epoch=room_epoch, target_is_simulated=is_simulated):
                continue
            rc, base_act, base_ts = _fragment_mode_metrics(frag, target_is_simulated=is_simulated)
            if rc <= 0:
                continue
            last_dt = parse_iso_utc(base_ts) or now_dt
            elapsed = max(0.0, (now_dt - last_dt).total_seconds())
            resurfaced_fragments.append({
                "fragment_id": frag["fragment_id"],
                "layer": frag["layer"],
                "summary": frag.get("summary", ""),
                "source_ref": frag.get("source_ref", ""),
                "resurface_count": rc,
                "current_activation": compute_decayed_activation(base_act, elapsed),
            })
        resurfaced_fragments.sort(
            key=lambda item: (item["resurface_count"], item["current_activation"]),
            reverse=True,
        )

        # Single-pass reuse of already-scoped `events` (Round 3 P2-5).
        delivered_triggers = build_delivered_triggers_from_scoped(
            events,
            max_facts=max_facts,
            max_signals=max_signals,
        )
        delivered_trigger_ids = [item["event_id"] for item in delivered_triggers]

        return {
            "facts": facts,
            "owner_signals": owner_signals,
            "recent_objections": recent_objections,
            "adopted_anchors": adopted_anchors,
            "resurfaced_fragments": resurfaced_fragments[:max_resurfaced],
            "delivered_trigger_ids": delivered_trigger_ids,
            "delivered_triggers": delivered_triggers,
            "silence_brake_active": bool(delib.get("silence_brake_active", False)),
        }


def _settle_connection(state: dict, room: dict, agent_id: str, fallback: str) -> None:
    room_id = room["room_id"]
    if room["stopped"]:
        value = "stopped"
    elif any(job["target"] == agent_id and job["status"] in ("dispatching", "running")
             for job in _records(state, "dispatches", room_id)):
        value = "running"
    elif agent_id == "neon" and any(
        jr["status"] == "dispatching"
        for jr in _records(state, "join_requests", room_id)
    ):
        value = "running"
    elif any(review["reviewer_id"] == agent_id and review["status"] == "reviewing"
             for review in _records(state, "reviews", room_id)):
        value = "running"
    else:
        value = fallback
    room["connection_state"][agent_id] = value


class MeetingController:
    def __init__(self, store_path: str | Path, policy_version: str = "v1",
                 max_auto_reviews_per_room: int = 20) -> None:
        if max_auto_reviews_per_room < 0:
            raise ValueError("negative auto-review limit")
        self.policy_version = policy_version
        self.max_auto_reviews_per_room = max_auto_reviews_per_room
        self._store = JsonStore(store_path, lambda: initial_state(max_auto_reviews_per_room))

    def _read_normalized(self) -> dict:
        return ensure_state_defaults(self._store.read())

    def create_room(
        self,
        name: str,
        *,
        goal: str = "",
        constraints: list[str] | tuple[str, ...] | None = None,
        experiment_mode: bool = False,
        room_id: str | None = None,
        max_auto_reviews: int | None = None,
    ) -> dict:
        clean_name = name.strip()
        if not clean_name:
            raise ValueError("room name is required")
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            if room_id is not None:
                rid = room_id.strip()
                if not ROOM_ID_RE.fullmatch(rid):
                    raise ValueError(f"invalid room_id: {room_id}")
                if rid in state["rooms"]:
                    raise ValueError(f"room_id already exists: {rid}")
            else:
                prefix = "exp" if experiment_mode else "room"
                rid = f"{prefix}-{uuid4().hex[:8]}"
                while rid in state["rooms"]:
                    rid = f"{prefix}-{uuid4().hex[:8]}"

            order_index = max(
                (int(b["room"].get("order_index", 0)) for b in state["rooms"].values()),
                default=-1,
            ) + 1
            limit = self.max_auto_reviews_per_room if max_auto_reviews is None else max_auto_reviews
            if limit < 0:
                raise ValueError("negative auto-review limit")
            bundle = make_room_bundle(
                room_id=rid,
                name=clean_name,
                order_index=order_index,
                goal=goal.strip(),
                constraints=list(constraints or ()),
                max_auto_reviews=limit,
                experiment_mode=experiment_mode,
            )
            state["rooms"][rid] = bundle
            _audit(
                bundle,
                "room_created",
                {"name": clean_name, "experiment_mode": bool(experiment_mode)},
            )
            return bundle["room"]

    def list_rooms(self) -> list[dict]:
        state = self._read_normalized()
        summaries = []
        for room_id, bundle in state["rooms"].items():
            room = bundle["room"]
            summary = {key: room[key] for key in (
                "room_id", "name", "order_index", "goal", "constraints", "active_context_revision",
                "board_revision", "room_epoch", "experiment_mode", "archived",
                "ui_disconnected_hold", "delivery_unknown_lanes",
                "stopped", "quota_halted", "halt_reason", "connection_state",
            )}
            summary.update(
                uncommitted_memo_count=sum(m["committed_in_revision"] is None for m in bundle["memos"]),
                pending_objections_count=sum(r["status"] == "objection_raised"
                                             for r in _records(state, "reviews", room_id)),
                active_dispatch_count=sum(d["status"] in ("queued", "dispatching", "running")
                                          for d in _records(state, "dispatches", room_id)),
                delivery_unknown_count=max(
                    len(room.get("delivery_unknown_lanes") or {}),
                    sum(d["status"] == "delivery_unknown" for d in _records(state, "dispatches", room_id)),
                ),
                silence_brake_active=bool((bundle.get("deliberation") or {}).get("silence_brake_active", False)),
            )
            summaries.append(summary)
        return sorted(summaries, key=lambda item: item["order_index"])

    def get_room_state(self, room_id: str) -> dict:
        state = self._read_normalized()
        bundle = state["rooms"][room_id]
        room = bundle["room"]
        return {
            **bundle,
            "audit_events": bundle["audit_events"][-100:],
            "uncommitted_memos": [m for m in bundle["memos"] if m["committed_in_revision"] is None],
            "dispatches": list(_records(state, "dispatches", room_id)),
            "artifacts": [with_staleness(a, room) for a in _records(state, "artifacts", room_id)],
            "reviews": [with_staleness(r, room) for r in _records(state, "reviews", room_id)],
        }

    def get_room_epoch(self, room_id: str) -> int:
        state = self._read_normalized()
        return int(state["rooms"][room_id]["room"]["room_epoch"])

    def get_session_generation(self, room_id: str, agent_id: str) -> int:
        state = self._read_normalized()
        gen = state["rooms"][room_id]["room"].get("session_generation") or {}
        return int(gen.get(agent_id, 0))

    def bump_session_generation(self, room_id: str, agent_id: str, reason: str = "") -> int:
        """Persistently advance a room lane's session generation AND taint its active external session."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            _bump_and_taint_session(room, agent_id, reason or "generation_bumped")
            new_gen = int(room["session_generation"].get(agent_id, 0))
            _audit(bundle, "session_generation_bumped", {
                "agent_id": agent_id,
                "session_generation": new_gen,
                "reason": reason,
            })
            return new_gen

    def get_active_external_session(self, room_id: str, lane: str) -> str | None:
        state = self._read_normalized()
        room = state["rooms"][room_id]["room"]
        return _active_external_session_in_state(room, lane)

    def get_external_session_meta(self, room_id: str, lane: str) -> dict:
        state = self._read_normalized()
        room = state["rooms"][room_id]["room"]
        return dict((room.get("external_sessions") or {}).get(lane) or make_empty_external_session(lane))

    def list_active_external_sessions(self, lane: str) -> dict[str, str | None]:
        state = self._read_normalized()
        return {
            rid: _active_external_session_in_state(bundle["room"], lane)
            for rid, bundle in state["rooms"].items()
        }

    def register_external_session(
        self,
        *,
        room_id: str,
        lane: str,
        session_id: str,
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
        require_generation: bool = False,
        dispatch_id: str | None = None,
        join_request_id: str | None = None,
        expected_context_revision: int | None = None,
        attempt_id: str | None = None,
        method: str = "lazy_new_conversation",
    ) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return _register_external_session_in_state(
                state,
                room_id=room_id,
                lane=lane,
                session_id=session_id,
                expected_epoch=expected_epoch,
                expected_generation=expected_generation,
                require_generation=require_generation,
                dispatch_id=dispatch_id,
                join_request_id=join_request_id,
                expected_context_revision=expected_context_revision,
                attempt_id=attempt_id,
                method=method,
            )

    def taint_external_session(self, room_id: str, lane: str, reason: str, *, bump_generation: bool = False) -> None:
        lanes = AGENTS if lane == "all" else (lane,)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            if room_id not in state["rooms"]:
                return
            room = state["rooms"][room_id]["room"]
            for ln in lanes:
                if ln not in AGENTS:
                    continue
                if bump_generation:
                    _bump_and_taint_session(room, ln, reason)
                else:
                    _taint_external_session(room, ln, reason)

    def reset_external_session(self, room_id: str, lane: str, reason: str = "manual_reset") -> str | None:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            if room_id not in state["rooms"]:
                return None
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            slot = (room.get("external_sessions") or {}).get(lane) or make_empty_external_session(lane)
            prev_id = slot.get("session_id")
            _bump_and_taint_session(room, lane, reason)
            room["external_sessions"][lane]["session_id"] = None
            _audit(bundle, f"{lane}_thread_reset", {"previous_session_id": prev_id, "reason": reason})
            return prev_id

    def import_legacy_bridge_sessions(self, legacy_meta: dict) -> list[str]:
        """Safely absorb legacy bridge_state.json session IDs into the single store as unverified/retired (Round4 P1-3)."""
        imported: list[str] = []
        if not isinstance(legacy_meta, dict):
            return imported
        legacy_neon = dict(legacy_meta.get("neon_conversations") or {})
        if legacy_meta.get("neon_conversation_id") and not legacy_neon:
            legacy_neon["room-a"] = str(legacy_meta["neon_conversation_id"])
        legacy_codex = dict(legacy_meta.get("codex_threads") or {})
        if not legacy_neon and not legacy_codex:
            return imported
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            for lane, id_map in (("neon", legacy_neon), ("codex", legacy_codex)):
                for rid, raw_sid in id_map.items():
                    if not raw_sid or rid not in state["rooms"]:
                        continue
                    sid = str(raw_sid).strip()
                    if not sid:
                        continue
                    room = state["rooms"][rid]["room"]
                    slot = room["external_sessions"][lane]
                    # If single store already verified an active session or already recorded this ID, do not overwrite.
                    if slot.get("session_id") == sid or sid in (slot.get("retired_ids") or []):
                        continue
                    if slot.get("session_id") is None:
                        slot["session_id"] = sid
                        slot["bound_epoch"] = -1
                        slot["bound_generation"] = -1
                        slot["origin_verified"] = False
                        slot["tainted"] = True
                        slot["tainted_reason"] = "legacy_bridge_state_unverified_origin"
                        slot["tainted_at"] = timestamp()
                        slot["updated_at"] = timestamp()
                    if sid not in slot["retired_ids"]:
                        slot["retired_ids"].append(sid)
                    imported.append(f"{rid}:{lane}:{sid}")
        return imported

    def list_room_epochs(self) -> dict[str, int]:
        state = self._read_normalized()
        return {rid: int(bundle["room"]["room_epoch"]) for rid, bundle in state["rooms"].items()}

    def get_recallable_fragments(self, room_id: str, *, is_simulated: bool | None = None) -> list[dict]:
        """Expose immutable, labeled fragments (including stale-revision late replies) for Stage B RECALL."""
        return ContextValve.list_recallable_fragments(self.get_room_state(room_id), is_simulated=is_simulated)

    def add_memo(self, room_id: str, text: str) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return _add_memo(state["rooms"][room_id], text)

    def commit_and_dispatch(
        self,
        room_id: str,
        target: str = "neon",
        extra_text: str | None = None,
        is_simulated: bool = False,
        *,
        actor: str = "owner",
        actor_verification: str = "direct_controller",
    ) -> dict:
        if target not in AGENTS:
            raise ValueError("unknown dispatch target")
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if extra_text:
                _add_memo(bundle, extra_text)
            drafts = [m for m in bundle["memos"] if m["committed_in_revision"] is None]
            if not drafts:
                raise ValueError("no uncommitted memos")
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "stopped",
                        "dispatch": None, "snapshot": None}

            room["active_context_revision"] += 1
            # New explicit Owner turn resets per-turn step counters only; total_auto_calls is NEVER reset.
            room["room_budget_usage"]["auto_steps_used"] = 0
            room["room_budget_usage"]["high_effort_used"] = 0
            for memo in drafts:
                memo["committed_in_revision"] = room["active_context_revision"]
            room["last_delivered_draft_seq"] = drafts[-1]["draft_seq"]
            snapshot = ContextSnapshot(
                room_id=room_id, context_revision=room["active_context_revision"],
                board_revision=room["board_revision"], up_to_draft_seq=room["last_delivered_draft_seq"],
                memo_ids=[m["memo_id"] for m in drafts], combined_text="\n".join(m["text"] for m in drafts),
                goal=room["goal"], constraints=room["constraints"], target=target,
            ).to_dict()
            bundle["snapshots"].append(snapshot)
            _cancel_queued_reviews(state, room_id, tombstone=True)
            # Round4 P1-9: Supersede older queued direct_codex dispatches so stale work never blocks the queue.
            _isolate_stale_queued_direct_dispatches(state, room_id)
            delib = ensure_deliberation_defaults(bundle)
            # P1-1: Freeze exact deliberation context, trigger IDs, and rendered excerpts delivered to this dispatch.
            delivered_ctx = ContextValve.build_deliberation_context(
                bundle,
                room_epoch=int(room["room_epoch"]),
                is_simulated=bool(is_simulated),
            )
            job = DispatchJob(
                **version_of(snapshot),
                target=target,
                is_simulated=is_simulated,
                kind="lead_turn" if target == "neon" else "direct_codex",
                room_epoch=int(room["room_epoch"]),
                input_cutoff_seq=int(room["active_context_revision"]),
                delivered_trigger_ids=list(delivered_ctx.get("delivered_trigger_ids") or []),
                delivered_triggers=list(delivered_ctx.get("delivered_triggers") or []),
                delivered_deliberation_context=delivered_ctx,
                submitted_actor=actor,
            ).to_dict()
            state["dispatches"][job["dispatch_id"]] = job
            parent_evt = find_latest_trigger_event(
                delib["timeline_events"],
                allowed_types=(
                    TimelineEventType.REALITY_INJECTION,
                    TimelineEventType.CROSS_AUDIT,
                    TimelineEventType.AI_TURN,
                    TimelineEventType.OWNER_SIGNAL,
                    TimelineEventType.HUMAN_INPUT,
                ),
                room_epoch=int(room["room_epoch"]),
                is_simulated=bool(is_simulated),
            )
            human_evt = append_timeline_event(
                bundle,
                layer=InfoLayer.OWNER.value,
                event_type=TimelineEventType.HUMAN_INPUT.value,
                actor_id=actor,
                content=snapshot["combined_text"],
                stance=NonverbalStance.PROCEED.value,
                parent_trigger_id=parent_evt["event_id"] if parent_evt else None,
                source_record_id=job["dispatch_id"],
                is_simulated=bool(is_simulated),
                signal_meta={
                    "actor": actor,
                    "actor_verification": actor_verification,
                },
            )
            job["input_event_id"] = human_evt["event_id"]
            _audit(bundle, "event_received", {
                "dispatch_id": job["dispatch_id"],
                "target": target,
                "room_epoch": room["room_epoch"],
                **version_of(job),
            })
            return {"ok": True, "snapshot": snapshot, "dispatch": job}

    def has_in_flight_unconfirmed_dispatch(self, room_id: str, target: str | None = None) -> list[dict]:
        """Return live `dispatching` jobs (and NEON `dispatching` join requests) awaiting transport ACK (Round4 P1-5/P1-6)."""
        state = self._read_normalized()
        items = [
            job
            for job in _records(state, "dispatches", room_id)
            if job["status"] == "dispatching"
            and not job.get("is_simulated")
            and (target is None or job["target"] == target)
        ]
        if target in (None, "neon"):
            for jr in _records(state, "join_requests", room_id):
                if jr["status"] == "dispatching":
                    items.append(jr)
        return items

    def list_pending_join_requests(self, room_id: str | None = None) -> list[dict]:
        state = self._read_normalized()
        return [
            jr
            for jr in state["join_requests"].values()
            if jr["status"] in ("queued", "dispatching")
            and (room_id is None or jr["room_id"] == room_id)
        ]

    def create_join_request(
        self,
        room_id: str,
        *,
        model: str,
        room_name: str,
        title: str,
        ttl_sec: float = 90.0,
        now_utc: str | None = None,
    ) -> dict:
        """Persist a new room-scoped NEON join request in the single store (Round4 P1-6)."""
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            self._prune_expired_join_requests_in_state(state, now_dt)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "room_stopped"}
            if "neon" in (room.get("delivery_unknown_lanes") or {}):
                return {"ok": False, "reason": "delivery_unknown_lane"}
            if any(
                d["target"] == "neon" and d["status"] == "dispatching" and not d.get("is_simulated")
                for d in _records(state, "dispatches", room_id)
            ):
                return {"ok": False, "reason": "unconfirmed_neon_dispatch_in_flight"}
            if any(jr["status"] == "dispatching" for jr in _records(state, "join_requests", room_id)):
                return {"ok": False, "reason": "unconfirmed_join_request_in_flight"}
            # Replace any older unclaimed queued join request for the same room cleanly.
            for old in _records(state, "join_requests", room_id):
                if old["status"] == "queued":
                    old.update(status="cancelled", execution_state=ExecutionState.CANCELLED, cancel_tombstone=True, completed_at=timestamp())

            cur_epoch = int(room["room_epoch"])
            cur_gen = int((room.get("session_generation") or {}).get("neon", 0))
            expires_at = (now_dt + timedelta(seconds=max(1.0, float(ttl_sec)))).isoformat(timespec="microseconds")
            jreq = JoinRequest(
                room_id=room_id,
                room_epoch=cur_epoch,
                session_generation=cur_gen,
                model=model,
                room_name=room_name or room["name"],
                title=title,
                expires_at_utc=expires_at,
            ).to_dict()
            state["join_requests"][jreq["join_request_id"]] = jreq
            _audit(bundle, "join_request_queued", {
                "join_request_id": jreq["join_request_id"],
                "room_epoch": cur_epoch,
                "session_generation": cur_gen,
                "model": model,
            })
            return {
                "ok": True,
                "status": "queued_for_sidecar",
                "join_request_id": jreq["join_request_id"],
                "room_id": room_id,
                "model": model,
                "room_epoch": cur_epoch,
                "session_generation": cur_gen,
            }

    @staticmethod
    def _prune_expired_join_requests_in_state(state: dict, now_dt: datetime) -> list[str]:
        expired: list[str] = []
        for jr in state["join_requests"].values():
            if jr["status"] != "queued":
                continue
            exp_dt = _parse_iso_dt(jr.get("expires_at_utc"))
            if exp_dt is not None and now_dt > exp_dt:
                jr.update(
                    status="expired",
                    execution_state=ExecutionState.CANCELLED,
                    cancel_tombstone=True,
                    completed_at=timestamp(),
                )
                expired.append(jr["join_request_id"])
                if jr["room_id"] in state["rooms"]:
                    _audit(state["rooms"][jr["room_id"]], "join_request_expired", {
                        "join_request_id": jr["join_request_id"],
                        "room_id": jr["room_id"],
                    })
        return expired

    def prune_expired_join_requests(self, *, now_utc: str | None = None) -> list[str]:
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return self._prune_expired_join_requests_in_state(state, now_dt)

    def claim_next_join_request(
        self,
        *,
        skip_rooms: set[str] | None = None,
        now_utc: str | None = None,
    ) -> dict | None:
        """Persistently claim the next eligible NEON join request (`queued -> dispatching`) with mutual exclusion (Round4 P1-6)."""
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            self._prune_expired_join_requests_in_state(state, now_dt)
            for jr in state["join_requests"].values():
                if jr["status"] != "queued":
                    continue
                rid = jr["room_id"]
                bundle = state["rooms"][rid]
                room = bundle["room"]
                cur_epoch = int(room["room_epoch"])
                cur_gen = int((room.get("session_generation") or {}).get("neon", 0))
                if (
                    room["stopped"]
                    or room["quota_halted"]
                    or jr.get("cancel_tombstone")
                    or jr.get("had_delivery_unknown")
                    or int(jr.get("room_epoch", -1)) != cur_epoch
                    or int(jr.get("session_generation", -1)) != cur_gen
                ):
                    jr.update(
                        status="cancelled",
                        execution_state=ExecutionState.CANCELLED,
                        cancel_tombstone=True,
                        completed_at=timestamp(),
                    )
                    _audit(bundle, "join_request_cancelled_on_stop", {
                        "join_request_id": jr["join_request_id"],
                        "reason": "room_stopped_or_generation_changed",
                    })
                    continue
                if (
                    room.get("ui_disconnected_hold")
                    or (skip_rooms is not None and rid in skip_rooms)
                    or "neon" in (room.get("delivery_unknown_lanes") or {})
                ):
                    continue
                has_unconfirmed_neon = any(
                    d["target"] == "neon" and d["status"] == "dispatching" and not d.get("is_simulated")
                    for d in _records(state, "dispatches", rid)
                ) or any(
                    other["join_request_id"] != jr["join_request_id"] and other["status"] == "dispatching"
                    for other in _records(state, "join_requests", rid)
                )
                if has_unconfirmed_neon:
                    continue

                attempt_id = jr.get("attempt_id") or new_id()
                jr.update(
                    status="dispatching",
                    execution_state=ExecutionState.DISPATCHING,
                    attempt_id=attempt_id,
                    dispatch_intent_persisted_at=timestamp(),
                )
                room["connection_state"]["neon"] = "running"
                _audit(bundle, "join_intent_persisted", {
                    "join_request_id": jr["join_request_id"],
                    "attempt_id": attempt_id,
                    "room_epoch": cur_epoch,
                    "session_generation": cur_gen,
                })
                return dict(jr)
            return None

    def authorize_join_launch(
        self,
        join_request_id: str,
        *,
        room_id: str = "",
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
        now_utc: str | None = None,
    ) -> dict:
        """Final pre-launch authorization gate for NEON join; settles unlaunched denials cleanly (Round4 P1-6/P2-2)."""
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            self._prune_expired_join_requests_in_state(state, now_dt)
            jr = state["join_requests"].get(join_request_id)
            if not jr or (room_id and jr["room_id"] != room_id):
                return {"ok": False, "reason": "join_request_not_active"}
            rid = jr["room_id"]
            bundle = state["rooms"][rid]
            room = bundle["room"]
            cur_epoch = int(room["room_epoch"])
            cur_gen = int((room.get("session_generation") or {}).get("neon", 0))

            if jr["status"] != "dispatching":
                return {"ok": False, "reason": f"join_request_not_active:{jr['status']}"}

            exp_dt = _parse_iso_dt(jr.get("expires_at_utc"))
            deny_reason: str | None = None
            defer_to_queued = False
            if room["stopped"] or room["quota_halted"]:
                deny_reason = str(room.get("halt_reason") or "room_stopped")
            elif room.get("ui_disconnected_hold"):
                deny_reason = "ui_disconnected_hold"
                defer_to_queued = True
            elif jr.get("cancel_tombstone") or jr.get("stop_requested"):
                deny_reason = "join_cancelled"
            elif jr.get("had_delivery_unknown") or "neon" in (room.get("delivery_unknown_lanes") or {}):
                deny_reason = "delivery_unknown_lane"
            elif any(
                d["target"] == "neon" and d["status"] == "dispatching" and not d.get("is_simulated")
                for d in _records(state, "dispatches", rid)
            ):
                deny_reason = "unconfirmed_neon_dispatch_in_flight"
                defer_to_queued = True
            elif exp_dt is not None and now_dt > exp_dt:
                deny_reason = "join_request_expired"
            elif int(jr.get("room_epoch", -1)) != cur_epoch:
                deny_reason = "epoch_mismatch"
            elif expected_epoch is not None and int(expected_epoch) != cur_epoch:
                deny_reason = "expected_epoch_mismatch"
            elif int(jr.get("session_generation", -1)) != cur_gen:
                deny_reason = "session_generation_mismatch"
            elif expected_generation is not None and int(expected_generation) != cur_gen:
                deny_reason = "expected_generation_mismatch"

            if deny_reason is not None:
                if defer_to_queued:
                    jr.update(
                        status="queued",
                        execution_state=ExecutionState.QUEUED,
                        dispatch_intent_persisted_at=None,
                    )
                else:
                    jr.update(
                        status="expired" if deny_reason == "join_request_expired" else "cancelled",
                        execution_state=ExecutionState.CANCELLED,
                        cancel_tombstone=True,
                        completed_at=timestamp(),
                    )
                _settle_connection(state, room, "neon", "idle")
                _audit(bundle, "join_launch_denied", {
                    "join_request_id": join_request_id,
                    "reason": deny_reason,
                    "deferred_to_queued": defer_to_queued,
                    "room_epoch": cur_epoch,
                    "session_generation": cur_gen,
                })
                return {"ok": False, "reason": deny_reason}

            jr["launch_authorized_at"] = timestamp()
            _audit(bundle, "join_launch_authorized", {
                "join_request_id": join_request_id,
                "attempt_id": jr.get("attempt_id"),
                "room_epoch": cur_epoch,
                "session_generation": cur_gen,
            })
            return {
                "ok": True,
                "join_request_id": join_request_id,
                "room_id": rid,
                "room_epoch": cur_epoch,
                "session_generation": cur_gen,
            }

    def complete_join_request(
        self,
        *,
        join_request_id: str | None,
        room_id: str = "",
        ok: bool = False,
        conversation_id: str | None = None,
        error: str = "",
        delivery_unknown: bool = False,
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
        now_utc: str | None = None,
    ) -> dict:
        """Atomically settle a NEON join attempt: register session on success, hold delivery_unknown on ambiguous failure (Round4 P1-6)."""
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            self._prune_expired_join_requests_in_state(state, now_dt)
            jr = state["join_requests"].get(str(join_request_id or ""))
            target_rid = room_id or (jr["room_id"] if jr else "")
            if (
                jr is None
                or not join_request_id
                or (room_id and jr["room_id"] != room_id)
                or jr["status"] not in ("queued", "dispatching")
            ):
                if target_rid and target_rid in state["rooms"]:
                    _audit(state["rooms"][target_rid], "join_completion_rejected", {
                        "received_join_request_id": join_request_id,
                        "reason": "join_request_mismatch",
                    })
                return {"ok": False, "reason": "join_request_mismatch", "ignored": True}

            rid = jr["room_id"]
            bundle = state["rooms"][rid]
            room = bundle["room"]

            exp_dt = _parse_iso_dt(jr.get("expires_at_utc"))
            if exp_dt is not None and now_dt > exp_dt:
                jr.update(
                    status="expired",
                    execution_state=ExecutionState.CANCELLED,
                    cancel_tombstone=True,
                    completed_at=timestamp(),
                )
                _settle_connection(state, room, "neon", "idle")
                _audit(bundle, "join_request_expired", {
                    "join_request_id": join_request_id,
                    "room_id": rid,
                })
                return {"ok": False, "reason": "join_request_expired", "ignored": True}

            if ok and conversation_id:
                exp_ep = jr["room_epoch"] if expected_epoch is None else int(expected_epoch)
                exp_gen = jr["session_generation"] if expected_generation is None else int(expected_generation)
                reg = _register_external_session_in_state(
                    state,
                    room_id=rid,
                    lane="neon",
                    session_id=str(conversation_id),
                    expected_epoch=exp_ep,
                    expected_generation=exp_gen,
                    require_generation=True,
                    join_request_id=join_request_id,
                    attempt_id=jr.get("attempt_id"),
                    method="sidecar_new_conversation",
                )
                if reg.get("ok"):
                    jr.update(
                        status="completed",
                        execution_state=ExecutionState.COMPLETED,
                        conversation_id=str(conversation_id).strip(),
                        completed_at=timestamp(),
                    )
                else:
                    jr.update(
                        status="cancelled",
                        execution_state=ExecutionState.STALE_ISOLATED,
                        cancel_tombstone=True,
                        error=str(reg.get("reason", "rejected")),
                        completed_at=timestamp(),
                    )
                    _settle_connection(state, room, "neon", "idle")
                return reg

            # Failure path: ambiguous new-conversation failure MUST hold delivery_unknown lane just like normal dispatch!
            err_msg = (error or "join failed")[:500]
            if delivery_unknown:
                jr.update(
                    status="delivery_unknown",
                    execution_state=ExecutionState.DELIVERY_UNKNOWN,
                    had_delivery_unknown=True,
                    cancel_tombstone=True,
                    error=err_msg,
                    completed_at=timestamp(),
                )
                _bump_and_taint_session(room, "neon", f"join_delivery_unknown:{err_msg[:80]}")
                room["delivery_unknown_lanes"]["neon"] = {
                    "join_request_id": join_request_id,
                    "attempt_id": jr.get("attempt_id"),
                    "recorded_at": timestamp(),
                    "reason": err_msg,
                    "from_restart": False,
                }
                _settle_connection(state, room, "neon", "error")
                _audit(bundle, "delivery_unknown", {
                    "kind": "join_request",
                    "join_request_id": join_request_id,
                    "attempt_id": jr.get("attempt_id"),
                    "error": err_msg,
                })
                return {"ok": True, "status": "delivery_unknown", "join_request_id": join_request_id}

            jr.update(
                status="failed",
                execution_state=ExecutionState.FAILED,
                error=err_msg,
                completed_at=timestamp(),
            )
            _settle_connection(state, room, "neon", "error")
            _audit(bundle, "join_failed", {
                "join_request_id": join_request_id,
                "attempt_id": jr.get("attempt_id"),
                "error": err_msg,
                "delivery_unknown": False,
            })
            return {"ok": True, "status": "failed", "join_request_id": join_request_id}

    def get_join_request(self, join_request_id: str) -> dict:
        return self._read_normalized()["join_requests"][join_request_id]

    def reap_stale_dispatching_intents(
        self,
        timeout_sec: float = 60.0,
        *,
        now_utc: str | None = None,
    ) -> list[dict]:
        """Promote live `dispatching` jobs AND join requests without timely ACK to delivery_unknown (Round4 P1-5/P1-6)."""
        now_dt = _parse_iso_dt(now_utc) or datetime.now(UTC)
        reaped: list[dict] = []
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            for job in state["dispatches"].values():
                if job["status"] != "dispatching" or job.get("is_simulated"):
                    continue
                persisted_at = job.get("dispatch_intent_persisted_at") or job.get("created_at")
                started_dt = _parse_iso_dt(persisted_at)
                if started_dt is None:
                    continue
                elapsed = (now_dt - started_dt).total_seconds()
                if elapsed <= timeout_sec:
                    continue
                rid = job["room_id"]
                bundle = state["rooms"][rid]
                room = bundle["room"]
                reason = f"dispatch_ack_timeout>{timeout_sec}s"
                job.update(
                    status="delivery_unknown",
                    execution_state=ExecutionState.DELIVERY_UNKNOWN,
                    had_delivery_unknown=True,
                    cancel_tombstone=True,
                    error=reason,
                )
                _bump_and_taint_session(room, job["target"], reason)
                room["delivery_unknown_lanes"].setdefault(
                    job["target"],
                    {
                        "dispatch_id": job["dispatch_id"],
                        "attempt_id": job.get("attempt_id"),
                        "recorded_at": timestamp(),
                        "reason": reason,
                        "from_restart": False,
                    },
                )
                _settle_connection(state, room, job["target"], "error")
                _audit(bundle, "dispatch_ack_timeout_delivery_unknown", {
                    "dispatch_id": job["dispatch_id"],
                    "attempt_id": job.get("attempt_id"),
                    "target": job["target"],
                    "elapsed_sec": round(elapsed, 2),
                    "timeout_sec": timeout_sec,
                })
                reaped.append({"room_id": rid, "dispatch_id": job["dispatch_id"], "target": job["target"]})

            for jr in state["join_requests"].values():
                if jr["status"] != "dispatching":
                    continue
                persisted_at = jr.get("dispatch_intent_persisted_at") or jr.get("created_at")
                started_dt = _parse_iso_dt(persisted_at)
                if started_dt is None:
                    continue
                elapsed = (now_dt - started_dt).total_seconds()
                if elapsed <= timeout_sec:
                    continue
                rid = jr["room_id"]
                bundle = state["rooms"][rid]
                room = bundle["room"]
                reason = f"join_ack_timeout>{timeout_sec}s"
                jr.update(
                    status="delivery_unknown",
                    execution_state=ExecutionState.DELIVERY_UNKNOWN,
                    had_delivery_unknown=True,
                    cancel_tombstone=True,
                    error=reason,
                )
                _bump_and_taint_session(room, "neon", reason)
                room["delivery_unknown_lanes"].setdefault(
                    "neon",
                    {
                        "join_request_id": jr["join_request_id"],
                        "attempt_id": jr.get("attempt_id"),
                        "recorded_at": timestamp(),
                        "reason": reason,
                        "from_restart": False,
                    },
                )
                _settle_connection(state, room, "neon", "error")
                _audit(bundle, "join_ack_timeout_delivery_unknown", {
                    "join_request_id": jr["join_request_id"],
                    "attempt_id": jr.get("attempt_id"),
                    "elapsed_sec": round(elapsed, 2),
                    "timeout_sec": timeout_sec,
                })
                reaped.append({"room_id": rid, "join_request_id": jr["join_request_id"], "target": "neon"})
        return reaped

    def authorize_dispatch_launch(
        self,
        dispatch_id: str,
        *,
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
    ) -> dict:
        """Final pre-launch authorization gate for Sidecar; settles unlaunched denials cleanly (Round4 P1-6/P2-2)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"].get(dispatch_id)
            if not job:
                return {"ok": False, "reason": "dispatch_not_found"}
            bundle = state["rooms"][job["room_id"]]
            room = bundle["room"]
            cur_epoch = int(room["room_epoch"])
            cur_gen = int((room.get("session_generation") or {}).get(job["target"], 0))
            if job["status"] != "dispatching":
                return {"ok": False, "reason": f"invalid_status:{job['status']}"}

            deny_reason: str | None = None
            defer_to_queued = False
            if room["stopped"] or room["quota_halted"]:
                deny_reason = str(room["halt_reason"] or "room_stopped")
            elif room.get("ui_disconnected_hold"):
                deny_reason = "ui_disconnected_hold"
                defer_to_queued = True
            elif job.get("stop_requested") or job.get("cancel_tombstone"):
                deny_reason = "dispatch_cancelled"
            elif job.get("had_delivery_unknown") or job["target"] in (room.get("delivery_unknown_lanes") or {}):
                deny_reason = "delivery_unknown_lane"
            elif int(job.get("room_epoch", 0)) != cur_epoch:
                deny_reason = "epoch_mismatch"
            elif expected_epoch is not None and int(expected_epoch) != cur_epoch:
                deny_reason = "expected_epoch_mismatch"
            elif expected_generation is not None and int(expected_generation) != cur_gen:
                deny_reason = "session_generation_mismatch"
            elif with_staleness(job, room)["is_stale"]:
                deny_reason = "stale_revision"

            if deny_reason is not None:
                # Round4 P2-2: Server explicitly denied launch BEFORE external process started -> do NOT leave
                # `dispatching` dangling to falsely escalate into delivery_unknown!
                if defer_to_queued:
                    job.update(
                        status="queued",
                        execution_state=ExecutionState.QUEUED,
                        dispatch_intent_persisted_at=None,
                    )
                else:
                    job.update(
                        status="cancelled" if deny_reason == "stale_revision" else "stopped_before_start",
                        execution_state=(
                            ExecutionState.STALE_ISOLATED
                            if deny_reason == "stale_revision"
                            else ExecutionState.CANCELLED
                        ),
                        cancel_tombstone=True,
                        completed_at=timestamp(),
                    )
                _settle_connection(state, room, job["target"], "idle")
                _audit(bundle, "dispatch_launch_denied_before_start", {
                    "dispatch_id": dispatch_id,
                    "attempt_id": job.get("attempt_id"),
                    "target": job["target"],
                    "reason": deny_reason,
                    "deferred_to_queued": defer_to_queued,
                })
                return {"ok": False, "reason": deny_reason}

            job["launch_authorized_at"] = timestamp()
            _audit(bundle, "dispatch_launch_authorized", {
                "dispatch_id": dispatch_id,
                "attempt_id": job.get("attempt_id"),
                "target": job["target"],
                "room_epoch": cur_epoch,
                "session_generation": cur_gen,
            })
            return {"ok": True, "dispatch_id": dispatch_id, "room_epoch": cur_epoch, "session_generation": cur_gen}

    def claim_next_direct_dispatch(
        self,
        *,
        target: str = "codex",
        allowed_dispatch_ids: set[str] | None = None,
        skip_rooms: set[str] | None = None,
        metadata: dict | None = None,
    ) -> dict | None:
        """Atomically isolate superseded stale direct dispatches and claim the next eligible one (Round4 P1-9/P2-1)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            for job in state["dispatches"].values():
                if job["status"] != "queued" or job["target"] != target:
                    continue
                if allowed_dispatch_ids is not None and job["dispatch_id"] not in allowed_dispatch_ids:
                    continue
                rid = job["room_id"]
                bundle = state["rooms"][rid]
                room = bundle["room"]

                # Permanently isolate superseded / stale / tombstoned queued direct dispatches so they NEVER block other work!
                if (
                    job.get("cancel_tombstone")
                    or job.get("stop_requested")
                    or job.get("had_delivery_unknown")
                    or int(job.get("room_epoch", 0)) != int(room["room_epoch"])
                    or with_staleness(job, room)["is_stale"]
                ):
                    job.update(
                        status="cancelled",
                        execution_state=ExecutionState.STALE_ISOLATED,
                        cancel_tombstone=True,
                        completed_at=timestamp(),
                    )
                    _audit(bundle, "stale_queued_dispatch_isolated", {
                        "dispatch_id": job["dispatch_id"],
                        "target": target,
                        "context_revision": job["context_revision"],
                        "current_context_revision": room["active_context_revision"],
                    })
                    continue

                if (
                    room["stopped"]
                    or room["quota_halted"]
                    or room.get("ui_disconnected_hold")
                    or target in (room.get("delivery_unknown_lanes") or {})
                    or (skip_rooms is not None and rid in skip_rooms)
                ):
                    continue
                if not job.get("is_simulated") and any(
                    other["dispatch_id"] != job["dispatch_id"]
                    and other["target"] == target
                    and other["status"] == "dispatching"
                    and not other.get("is_simulated")
                    for other in _records(state, "dispatches", rid)
                ):
                    continue

                resolved_attempt = job.get("attempt_id") or new_id()
                merged_meta = dict(job.get("metadata") or {})
                if metadata:
                    merged_meta.update(metadata)
                job.update(
                    status="dispatching",
                    execution_state=ExecutionState.DISPATCHING,
                    attempt_id=resolved_attempt,
                    dispatch_intent_persisted_at=timestamp(),
                    metadata=merged_meta,
                )
                room["connection_state"][target] = "running"
                _audit(bundle, "dispatch_intent_persisted", {
                    "dispatch_id": job["dispatch_id"],
                    "target": target,
                    "attempt_id": resolved_attempt,
                    "room_epoch": room["room_epoch"],
                    **version_of(job),
                })
                return dict(job)
            return None

    def mark_dispatch_cancelled_before_start(
        self,
        dispatch_id: str,
        *,
        reason: str = "aborted_before_spawn",
        attempt_id: str | None = None,
    ) -> dict:
        """Persistently settle a dispatch definitively cancelled before external spawn (Round4 P2-1)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"][dispatch_id]
            bundle = state["rooms"][job["room_id"]]
            room = bundle["room"]
            if job["status"] in ("queued", "dispatching", "running"):
                job.update(
                    status="stopped_before_start",
                    execution_state=ExecutionState.CANCELLED,
                    cancel_tombstone=True,
                    completed_at=timestamp(),
                    error=reason,
                )
                if attempt_id and not job.get("attempt_id"):
                    job["attempt_id"] = attempt_id
                _settle_connection(state, room, job["target"], "idle")
                _audit(bundle, "dispatch_cancelled_before_start", {
                    "dispatch_id": dispatch_id,
                    "attempt_id": job.get("attempt_id"),
                    "target": job["target"],
                    "reason": reason,
                })
            return job

    def mark_dispatch_dispatching(self, dispatch_id: str, *, attempt_id: str | None = None,
                                  metadata: dict | None = None) -> dict:
        """Persist outbound dispatch intent to disk BEFORE invoking external transport (P1-5)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"][dispatch_id]
            bundle = state["rooms"][job["room_id"]]
            room = bundle["room"]
            has_other_unconfirmed = any(
                other["dispatch_id"] != dispatch_id
                and other["target"] == job["target"]
                and other["status"] == "dispatching"
                and not other.get("is_simulated")
                for other in _records(state, "dispatches", job["room_id"])
            )
            if job["target"] == "neon" and not job.get("is_simulated"):
                has_other_unconfirmed = has_other_unconfirmed or any(
                    jr["status"] == "dispatching"
                    for jr in _records(state, "join_requests", job["room_id"])
                )
            if (
                job["status"] != "queued"
                or room["stopped"]
                or room["quota_halted"]
                or room.get("ui_disconnected_hold")
                or job.get("cancel_tombstone")
                or job.get("had_delivery_unknown")
                or int(job.get("room_epoch", 0)) != int(room["room_epoch"])
                or with_staleness(job, room)["is_stale"]
                or job["target"] in (room.get("delivery_unknown_lanes") or {})
                or (not job.get("is_simulated") and has_other_unconfirmed)
            ):
                raise ValueError("dispatch is not available to dispatch")
            resolved_attempt = attempt_id or job.get("attempt_id") or new_id()
            merged_meta = dict(job.get("metadata") or {})
            if metadata:
                merged_meta.update(metadata)
            job.update(
                status="dispatching",
                execution_state=ExecutionState.DISPATCHING,
                attempt_id=resolved_attempt,
                dispatch_intent_persisted_at=timestamp(),
                metadata=merged_meta,
            )
            room["connection_state"][job["target"]] = "running"
            _audit(bundle, "dispatch_intent_persisted", {
                "dispatch_id": dispatch_id,
                "target": job["target"],
                "attempt_id": resolved_attempt,
                "room_epoch": room["room_epoch"],
                **version_of(job),
            })
            return job

    def mark_dispatch_running(self, dispatch_id: str, host_accepted_at: str | None = None,
                              model_started_at: str | None = None, metadata: dict | None = None) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"][dispatch_id]
            bundle = state["rooms"][job["room_id"]]
            room = bundle["room"]
            if (
                job["status"] not in ("queued", "dispatching")
                or room["stopped"]
                or room["quota_halted"]
                or job.get("cancel_tombstone")
                or job.get("had_delivery_unknown")
                or int(job.get("room_epoch", 0)) != int(room["room_epoch"])
            ):
                raise ValueError("dispatch is not available to start")
            merged_meta = dict(job.get("metadata") or {})
            if metadata:
                merged_meta.update(metadata)
            job.update(
                status="running",
                execution_state=ExecutionState.RUNNING,
                attempt_id=job.get("attempt_id") or new_id(),
                host_accepted_at=host_accepted_at,
                model_started_at=model_started_at,
                metadata=merged_meta,
            )
            room["connection_state"][job["target"]] = "running"
            # Audit receipt time is distinct from an observed host/model timestamp.
            for event, observed_at in (("host_accepted", host_accepted_at), ("model_started", model_started_at)):
                _audit(bundle, event, {"dispatch_id": dispatch_id, "observed_at": observed_at,
                                      "observed": observed_at is not None})
            return job

    def is_dispatch_active_for_failure(self, dispatch_id: str, *, attempt_id: str | None = None) -> bool:
        """Check whether a dispatch is still active in the room's current epoch (Round4 P1-7)."""
        state = self._read_normalized()
        job = state["dispatches"].get(dispatch_id)
        if not job:
            return False
        room = state["rooms"][job["room_id"]]["room"]
        if job["status"] not in ("queued", "dispatching", "running", "delivery_unknown"):
            return False
        if job.get("cancel_tombstone") or job.get("stop_requested"):
            return False
        if int(job.get("room_epoch", 0)) != int(room["room_epoch"]):
            return False
        if attempt_id and job.get("attempt_id") and str(attempt_id) != str(job["attempt_id"]):
            return False
        return True

    def mark_dispatch_failed(self, dispatch_id: str, error: str, delivery_unknown: bool = False,
                             is_quota_error: bool = False, attempt_id: str | None = None) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"][dispatch_id]
            bundle = state["rooms"][job["room_id"]]
            room = bundle["room"]

            # Round4 P1-7: Duplicate or stale failure notifications for terminal/old-epoch/mismatched-attempt
            # dispatches MUST NOT re-halt a resumed room or cancel newer jobs!
            is_current_active = (
                job["status"] in ("queued", "dispatching", "running", "delivery_unknown")
                and not job.get("cancel_tombstone")
                and not job.get("stop_requested")
                and int(job.get("room_epoch", 0)) == int(room["room_epoch"])
                and (not attempt_id or not job.get("attempt_id") or str(attempt_id) == str(job["attempt_id"]))
            )
            if not is_current_active:
                _audit(bundle, "stale_or_duplicate_failure_ignored", {
                    "dispatch_id": dispatch_id,
                    "job_status": job["status"],
                    "job_epoch": job.get("room_epoch"),
                    "current_epoch": room["room_epoch"],
                    "attempt_id": attempt_id,
                    "job_attempt_id": job.get("attempt_id"),
                    "is_quota_error": bool(is_quota_error),
                    "error": error,
                })
                return job

            effective_unknown = bool(delivery_unknown) or bool(job.get("had_delivery_unknown"))
            new_status = "delivery_unknown" if delivery_unknown else "failed"
            job.update(
                status=new_status,
                execution_state=(ExecutionState.DELIVERY_UNKNOWN if delivery_unknown else ExecutionState.FAILED),
                had_delivery_unknown=effective_unknown,
                cancel_tombstone=True,
                error=error,
            )
            if attempt_id and not job.get("attempt_id"):
                job["attempt_id"] = attempt_id
            if delivery_unknown:
                # §3.2 / Round4 single-store: Atomically persist lane hold AND taint/rotate external session.
                _bump_and_taint_session(room, job["target"], f"dispatch_delivery_unknown:{error[:80]}")
                room["delivery_unknown_lanes"][job["target"]] = {
                    "dispatch_id": dispatch_id,
                    "attempt_id": job.get("attempt_id"),
                    "recorded_at": timestamp(),
                    "reason": error,
                    "from_restart": False,
                }
            _settle_connection(state, room, job["target"], "error")
            _audit(bundle, job["status"], {
                "dispatch_id": dispatch_id,
                "attempt_id": job.get("attempt_id"),
                "error": error,
                "had_delivery_unknown": effective_unknown,
            })
            if is_quota_error:
                self._halt_for_quota(state, job["room_id"], dispatch_id, error)
            return job

    def has_delivery_unknown(self, room_id: str, target: str | None = None) -> list[dict]:
        state = self._read_normalized()
        room = state["rooms"][room_id]["room"]
        lanes = room.get("delivery_unknown_lanes") or {}
        held: list[dict] = []
        seen_ids: set[str] = set()
        for lane_target, entry in lanes.items():
            if target is None or lane_target == target:
                did = str(entry.get("dispatch_id") or entry.get("request_id") or entry.get("join_request_id") or "")
                seen_ids.add(did)
                held.append({"target": lane_target, **entry})
        for job in _records(state, "dispatches", room_id):
            if job["status"] == "delivery_unknown" and (target is None or job["target"] == target):
                if job["dispatch_id"] not in seen_ids:
                    held.append({"target": job["target"], "dispatch_id": job["dispatch_id"], "reason": job.get("error", "")})
        if target in (None, "neon"):
            for jr in _records(state, "join_requests", room_id):
                if jr["status"] == "delivery_unknown" and jr["join_request_id"] not in seen_ids:
                    held.append({"target": "neon", "join_request_id": jr["join_request_id"], "reason": jr.get("error", "")})
        for review in _records(state, "reviews", room_id):
            if (
                review.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
                and (target is None or review["reviewer_id"] == target)
            ):
                if review["request_id"] not in seen_ids:
                    held.append({"target": review["reviewer_id"], "request_id": review["request_id"], "reason": review.get("rationale", "")})
        return held

    def resolve_delivery_unknown(
        self,
        room_id: str,
        target: str,
        *,
        resolution: str = "owner_confirmed",
        actor: str = "owner",
        actor_verification: str = "direct_controller",
    ) -> dict:
        """Explicitly clear a persistent delivery_unknown lane hold after reconciliation or Owner action (§3.2).

        Preserves immutable `had_delivery_unknown=True` and sets `cancel_tombstone=True` on resolved jobs/reviews/joins
        so late replies from those uncertain attempts can NEVER enter normal completion or trigger follow-ups (P1-3).
        """
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if actor != "owner":
                _audit(bundle, "delivery_unknown_resolve_blocked", {
                    "target": target,
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only"}
            removed = room["delivery_unknown_lanes"].pop(target, None)
            cleared_dispatches: list[str] = []
            cleared_joins: list[str] = []
            cleared_reviews: list[str] = []
            for job in _records(state, "dispatches", room_id):
                if job["target"] == target and (
                    job["status"] == "delivery_unknown"
                    or job.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
                    or (job["status"] == "dispatching" and job.get("had_delivery_unknown"))
                ):
                    job["status"] = "failed"
                    job["execution_state"] = ExecutionState.FAILED
                    job["had_delivery_unknown"] = True
                    job["cancel_tombstone"] = True
                    job["delivery_unknown_resolved_by"] = resolution
                    cleared_dispatches.append(job["dispatch_id"])
            if target == "neon":
                for jr in _records(state, "join_requests", room_id):
                    if (
                        jr["status"] == "delivery_unknown"
                        or jr.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
                        or (jr["status"] == "dispatching" and jr.get("had_delivery_unknown"))
                    ):
                        jr["status"] = "failed"
                        jr["execution_state"] = ExecutionState.FAILED
                        jr["had_delivery_unknown"] = True
                        jr["cancel_tombstone"] = True
                        jr["delivery_unknown_resolved_by"] = resolution
                        cleared_joins.append(jr["join_request_id"])
            for review in _records(state, "reviews", room_id):
                if review["reviewer_id"] == target and (
                    review.get("execution_state") == ExecutionState.DELIVERY_UNKNOWN
                ):
                    review["execution_state"] = ExecutionState.FAILED
                    review["had_delivery_unknown"] = True
                    review["cancel_tombstone"] = True
                    review["delivery_unknown_resolved_by"] = resolution
                    cleared_reviews.append(review["request_id"])
            _settle_connection(state, room, target, "idle")
            _audit(bundle, "delivery_unknown_resolved", {
                "target": target,
                "resolution": resolution,
                "actor": actor,
                "actor_verification": actor_verification,
                "previous_lane_hold": removed,
                "cleared_dispatches": cleared_dispatches,
                "cleared_joins": cleared_joins,
                "cleared_reviews": cleared_reviews,
            })
            return {
                "ok": True,
                "target": target,
                "cleared_lane": removed is not None,
                "cleared_dispatches": cleared_dispatches,
                "cleared_joins": cleared_joins,
                "cleared_reviews": cleared_reviews,
            }

    def configure_room_budget(
        self,
        room_id: str,
        *,
        max_auto_steps_per_turn: int | None = None,
        max_high_effort_per_turn: int | None = None,
        max_total_auto_calls: int | None = None,
    ) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            room = state["rooms"][room_id]["room"]
            budget = room["room_budget"]
            if max_auto_steps_per_turn is not None:
                if max_auto_steps_per_turn < 0:
                    raise ValueError("negative budget")
                budget["max_auto_steps_per_turn"] = int(max_auto_steps_per_turn)
            if max_high_effort_per_turn is not None:
                if max_high_effort_per_turn < 0:
                    raise ValueError("negative budget")
                budget["max_high_effort_per_turn"] = int(max_high_effort_per_turn)
            if max_total_auto_calls is not None:
                if max_total_auto_calls < 0:
                    raise ValueError("negative budget")
                budget["max_total_auto_calls"] = int(max_total_auto_calls)
            budget["explicitly_configured"] = True
            budget["budget_migration_version"] = 2
            return dict(budget)

    def reserve_auto_budget(
        self,
        room_id: str,
        kind: str,
        *,
        target: str | None = None,
        is_high_effort: bool = False,
        attempt_id: str | None = None,
        reasoning_effort: str | None = None,
    ) -> dict:
        """Mandatory pre-dispatch enforcement gate (§3.1): checks stop, UI hold, delivery_unknown, and persistent budget."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "stopped"}
            if room.get("ui_disconnected_hold"):
                _audit(bundle, "auto_dispatch_blocked", {"kind": kind, "reason": "ui_disconnected_hold"})
                return {"ok": False, "reason": "ui_disconnected_hold"}
            if target is not None and target in (room.get("delivery_unknown_lanes") or {}):
                _audit(bundle, "auto_dispatch_blocked", {"kind": kind, "target": target, "reason": f"delivery_unknown_lane:{target}"})
                return {"ok": False, "reason": f"delivery_unknown_lane:{target}"}

            budget = room["room_budget"]
            usage = room["room_budget_usage"]
            if int(usage["total_auto_calls"]) >= int(budget["max_total_auto_calls"]):
                _audit(bundle, "budget_exhausted", {"kind": kind, "reason": "budget_total_exhausted", "usage": dict(usage), "budget": dict(budget)})
                return {"ok": False, "reason": "budget_total_exhausted"}
            if int(usage["auto_steps_used"]) >= int(budget["max_auto_steps_per_turn"]):
                _audit(bundle, "budget_exhausted", {"kind": kind, "reason": "budget_turn_steps_exhausted", "usage": dict(usage), "budget": dict(budget)})
                return {"ok": False, "reason": "budget_turn_steps_exhausted"}
            if is_high_effort and int(usage["high_effort_used"]) >= int(budget["max_high_effort_per_turn"]):
                _audit(bundle, "budget_exhausted", {"kind": kind, "reason": "budget_high_effort_exhausted", "usage": dict(usage), "budget": dict(budget)})
                return {"ok": False, "reason": "budget_high_effort_exhausted"}

            resolved_attempt = attempt_id or new_id()
            usage["auto_steps_used"] = int(usage["auto_steps_used"]) + 1
            usage["total_auto_calls"] = int(usage["total_auto_calls"]) + 1
            if is_high_effort:
                usage["high_effort_used"] = int(usage["high_effort_used"]) + 1
            _audit(bundle, "budget_reserved", {
                "kind": kind,
                "target": target,
                "attempt_id": resolved_attempt,
                "reasoning_effort": reasoning_effort,
                "is_high_effort": is_high_effort,
                "usage": dict(usage),
                "budget": dict(budget),
            })
            return {"ok": True, "attempt_id": resolved_attempt, "usage": dict(usage), "budget": dict(budget)}

    def hold_for_ui_disconnect(self, room_id: str, reason: str = "ui_heartbeat_expired") -> dict:
        """Hold subsequent automated dispatches on UI disconnect (§3.1); reconnect alone never clears this."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if not room.get("ui_disconnected_hold"):
                room["ui_disconnected_hold"] = True
                room["ui_hold_reason"] = reason
                _audit(bundle, "ui_disconnected_hold", {"reason": reason})
            return room

    def clear_ui_disconnect_hold(
        self,
        room_id: str,
        *,
        actor: str = "owner",
        actor_verification: str = "direct_controller",
    ) -> dict:
        """Clear UI-disconnect hold only via explicit Owner action."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if actor != "owner":
                _audit(bundle, "ui_hold_clear_blocked", {
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only"}
            was_held = bool(room.get("ui_disconnected_hold"))
            room["ui_disconnected_hold"] = False
            room["ui_hold_reason"] = None
            if was_held:
                _audit(bundle, "ui_hold_cleared", {
                    "actor": actor,
                    "actor_verification": actor_verification,
                })
            return {"ok": True, "was_held": was_held, "room": room}

    def can_execute_review(self, request_id: str, expected_epoch: int) -> bool:
        """Atomic safety check called inside the short ProcessRegistry launch gate (F01/F02/P1-3)."""
        state = self._read_normalized()
        review = state["reviews"].get(request_id)
        if not review:
            return False
        bundle = state["rooms"][review["room_id"]]
        room = bundle["room"]
        delib = ensure_deliberation_defaults(bundle)
        artifact = state["artifacts"].get(review.get("lead_artifact_id", ""))
        source_job = state["dispatches"].get(artifact["dispatch_id"]) if artifact else None
        return (
            review["status"] == ReviewStatus.REVIEWING
            and not room["stopped"]
            and not room["quota_halted"]
            and not room.get("ui_disconnected_hold")
            and not delib.get("silence_brake_active")
            # Round 3 New P1-1: A reservation claimed BEFORE a silence_brake MUST stay permanently blocked even after release!
            and int(review.get("claimed_brake_generation", 0)) == int(delib.get("silence_brake_generation", 0))
            and review["reviewer_id"] not in (room.get("delivery_unknown_lanes") or {})
            and not review.get("stop_requested")
            and not review.get("cancel_tombstone")
            and not review.get("had_delivery_unknown")
            and int(room["room_epoch"]) == int(expected_epoch)
            and int(review.get("room_epoch", 0)) == int(expected_epoch)
            and not with_staleness(review, room)["is_stale"]
            and artifact is not None
            and artifact.get("accepted_into_current_view") is True
            and not with_staleness(artifact, room)["is_stale"]
            and (source_job is None or not source_job.get("had_delivery_unknown"))
        )

    def can_execute_dispatch(self, dispatch_id: str, expected_epoch: int) -> bool:
        """Atomic safety check called inside the short ProcessRegistry launch gate (F01/F02/P1-3)."""
        state = self._read_normalized()
        job = state["dispatches"].get(dispatch_id)
        if not job:
            return False
        room = state["rooms"][job["room_id"]]["room"]
        return (
            job["status"] in ("dispatching", "running")
            and not room["stopped"]
            and not room["quota_halted"]
            and not room.get("ui_disconnected_hold")
            and job["target"] not in (room.get("delivery_unknown_lanes") or {})
            and not job.get("stop_requested")
            and not job.get("cancel_tombstone")
            and not job.get("had_delivery_unknown")
            and int(room["room_epoch"]) == int(expected_epoch)
            and int(job.get("room_epoch", 0)) == int(expected_epoch)
            and not with_staleness(job, room)["is_stale"]
        )

    def post_lead_response(self, room_id: str, dispatch_id: str, content: str, speaker: str = "neon",
                           is_simulated: bool = False, usage_observable: dict | None = None) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            job = state["dispatches"][dispatch_id]
            if room_id != job["room_id"]:
                raise ValueError("dispatch belongs to another room")
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if "artifact_id" in job:
                artifact = state["artifacts"][job["artifact_id"]]
                return {"artifact": with_staleness(artifact, room), "auto_review_request": None, "deduped": True}

            # A direct Codex job keeps its bound recipient even with the default speaker argument.
            if job["kind"] == "direct_codex":
                speaker = job["target"]
            if speaker not in AGENTS:
                raise ValueError("unknown speaker")

            prev_status = job["status"]
            was_delivery_unknown = (prev_status == "delivery_unknown") or bool(job.get("had_delivery_unknown"))
            accepted_view, full_reasons = _evaluate_acceptance(job, room, check_stale=True)
            if was_delivery_unknown and "delivery_unknown_origin" not in full_reasons:
                full_reasons = list(full_reasons) + ["delivery_unknown_origin"]
                accepted_view = False
            stop_reasons = [r for r in full_reasons if r not in ("stale_revision", "delivery_unknown_origin")]
            arrived_after_stop = bool(stop_reasons)

            artifact = Artifact(
                **version_of(job),
                dispatch_id=dispatch_id,
                speaker=speaker,
                content=content,
                is_simulated=is_simulated or job["is_simulated"],
                usage_observable=usage_observable,
                arrived_after_stop=arrived_after_stop,
                room_epoch=int(job.get("room_epoch", 0)),
                input_cutoff_seq=int(job.get("input_cutoff_seq", job["context_revision"])),
                accepted_into_current_view=accepted_view,
                isolation_reasons=full_reasons,
            ).to_dict()
            state["artifacts"][artifact["artifact_id"]] = artifact

            if prev_status == "quarantined_after_restart" or (was_delivery_unknown and prev_status in ("failed", "delivery_unknown")):
                job.update(
                    artifact_id=artifact["artifact_id"],
                    completed_at=artifact["created_at"],
                    execution_state=ExecutionState.STALE_ISOLATED,
                    had_delivery_unknown=bool(job.get("had_delivery_unknown")) or was_delivery_unknown,
                )
            else:
                job.update(
                    status="completed",
                    execution_state=(ExecutionState.COMPLETED if accepted_view else ExecutionState.STALE_ISOLATED),
                    artifact_id=artifact["artifact_id"],
                    completed_at=artifact["created_at"],
                )

            _settle_connection(state, room, job["target"], "idle")
            if speaker != job["target"]:
                _settle_connection(state, room, speaker, "idle")

            delib = ensure_deliberation_defaults(bundle)
            latency_ms: int | None = None
            start_dt = parse_iso_utc(job.get("model_started_at") or job.get("created_at"))
            end_dt = parse_iso_utc(artifact.get("created_at"))
            if start_dt is not None and end_dt is not None:
                latency_ms = max(0, int((end_dt - start_dt).total_seconds() * 1000))

            if accepted_view:
                raw_delivered_triggers = job.get("delivered_triggers")
                delivered_triggers = raw_delivered_triggers if isinstance(raw_delivered_triggers, list) else None
                parent_trigger_id, reflex_obs = observe_ai_turn_reflex(
                    timeline_events=delib["timeline_events"],
                    actor_id=speaker,
                    content=content,
                    stance=NonverbalStance.PROCEED.value,
                    room_epoch=int(artifact["room_epoch"]),
                    is_simulated=bool(artifact["is_simulated"]),
                    delivered_triggers=delivered_triggers,
                    dispatch_input_event_id=job.get("input_event_id"),
                )
            else:
                parent_trigger_id = None
                reflex_obs = None

            append_timeline_event(
                bundle,
                layer=InfoLayer.AI_INTERP.value,
                event_type=TimelineEventType.AI_TURN.value,
                actor_id=speaker,
                content=content,
                stance=NonverbalStance.PROCEED.value,
                parent_trigger_id=parent_trigger_id,
                source_record_id=artifact["artifact_id"],
                is_simulated=bool(artifact["is_simulated"]),
                accepted_into_current_view=accepted_view,
                isolation_reasons=full_reasons,
                latency_ms=latency_ms,
                reflex_observation=reflex_obs,
                room_epoch_override=int(artifact["room_epoch"]),
                context_revision_override=int(artifact["context_revision"]),
                board_revision_override=int(artifact["board_revision"]),
            )

            audit_payload = {
                "dispatch_id": dispatch_id,
                "artifact_id": artifact["artifact_id"],
                "accepted_into_current_view": accepted_view,
            }
            if full_reasons:
                audit_payload["isolation_reasons"] = full_reasons
            _audit(bundle, "result_posted", audit_payload)
            if not accepted_view:
                _audit(bundle, "late_result_isolated", {
                    "kind": "lead_response",
                    "dispatch_id": dispatch_id,
                    "artifact_id": artifact["artifact_id"],
                    "reasons": full_reasons,
                })

            # P1-3: Separate history preservation from new automated follow-up dispatch.
            # Stale / delivery_unknown / stopped / old-epoch artifacts are preserved in history
            # (`artifacts`) but NEVER trigger new automated Codex reviews.
            result = {"artifact": with_staleness(artifact, room), "auto_review_request": None, "deduped": False}
            if (
                job["kind"] == "lead_turn"
                and speaker == "neon"
                and accepted_view
            ):
                queued = self._enqueue(state, artifact, "codex")
                result.update(auto_review_request=queued["review"] if queued["created"] else None,
                              deduped=queued["deduped"])
            return result

    def _enqueue(
        self,
        state: dict,
        artifact: dict,
        reviewer_id: str,
        *,
        allow_stale: bool = False,
        ignore_silence_brake: bool = False,
        allow_retry_after_brake: bool = False,
    ) -> dict:
        room_id = artifact["room_id"]
        bundle = state["rooms"][room_id]
        room = bundle["room"]
        delib = ensure_deliberation_defaults(bundle)
        if not ignore_silence_brake and delib.get("silence_brake_active"):
            _audit(bundle, "review_skipped_silence_brake", {
                "artifact_id": artifact["artifact_id"],
                "reviewer_id": reviewer_id,
                "reason": delib.get("silence_brake_reason"),
            })
            return {"review": None, "created": False, "deduped": False}
        base_key = ":".join((room_id, str(artifact["context_revision"]), str(artifact["board_revision"]),
                             artifact["artifact_id"], reviewer_id, self.policy_version))
        key = base_key
        brake_cancelled_count = 0
        for review in _records(state, "reviews", room_id):
            rkey = review["dedupe_key"]
            if rkey == base_key or rkey.startswith(base_key + ":after_brake:"):
                if (
                    allow_retry_after_brake
                    and review["status"] == ReviewStatus.CANCELLED
                    and review.get("cancelled_by_silence_brake")
                ):
                    brake_cancelled_count += 1
                    continue
                _audit(bundle, "review_deduped", {"request_id": review["request_id"], "dedupe_key": rkey})
                return {"review": with_staleness(review, room), "created": False, "deduped": True}
        if allow_retry_after_brake and brake_cancelled_count > 0:
            key = f"{base_key}:after_brake:{brake_cancelled_count}"
        job = state["dispatches"][artifact["dispatch_id"]]
        is_stale = with_staleness(artifact, room)["is_stale"]
        if (
            room["stopped"]
            or room["quota_halted"]
            or room.get("ui_disconnected_hold")
            or artifact["arrived_after_stop"]
            or (not allow_stale and (not artifact.get("accepted_into_current_view", False) or is_stale))
            or int(artifact.get("room_epoch", 0)) != int(room["room_epoch"])
            or job.get("cancel_tombstone")
            or job.get("had_delivery_unknown")
            or job["status"] in ("stopped_before_start", "quarantined_after_restart", "delivery_unknown")
            or job["kind"] != "lead_turn"
            or artifact["speaker"] != "neon"
            or room["auto_review_count"] >= room["max_auto_reviews"]
        ):
            return {"review": None, "created": False, "deduped": False}
        review = ReviewRecord(
            **version_of(artifact),
            lead_artifact_id=artifact["artifact_id"],
            reviewer_id=reviewer_id,
            policy_version=self.policy_version,
            dedupe_key=key,
            is_simulated=artifact["is_simulated"],
            room_epoch=int(room["room_epoch"]),
            input_cutoff_seq=int(artifact.get("input_cutoff_seq", artifact["context_revision"])),
        ).to_dict()
        state["reviews"][review["request_id"]] = review
        room["auto_review_count"] += 1
        _audit(bundle, "review_queued", {
            "request_id": review["request_id"],
            "dedupe_key": key,
            "room_epoch": room["room_epoch"],
        })
        return {"review": with_staleness(review, room), "created": True, "deduped": False}

    def enqueue_manual_review_check(self, room_id: str, lead_artifact_id: str,
                                    reviewer_id: str = "codex") -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            delib = ensure_deliberation_defaults(bundle)
            # P2-2: Reject manual review cleanly during active silence_brake so no orphaned or dedupe-poisoned queue forms.
            if delib.get("silence_brake_active"):
                _audit(bundle, "manual_review_blocked_silence_brake", {
                    "lead_artifact_id": lead_artifact_id,
                    "reviewer_id": reviewer_id,
                    "reason": delib.get("silence_brake_reason"),
                })
                return {
                    "ok": False,
                    "reason": "silence_brake_active",
                    "review": None,
                    "created": False,
                    "deduped": False,
                }
            artifact = state["artifacts"][lead_artifact_id]
            if artifact["room_id"] != room_id:
                raise ValueError("artifact belongs to another room")
            return self._enqueue(state, artifact, reviewer_id, allow_retry_after_brake=True)

    def _claim_review_in_state(
        self,
        state: dict,
        reviewer_id: str,
        *,
        reserve_budget: bool,
        reasoning_effort: str | None = None,
        is_high_effort: bool = False,
        skip_rooms: set[str] | None = None,
    ) -> dict | None:
        # JSON object insertion order preserves enqueue order across rooms and restarts.
        reviews = [r for r in state["reviews"].values() if r["reviewer_id"] == reviewer_id]
        if any(r["status"] == "reviewing" and not r.get("cancel_tombstone") for r in reviews):
            return None
        for review in reviews:
            if review["status"] != "queued":
                continue
            bundle = state["rooms"][review["room_id"]]
            room = bundle["room"]
            artifact = state["artifacts"].get(review.get("lead_artifact_id", ""))
            source_job = state["dispatches"].get(artifact["dispatch_id"]) if artifact else None

            # P1-3: Permanently isolate queued reviews whose epoch, revision, source artifact,
            # or source dispatch is stale / cancelled / delivery_unknown so they never advance.
            invalid_reasons: list[str] = []
            if review.get("cancel_tombstone") or review.get("stop_requested"):
                invalid_reasons.append("cancel_tombstone")
            if review.get("had_delivery_unknown"):
                invalid_reasons.append("delivery_unknown_origin")
            if int(review.get("room_epoch", 0)) != int(room["room_epoch"]):
                invalid_reasons.append("epoch_mismatch")
            if with_staleness(review, room)["is_stale"]:
                invalid_reasons.append("stale_revision")
            if artifact is None or artifact.get("accepted_into_current_view") is not True:
                invalid_reasons.append("unaccepted_source_artifact")
            elif with_staleness(artifact, room)["is_stale"]:
                invalid_reasons.append("stale_source_artifact")
            if source_job is not None and (source_job.get("had_delivery_unknown") or source_job.get("cancel_tombstone")):
                invalid_reasons.append("invalid_source_dispatch")

            if invalid_reasons:
                review.update(
                    status=ReviewStatus.CANCELLED,
                    execution_state=ExecutionState.STALE_ISOLATED,
                    cancel_tombstone=True,
                    accepted_into_current_view=False,
                    isolation_reasons=invalid_reasons,
                    completed_at=timestamp(),
                )
                _audit(bundle, "queued_review_isolated", {
                    "request_id": review["request_id"],
                    "reasons": invalid_reasons,
                })
                continue

            # Temporary room-level holds skip this room without blocking other rooms.
            delib = ensure_deliberation_defaults(bundle)
            if (
                room["stopped"]
                or room["quota_halted"]
                or room.get("ui_disconnected_hold")
                or delib.get("silence_brake_active")
                or reviewer_id in (room.get("delivery_unknown_lanes") or {})
                or (skip_rooms is not None and review["room_id"] in skip_rooms)
            ):
                continue

            if reserve_budget:
                budget = room["room_budget"]
                usage = room["room_budget_usage"]
                exhausted_reason: str | None = None
                if int(usage["total_auto_calls"]) >= int(budget["max_total_auto_calls"]):
                    exhausted_reason = "budget_total_exhausted"
                elif int(usage["auto_steps_used"]) >= int(budget["max_auto_steps_per_turn"]):
                    exhausted_reason = "budget_turn_steps_exhausted"
                elif is_high_effort and int(usage["high_effort_used"]) >= int(budget["max_high_effort_per_turn"]):
                    exhausted_reason = "budget_high_effort_exhausted"

                if exhausted_reason is not None:
                    review.update(
                        status=ReviewStatus.CANCELLED,
                        execution_state=ExecutionState.CANCELLED,
                        stop_requested=True,
                        cancel_tombstone=True,
                        arrived_after_stop=True,
                        accepted_into_current_view=False,
                        isolation_reasons=[exhausted_reason],
                        completed_at=timestamp(),
                    )
                    _settle_connection(state, room, reviewer_id, "idle")
                    _audit(bundle, "budget_exhausted", {
                        "kind": "codex_auto_review",
                        "request_id": review["request_id"],
                        "reason": exhausted_reason,
                        "usage": dict(usage),
                        "budget": dict(budget),
                    })
                    return {
                        "outcome": "blocked",
                        "reason": exhausted_reason,
                        "review": with_staleness(review, room),
                    }

                attempt_id = new_id()
                usage["auto_steps_used"] = int(usage["auto_steps_used"]) + 1
                usage["total_auto_calls"] = int(usage["total_auto_calls"]) + 1
                if is_high_effort:
                    usage["high_effort_used"] = int(usage["high_effort_used"]) + 1
                review.update(
                    status=ReviewStatus.REVIEWING,
                    execution_state=ExecutionState.RUNNING,
                    started_at=timestamp(),
                    attempt_id=attempt_id,
                    reserved_effort=reasoning_effort,
                    reserved_is_high_effort=bool(is_high_effort),
                    claimed_brake_generation=int(delib.get("silence_brake_generation", 0)),
                )
                room["connection_state"][reviewer_id] = "running"
                _audit(bundle, "budget_reserved", {
                    "kind": "codex_auto_review",
                    "target": reviewer_id,
                    "request_id": review["request_id"],
                    "attempt_id": attempt_id,
                    "reasoning_effort": reasoning_effort,
                    "is_high_effort": bool(is_high_effort),
                    "usage": dict(usage),
                    "budget": dict(budget),
                })
                return {
                    "outcome": "claimed",
                    "review": with_staleness(review, room),
                    "attempt_id": attempt_id,
                    "reasoning_effort": reasoning_effort,
                    "is_high_effort": bool(is_high_effort),
                    "usage": dict(usage),
                    "budget": dict(budget),
                }

            attempt_id = review.get("attempt_id") or new_id()
            review.update(
                status=ReviewStatus.REVIEWING,
                execution_state=ExecutionState.RUNNING,
                started_at=timestamp(),
                attempt_id=attempt_id,
                claimed_brake_generation=int(delib.get("silence_brake_generation", 0)),
            )
            room["connection_state"][reviewer_id] = "running"
            return {"outcome": "claimed", "review": with_staleness(review, room), "attempt_id": attempt_id}
        return None

    def claim_next_review(self, reviewer_id: str = "codex") -> dict | None:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            res = self._claim_review_in_state(state, reviewer_id, reserve_budget=False)
            if not res or res.get("outcome") != "claimed":
                return None
            return res["review"]

    def claim_and_reserve_next_review(
        self,
        reviewer_id: str = "codex",
        *,
        reasoning_effort: str = "medium",
        is_high_effort: bool | None = None,
        skip_rooms: set[str] | None = None,
    ) -> dict | None:
        """Atomically claim the next eligible review AND reserve its auto budget in ONE transaction (P1-7/P2-5)."""
        high = (
            reasoning_effort in ("high", "xhigh", "max", "ultra")
            if is_high_effort is None
            else bool(is_high_effort)
        )
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return self._claim_review_in_state(
                state,
                reviewer_id,
                reserve_budget=True,
                reasoning_effort=reasoning_effort,
                is_high_effort=high,
                skip_rooms=skip_rooms,
            )

    def mark_review_delivery_unknown(
        self,
        request_id: str,
        reason: str,
        *,
        attempt_id: str | None = None,
        summary: str = "",
        usage_observable: dict | None = None,
    ) -> dict:
        """Mark an in-flight review as delivery_unknown and atomically hold lane & taint session (P1-6/Round4)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            review = state["reviews"][request_id]
            bundle = state["rooms"][review["room_id"]]
            room = bundle["room"]
            resolved_attempt = attempt_id or review.get("attempt_id")
            reasons = list(review.get("isolation_reasons") or [])
            if "delivery_unknown" not in reasons:
                reasons.append("delivery_unknown")
            review.update(
                status=ReviewStatus.FAILED,
                execution_state=ExecutionState.DELIVERY_UNKNOWN,
                had_delivery_unknown=True,
                cancel_tombstone=True,
                accepted_into_current_view=False,
                isolation_reasons=reasons,
                summary=summary or "Codex確認の送達結果が不明のため保留しました",
                rationale=reason,
                completed_at=timestamp(),
            )
            if usage_observable is not None:
                review["usage_observable"] = usage_observable
            if resolved_attempt:
                review["attempt_id"] = resolved_attempt
            _bump_and_taint_session(room, review["reviewer_id"], f"review_delivery_unknown:{reason[:80]}")
            room["delivery_unknown_lanes"][review["reviewer_id"]] = {
                "request_id": request_id,
                "attempt_id": resolved_attempt,
                "recorded_at": timestamp(),
                "reason": reason,
                "from_restart": False,
            }
            _settle_connection(state, room, review["reviewer_id"], "error")
            _audit(bundle, "delivery_unknown", {
                "kind": "review",
                "request_id": request_id,
                "attempt_id": resolved_attempt,
                "reviewer_id": review["reviewer_id"],
                "reason": reason,
            })
            return with_staleness(review, room)

    def mark_review_cancelled(
        self,
        request_id: str,
        reason: str = "stopped",
        *,
        attempt_id: str | None = None,
        delivery_unknown: bool = False,
    ) -> dict:
        """Close an aborted in-flight review cleanly; if locally killed after spawn, hold lane & taint session (Round2 P1-7/Round4)."""
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            review = state["reviews"][request_id]
            bundle = state["rooms"][review["room_id"]]
            room = bundle["room"]
            if review["status"] not in RESULT_STATUSES:
                delib = ensure_deliberation_defaults(bundle)
                was_brake_suppressed = (
                    not delivery_unknown
                    and (
                        bool(delib.get("silence_brake_active"))
                        or int(review.get("claimed_brake_generation", 0)) != int(delib.get("silence_brake_generation", 0))
                    )
                )
                reasons = [reason]
                if delivery_unknown and "delivery_unknown" not in reasons:
                    reasons.append("delivery_unknown")
                review.update(
                    status=ReviewStatus.CANCELLED,
                    execution_state=(
                        ExecutionState.DELIVERY_UNKNOWN if delivery_unknown else ExecutionState.CANCELLED
                    ),
                    stop_requested=True,
                    cancel_tombstone=True,
                    cancelled_by_silence_brake=bool(review.get("cancelled_by_silence_brake")) or was_brake_suppressed,
                    had_delivery_unknown=bool(review.get("had_delivery_unknown")) or bool(delivery_unknown),
                    arrived_after_stop=True,
                    accepted_into_current_view=False,
                    isolation_reasons=reasons,
                    completed_at=timestamp(),
                )
                if attempt_id and not review.get("attempt_id"):
                    review["attempt_id"] = attempt_id
                if delivery_unknown:
                    _bump_and_taint_session(room, review["reviewer_id"], f"aborted_after_spawn:{reason[:80]}")
                    room["delivery_unknown_lanes"][review["reviewer_id"]] = {
                        "request_id": request_id,
                        "attempt_id": review.get("attempt_id"),
                        "recorded_at": timestamp(),
                        "reason": f"aborted_after_spawn:{reason}",
                        "from_restart": False,
                    }
                _settle_connection(state, room, review["reviewer_id"], "error" if delivery_unknown else "idle")
                _audit(bundle, "review_cancelled_aborted", {
                    "request_id": request_id,
                    "attempt_id": review.get("attempt_id"),
                    "reason": reason,
                    "delivery_unknown": bool(delivery_unknown),
                })
            return with_staleness(review, room)

    def record_review_result(
        self,
        request_id: str,
        status: str,
        summary: str,
        rationale: str,
        evidence: list[str] | None = None,
        assumptions: list[str] | None = None,
        target_claim: str = "",
        is_simulated: bool = False,
        usage_observable: dict | None = None,
        is_quota_error: bool = False,
        scene_snapshot: dict | None = None,
        attempt_id: str | None = None,
        candidate_thread_id: str | None = None,
        started_session_generation: int | None = None,
    ) -> dict:
        """Atomically record review outcome AND settle external Codex thread registration/taint in ONE transaction (Round4 P1-4/P1-10)."""
        if status not in RESULT_STATUSES:
            raise ValueError("invalid review result status")
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            review = state["reviews"][request_id]
            bundle = state["rooms"][review["room_id"]]
            room = bundle["room"]
            accepted_view, isolation_reasons = _evaluate_acceptance(review, room, check_stale=True)
            hard_reasons = [r for r in isolation_reasons if r != "stale_revision"]
            effective_sim = bool(is_simulated) or bool(review["is_simulated"])

            if review["status"] == ReviewStatus.CANCELLED and review.get("execution_state") == ExecutionState.QUARANTINED_AFTER_RESTART:
                # Preserve restart quarantine tombstone; record isolated late payload in audit/history only.
                review["accepted_into_current_view"] = False
                review["isolation_reasons"] = isolation_reasons
                review["late_result_isolated"] = {
                    "recorded_at": timestamp(),
                    "attempt_id": attempt_id or review.get("attempt_id"),
                    "status": status,
                    "summary": summary,
                    "rationale": rationale,
                    "usage_observable": usage_observable,
                }
                _audit(bundle, "late_result_isolated", {
                    "kind": "review_result",
                    "request_id": request_id,
                    "attempt_id": attempt_id or review.get("attempt_id"),
                    "status": status,
                    "reasons": isolation_reasons,
                })
                return with_staleness(review, room)

            if review["status"] not in RESULT_STATUSES:
                stale_flag = with_staleness(review, room)["is_stale"]
                if attempt_id and not review.get("attempt_id"):
                    review["attempt_id"] = attempt_id
                review.update(
                    status=status,
                    execution_state=(
                        ExecutionState.STALE_ISOLATED
                        if not accepted_view
                        else (ExecutionState.FAILED if status == ReviewStatus.FAILED else ExecutionState.COMPLETED)
                    ),
                    summary=summary,
                    rationale=rationale,
                    evidence=evidence or [],
                    assumptions=assumptions or [],
                    target_claim=target_claim,
                    completed_at=timestamp(),
                    is_simulated=effective_sim,
                    usage_observable=usage_observable,
                    scene_snapshot=scene_snapshot,
                    arrived_after_stop=bool(hard_reasons),
                    accepted_into_current_view=accepted_view,
                    isolation_reasons=isolation_reasons,
                    is_stale=stale_flag,
                )
                _settle_connection(state, room, review["reviewer_id"], "idle")
                delib = ensure_deliberation_defaults(bundle)
                lead_evt = next(
                    (
                        evt
                        for evt in reversed(delib["timeline_events"])
                        if evt.get("source_record_id") == review.get("lead_artifact_id")
                    ),
                    None,
                )
                if status == ReviewStatus.OBJECTION_RAISED:
                    rev_stance = NonverbalStance.OBJECTION.value
                    rev_silence_phase = SilencePhase.NONE.value
                    rev_reflex_kind = ReflexKind.CROSS_OBJECTION.value
                elif status == ReviewStatus.WATCH_SILENT:
                    rev_stance = NonverbalStance.HOLD_SILENCE.value
                    rev_silence_phase = SilencePhase.MATURATION_SILENCE.value
                    rev_reflex_kind = ReflexKind.HELD_SILENCE.value
                elif status == ReviewStatus.INSUFFICIENT_EVIDENCE:
                    rev_stance = NonverbalStance.NEEDS_HUMAN.value
                    rev_silence_phase = SilencePhase.NONE.value
                    rev_reflex_kind = ReflexKind.HELD_SILENCE.value
                elif status == ReviewStatus.FAILED:
                    # P2-4: Failed audits MUST NOT be misclassified as PROCEEDED.
                    rev_stance = NonverbalStance.NEEDS_HUMAN.value
                    rev_silence_phase = SilencePhase.NONE.value
                    rev_reflex_kind = ReflexKind.AUDIT_FAILED.value
                else:
                    rev_stance = NonverbalStance.PROCEED.value
                    rev_silence_phase = SilencePhase.NONE.value
                    rev_reflex_kind = ReflexKind.PROCEEDED.value

                # Quarantine AI verbal self-explanation (`scene_snapshot.self_stance`) strictly as UNVERIFIED_SELF_REPORT.
                self_report = None
                if isinstance(scene_snapshot, dict):
                    stance_obj = scene_snapshot.get("self_stance") if isinstance(scene_snapshot.get("self_stance"), dict) else {}
                    reeval_obj = scene_snapshot.get("re_evaluation") if isinstance(scene_snapshot.get("re_evaluation"), dict) else {}
                    self_report = make_self_report_optional(
                        str(stance_obj.get("why_silent_or_speak") or ""),
                        extra={
                            "private_concern": stance_obj.get("private_concern"),
                            "trigger_hint": stance_obj.get("trigger_hint"),
                            "re_evaluation": reeval_obj or None,
                        },
                    )

                rev_latency_ms: int | None = None
                rev_start_dt = parse_iso_utc(review.get("started_at"))
                rev_end_dt = parse_iso_utc(review.get("completed_at"))
                if rev_start_dt is not None and rev_end_dt is not None:
                    rev_latency_ms = max(0, int((rev_end_dt - rev_start_dt).total_seconds() * 1000))

                rev_content = summary or rationale or str(status)
                if rationale and summary and rationale != summary:
                    rev_content = f"{summary}\n{rationale}"
                append_timeline_event(
                    bundle,
                    layer=InfoLayer.AI_INTERP.value,
                    event_type=TimelineEventType.CROSS_AUDIT.value,
                    actor_id=review["reviewer_id"],
                    content=rev_content,
                    stance=rev_stance,
                    silence_phase=rev_silence_phase,
                    silence_reason=summary if rev_silence_phase == SilencePhase.MATURATION_SILENCE.value else "",
                    parent_trigger_id=lead_evt["event_id"] if lead_evt else None,
                    source_record_id=request_id,
                    is_simulated=effective_sim,
                    accepted_into_current_view=accepted_view,
                    isolation_reasons=isolation_reasons,
                    latency_ms=rev_latency_ms,
                    reflex_observation={
                        "reflex_kind": rev_reflex_kind,
                        "trigger_event_id": lead_evt["event_id"] if lead_evt else None,
                        "trigger_event_type": TimelineEventType.AI_TURN.value if lead_evt else None,
                        "review_status": str(status),
                        "evidence_count": len(evidence or []),
                        "advisory_only": True,
                    } if accepted_view else None,
                    self_report_optional=self_report,
                    room_epoch_override=int(review.get("room_epoch", 0)),
                    context_revision_override=int(review["context_revision"]),
                    board_revision_override=int(review["board_revision"]),
                )

                audit_payload = {
                    "request_id": request_id,
                    "attempt_id": review.get("attempt_id"),
                    "status": status,
                    "accepted_into_current_view": accepted_view,
                }
                if isolation_reasons:
                    audit_payload["isolation_reasons"] = isolation_reasons
                _audit(bundle, "result_posted", audit_payload)

                # Round4 P1-4 / P1-10 / Spec §3.0: Atomic external thread settlement inside the same transaction.
                if accepted_view:
                    if not effective_sim and candidate_thread_id and status != ReviewStatus.FAILED:
                        cur_gen = int((room.get("session_generation") or {}).get("codex", 0))
                        if started_session_generation is not None and int(started_session_generation) != cur_gen:
                            # Concurrent direct Codex or uncertainty advanced generation -> block stale thread write!
                            _audit(bundle, "stale_generation_thread_update_blocked", {
                                "request_id": request_id,
                                "candidate_thread_id": str(candidate_thread_id),
                                "started_session_generation": started_session_generation,
                                "current_session_generation": cur_gen,
                            })
                        else:
                            reg = _register_external_session_in_state(
                                state,
                                room_id=review["room_id"],
                                lane="codex",
                                session_id=str(candidate_thread_id),
                                expected_epoch=int(room["room_epoch"]),
                                expected_generation=cur_gen,
                                attempt_id=review.get("attempt_id"),
                                method="codex_auto_review",
                            )
                            if not reg.get("ok"):
                                _audit(bundle, "late_thread_update_blocked", {
                                    "request_id": request_id,
                                    "candidate_thread_id": str(candidate_thread_id),
                                    "reason": reg.get("reason"),
                                })
                else:
                    _audit(bundle, "late_result_isolated", {
                        "kind": "review_result",
                        "request_id": request_id,
                        "attempt_id": review.get("attempt_id"),
                        "status": status,
                        "reasons": isolation_reasons,
                    })
                    if not effective_sim and candidate_thread_id:
                        _audit(bundle, "late_thread_update_blocked", {
                            "request_id": request_id,
                            "candidate_thread_id": str(candidate_thread_id),
                            "isolation_reasons": isolation_reasons,
                        })
                    # Inner Variable Valve (Spec §3.0): Only taint/rotate the external thread when isolation stems from
                    # real stop/delivery uncertainty (HARD_SESSION_TAINT_REASONS); clean stale_revision late replies
                    # preserve the warm external thread while keeping the fragment isolated from current view.
                    if not effective_sim and HARD_SESSION_TAINT_REASONS.intersection(isolation_reasons):
                        _bump_and_taint_session(room, "codex", "isolated_on_uncertain_session")

            if is_quota_error and not hard_reasons:
                self._halt_for_quota(state, review["room_id"], request_id, rationale or summary)
            return with_staleness(review, room)

    def adopt_artifact(self, room_id: str, artifact_id: str, title: str, content: str | None = None,
                       expected_board_revision: int | None = None, allow_stale: bool = False,
                       actor: str = "owner", actor_verification: str = "direct_controller") -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room, board = bundle["room"], bundle["board"]
            if room.get("experiment_mode"):
                _audit(bundle, "adopt_blocked", {
                    "artifact_id": artifact_id,
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "adopt_disabled_in_experiment_room",
                })
                return {"ok": False, "reason": "adopt_disabled_in_experiment_room"}
            if actor != "owner":
                _audit(bundle, "adopt_blocked", {
                    "artifact_id": artifact_id,
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only"}
            if expected_board_revision is not None and expected_board_revision != board["board_revision"]:
                return {"ok": False, "reason": "board_revision_mismatch"}
            artifact = state["artifacts"][artifact_id]
            if artifact["room_id"] != room_id:
                raise ValueError("artifact belongs to another room")
            if with_staleness(artifact, room)["is_stale"] and not allow_stale:
                return {"ok": False, "reason": "stale_artifact",
                        "artifact_context_revision": artifact["context_revision"],
                        "current_context_revision": room["active_context_revision"]}
            board["board_revision"] += 1
            room["board_revision"] = board["board_revision"]
            adoption_id = new_id()
            item = {"item_id": new_id(), "artifact_id": artifact_id, "adoption_id": adoption_id,
                    "title": title, "content": artifact["content"] if content is None else content,
                    "board_revision": board["board_revision"]}
            board["items"].append(item)
            board["adoption_records"].append({
                "adoption_id": adoption_id, "item_id": item["item_id"], "artifact_id": artifact_id,
                "adopted_by": actor, "actor_verification": actor_verification,
                "adopted_at": timestamp(), "room_id": room_id,
                "artifact_context_revision": artifact["context_revision"],
                "artifact_board_revision": artifact["board_revision"],
                "context_revision": room["active_context_revision"], "board_revision": board["board_revision"],
            })
            _audit(bundle, "artifact_adopted", {
                "adoption_id": adoption_id,
                "artifact_id": artifact_id,
                "actor": actor,
                "actor_verification": actor_verification,
                "board_revision": board["board_revision"],
            })
            delib = ensure_deliberation_defaults(bundle)
            art_evt = next(
                (
                    evt
                    for evt in reversed(delib["timeline_events"])
                    if evt.get("source_record_id") == artifact_id
                ),
                None,
            )
            append_timeline_event(
                bundle,
                layer=InfoLayer.ADOPTED.value,
                event_type=TimelineEventType.ADOPTION.value,
                actor_id=actor,
                content=f"{title}: {item['content']}",
                stance=NonverbalStance.PROCEED.value,
                parent_trigger_id=art_evt["event_id"] if art_evt else None,
                source_record_id=adoption_id,
            )
            _cancel_queued_reviews(state, room_id, tombstone=True)
            _isolate_stale_queued_direct_dispatches(state, room_id)
            return {"ok": True, "board": board, "item": item}

    @staticmethod
    def _stop(state: dict, room_id: str, reason: str, *, taint_all_lanes: bool = False) -> dict:
        bundle = state["rooms"][room_id]
        room = bundle["room"]
        room["room_epoch"] = int(room.get("room_epoch", 0)) + 1
        room.update(stopped=True, halt_reason=reason)
        dispatch_ids, review_ids, join_ids = [], [], []
        taint_lanes: set[str] = set(AGENTS) if taint_all_lanes else set((room.get("delivery_unknown_lanes") or {}).keys())

        for job in _records(state, "dispatches", room_id):
            if job["status"] in ("queued", "dispatching", "running", "delivery_unknown"):
                job["stop_requested"] = True
                job["cancel_tombstone"] = True
                if job["status"] == "queued":
                    job["status"] = "stopped_before_start"
                    job["execution_state"] = ExecutionState.CANCELLED
                elif job["status"] == "dispatching":
                    dispatch_ids.append(job["dispatch_id"])
                    if not job.get("is_simulated"):
                        job["status"] = "delivery_unknown"
                        job["execution_state"] = ExecutionState.DELIVERY_UNKNOWN
                        job["had_delivery_unknown"] = True
                        taint_lanes.add(job["target"])
                        room["delivery_unknown_lanes"].setdefault(
                            job["target"],
                            {
                                "dispatch_id": job["dispatch_id"],
                                "attempt_id": job.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": f"stopped_while_dispatching:{reason}",
                                "from_restart": False,
                            },
                        )
                elif job["status"] == "running":
                    dispatch_ids.append(job["dispatch_id"])
                    if not job.get("is_simulated"):
                        job["had_delivery_unknown"] = True
                        taint_lanes.add(job["target"])
                        room["delivery_unknown_lanes"].setdefault(
                            job["target"],
                            {
                                "dispatch_id": job["dispatch_id"],
                                "attempt_id": job.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": f"stopped_while_running:{reason}",
                                "from_restart": False,
                            },
                        )
                elif job["status"] == "delivery_unknown":
                    job["had_delivery_unknown"] = True
                    job["execution_state"] = ExecutionState.DELIVERY_UNKNOWN
                    taint_lanes.add(job["target"])

        for jr in _records(state, "join_requests", room_id):
            if jr["status"] in ("queued", "dispatching"):
                jr["stop_requested"] = True
                jr["cancel_tombstone"] = True
                if jr["status"] == "queued":
                    jr["status"] = "cancelled"
                    jr["execution_state"] = ExecutionState.CANCELLED
                    jr["completed_at"] = timestamp()
                elif jr["status"] == "dispatching":
                    join_ids.append(jr["join_request_id"])
                    jr["status"] = "delivery_unknown"
                    jr["execution_state"] = ExecutionState.DELIVERY_UNKNOWN
                    jr["had_delivery_unknown"] = True
                    taint_lanes.add("neon")
                    room["delivery_unknown_lanes"].setdefault(
                        "neon",
                        {
                            "join_request_id": jr["join_request_id"],
                            "attempt_id": jr.get("attempt_id"),
                            "recorded_at": timestamp(),
                            "reason": f"stopped_while_joining:{reason}",
                            "from_restart": False,
                        },
                    )

        for review in _records(state, "reviews", room_id):
            if review["status"] in ("queued", "reviewing"):
                review["stop_requested"] = True
                review["cancel_tombstone"] = True
                if review["status"] == "reviewing":
                    review_ids.append(review["request_id"])
                    if not review.get("is_simulated"):
                        review["had_delivery_unknown"] = True
                        taint_lanes.add(review["reviewer_id"])
                        room["delivery_unknown_lanes"].setdefault(
                            review["reviewer_id"],
                            {
                                "request_id": review["request_id"],
                                "attempt_id": review.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": f"stopped_while_reviewing:{reason}",
                                "from_restart": False,
                            },
                        )

        # Inner Variable Valve (Spec §3.0): Only taint/rotate sessions that suffered live interruption,
        # delivery uncertainty, or quota halt; clean idle pauses preserve warm external context!
        for ln in sorted(taint_lanes):
            if ln in AGENTS:
                _bump_and_taint_session(room, ln, f"stop_uncertain:{reason}")

        _cancel_queued_reviews(state, room_id, tombstone=True)
        room["connection_state"] = dict.fromkeys(room["connection_state"], "stopped")
        result = {
            "room": room,
            "room_epoch": room["room_epoch"],
            "in_flight_dispatch_ids": dispatch_ids,
            "in_flight_review_ids": review_ids,
            "in_flight_join_ids": join_ids,
            "tainted_lanes": sorted(taint_lanes),
        }
        _audit(bundle, "room_stopped", {
            "reason": reason,
            "room_epoch": room["room_epoch"],
            "in_flight_dispatch_ids": dispatch_ids,
            "in_flight_review_ids": review_ids,
            "in_flight_join_ids": join_ids,
            "tainted_lanes": sorted(taint_lanes),
        })
        return result

    def stop_room(self, room_id: str, reason: str = "owner_stop") -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return self._stop(state, room_id, reason, taint_all_lanes=False)

    def resume_room(
        self,
        room_id: str,
        *,
        actor: str = "owner",
        actor_verification: str = "direct_controller",
    ) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if actor != "owner":
                _audit(bundle, "resume_blocked", {
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only"}
            if room["stopped"] or room["quota_halted"] or room.get("ui_disconnected_hold"):
                had_ui_hold = bool(room.get("ui_disconnected_hold"))
                room.update(
                    stopped=False,
                    quota_halted=False,
                    halt_reason=None,
                    ui_disconnected_hold=False,
                    ui_hold_reason=None,
                )
                for agent in room["connection_state"]:
                    _settle_connection(state, room, agent, "idle")
                _audit(bundle, "room_resumed", {
                    "room_epoch": room["room_epoch"],
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "cleared_ui_hold": had_ui_hold,
                })
            return room

    def quarantine_unprocessed_on_startup(self) -> dict:
        """Quarantine all leftover queued/dispatching/running/reviewing/delivery_unknown work before workers start (F03).

        Note (§3.2 / P1-5 / P1-6): Quarantine isolates old jobs from the current view, and atomically taints
        external sessions for any lane with live in-flight/delivery_unknown uncertainty.
        """
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            q_dispatches: list[dict] = []
            q_joins: list[dict] = []
            q_reviews: list[dict] = []
            affected_rooms: set[str] = set()
            tainted_lanes: dict[str, set[str]] = {}

            for job in state["dispatches"].values():
                if job["status"] in ("queued", "dispatching", "running", "delivery_unknown"):
                    prev = job["status"]
                    rid = job["room_id"]
                    room = state["rooms"][rid]["room"]
                    if prev == "delivery_unknown" or (prev in ("dispatching", "running") and not job.get("is_simulated")):
                        job["had_delivery_unknown"] = True
                        room["delivery_unknown_lanes"].setdefault(
                            job["target"],
                            {
                                "dispatch_id": job["dispatch_id"],
                                "attempt_id": job.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": f"persisted_across_restart_from:{prev}",
                                "from_restart": True,
                            },
                        )
                        tainted_lanes.setdefault(rid, set()).add(job["target"])
                    job.update(
                        status="quarantined_after_restart",
                        execution_state=ExecutionState.QUARANTINED_AFTER_RESTART,
                        stop_requested=True,
                        cancel_tombstone=True,
                        quarantined_previous_status=prev,
                    )
                    affected_rooms.add(rid)
                    q_dispatches.append({"dispatch_id": job["dispatch_id"], "room_id": rid, "previous_status": prev})
                    _audit(state["rooms"][rid], "unprocessed_dispatch_quarantined", {
                        "dispatch_id": job["dispatch_id"],
                        "target": job["target"],
                        "previous_status": prev,
                        "lane_held": job["target"] in room["delivery_unknown_lanes"],
                    })

            for jr in state["join_requests"].values():
                if jr["status"] in ("queued", "dispatching", "delivery_unknown"):
                    prev = jr["status"]
                    rid = jr["room_id"]
                    room = state["rooms"][rid]["room"]
                    if prev in ("dispatching", "delivery_unknown"):
                        jr["had_delivery_unknown"] = True
                        room["delivery_unknown_lanes"].setdefault(
                            "neon",
                            {
                                "join_request_id": jr["join_request_id"],
                                "attempt_id": jr.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": f"persisted_across_restart_from_join:{prev}",
                                "from_restart": True,
                            },
                        )
                        tainted_lanes.setdefault(rid, set()).add("neon")
                    jr.update(
                        status="quarantined_after_restart",
                        execution_state=ExecutionState.QUARANTINED_AFTER_RESTART,
                        stop_requested=True,
                        cancel_tombstone=True,
                        quarantined_previous_status=prev,
                    )
                    affected_rooms.add(rid)
                    q_joins.append({"join_request_id": jr["join_request_id"], "room_id": rid, "previous_status": prev})
                    _audit(state["rooms"][rid], "unprocessed_join_quarantined", {
                        "join_request_id": jr["join_request_id"],
                        "previous_status": prev,
                        "lane_held": "neon" in room["delivery_unknown_lanes"],
                    })

            for review in state["reviews"].values():
                if review["status"] in (ReviewStatus.QUEUED, ReviewStatus.REVIEWING):
                    prev = review["status"]
                    rid = review["room_id"]
                    room = state["rooms"][rid]["room"]
                    if prev == ReviewStatus.REVIEWING and not review.get("is_simulated"):
                        review["had_delivery_unknown"] = True
                        room["delivery_unknown_lanes"].setdefault(
                            review["reviewer_id"],
                            {
                                "request_id": review["request_id"],
                                "attempt_id": review.get("attempt_id"),
                                "recorded_at": timestamp(),
                                "reason": "persisted_across_restart_from:reviewing",
                                "from_restart": True,
                            },
                        )
                        tainted_lanes.setdefault(rid, set()).add(review["reviewer_id"])
                    review.update(
                        status=ReviewStatus.CANCELLED,
                        execution_state=ExecutionState.QUARANTINED_AFTER_RESTART,
                        stop_requested=True,
                        cancel_tombstone=True,
                        quarantined_previous_status=prev,
                    )
                    affected_rooms.add(rid)
                    q_reviews.append({"request_id": review["request_id"], "room_id": rid, "previous_status": prev})
                    _audit(state["rooms"][rid], "unprocessed_review_quarantined", {
                        "request_id": review["request_id"],
                        "reviewer_id": review["reviewer_id"],
                        "previous_status": prev,
                        "lane_held": review["reviewer_id"] in room["delivery_unknown_lanes"],
                    })

            bumped_rooms: dict[str, int] = {}
            for rid in sorted(affected_rooms):
                room = state["rooms"][rid]["room"]
                room["room_epoch"] = int(room.get("room_epoch", 0)) + 1
                bumped_rooms[rid] = room["room_epoch"]

            for rid, bundle in state["rooms"].items():
                room = bundle["room"]
                lanes_to_taint = set(tainted_lanes.get(rid) or ()) | set((room.get("delivery_unknown_lanes") or {}).keys())
                for ln in sorted(lanes_to_taint):
                    if ln in AGENTS:
                        _bump_and_taint_session(room, ln, "startup_quarantine_or_delivery_unknown")
                for agent_id, conn in list(room["connection_state"].items()):
                    if conn == "running":
                        room["connection_state"][agent_id] = "stopped" if room["stopped"] else "idle"

            return {
                "quarantined_dispatches": q_dispatches,
                "quarantined_joins": q_joins,
                "quarantined_reviews": q_reviews,
                "bumped_rooms": bumped_rooms,
                "tainted_lanes": {rid: sorted(lanes) for rid, lanes in tainted_lanes.items()},
            }

    def _halt_for_quota(self, state: dict, room_id: str, source: str, detail: str) -> dict:
        bundle = state["rooms"][room_id]
        bundle["room"]["quota_halted"] = True
        result = self._stop(state, room_id, f"quota_exceeded:{detail}", taint_all_lanes=True)
        _audit(bundle, "quota_halted", {"source": source, "detail": detail})
        return result

    def handle_quota_error(self, room_id: str, source: str, detail: str) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return self._halt_for_quota(state, room_id, source, detail)

    def set_connection_state(self, room_id: str, agent_id: str, state: str, detail: str = "") -> dict:
        connection = ConnectionState(state)
        with self._store.transaction() as data:
            ensure_state_defaults(data)
            bundle = data["rooms"][room_id]
            connections = bundle["room"]["connection_state"]
            connections[agent_id] = connection.value
            _audit(bundle, "connection_state", {"agent_id": agent_id, "state": state, "detail": detail})
            return connections

    def record_audit_event(self, room_id: str, event_type: str, payload: dict | None = None) -> dict:
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            return _audit(state["rooms"][room_id], event_type, payload or {})

    def list_pending_dispatches(self, target: str | None = None) -> list[dict]:
        state = self._read_normalized()
        pending = []
        for job in state["dispatches"].values():
            room = state["rooms"][job["room_id"]]["room"]
            if (
                job["status"] == "queued"
                and not room["stopped"]
                and not room["quota_halted"]
                and not job.get("cancel_tombstone")
                and not job.get("had_delivery_unknown")
                and int(job.get("room_epoch", 0)) == int(room["room_epoch"])
                and (target is None or job["target"] == target)
            ):
                pending.append(job)
        return pending

    def inject_reality(
        self,
        room_id: str,
        *,
        title: str,
        excerpt: str,
        artifact_kind: str = "primary_doc",
        source_ref: str = "",
        actor: str = "owner",
        actor_verification: str = "direct_controller",
        metadata: dict | None = None,
        event_timestamp: str | None = None,
    ) -> dict:
        """Inject hard external reality (FACT layer) atomically into the single room store (Spec v1.2).

        Preserves exact verbatim excerpt (including indentation/trailing newlines) for SHA-256 integrity,
        bounds metadata size, normalizes timestamps at ingress, and enforces Owner-only authority.
        """
        if not isinstance(title, str) or not isinstance(excerpt, str):
            raise ValueError("title and excerpt must be strings")
        clean_title = title.strip()
        clean_ref = (source_ref if isinstance(source_ref, str) else "").strip()
        kind = (artifact_kind if isinstance(artifact_kind, str) else "primary_doc").strip().lower()
        if not clean_title:
            raise ValueError("reality title is required")
        if len(clean_title) > MAX_REALITY_TITLE_CHARS:
            raise ValueError(f"reality title exceeds {MAX_REALITY_TITLE_CHARS} chars")
        if not excerpt.strip():
            raise ValueError("reality excerpt is required")
        # P2-6: Preserve verbatim excerpt without strip() so code diffs keep indentation/newlines.
        excerpt_bytes = len(excerpt.encode("utf-8"))
        if excerpt_bytes > MAX_REALITY_EXCERPT_BYTES:
            raise ValueError(f"reality excerpt exceeds {MAX_REALITY_EXCERPT_BYTES} bytes")
        if kind not in ALLOWED_REALITY_KINDS:
            raise ValueError(f"unsupported reality artifact_kind: {kind}")
        if len(clean_ref) > MAX_SOURCE_REF_CHARS:
            raise ValueError(f"source_ref exceeds {MAX_SOURCE_REF_CHARS} chars")

        validated_meta: dict | None = None
        if metadata is not None:
            if not isinstance(metadata, dict):
                raise ValueError("metadata must be an object")
            try:
                encoded_meta = json.dumps(metadata, ensure_ascii=False, allow_nan=False).encode("utf-8")
            except (TypeError, ValueError) as exc:
                raise ValueError(f"metadata must be valid JSON: {exc}") from exc
            if len(encoded_meta) > MAX_REALITY_METADATA_BYTES:
                raise ValueError(f"metadata exceeds {MAX_REALITY_METADATA_BYTES} bytes")
            validated_meta = json.loads(encoded_meta.decode("utf-8"))

        normalized_ts = normalize_iso_utc(event_timestamp)

        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if actor != "owner":
                _audit(bundle, "reality_inject_blocked", {
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only", "event": None}
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "stopped", "event": None}

            delib = ensure_deliberation_defaults(bundle)
            parent_evt = find_latest_trigger_event(
                delib["timeline_events"],
                allowed_types=(
                    TimelineEventType.AI_TURN,
                    TimelineEventType.CROSS_AUDIT,
                    TimelineEventType.HUMAN_INPUT,
                    TimelineEventType.OWNER_SIGNAL,
                ),
                room_epoch=int(room["room_epoch"]),
            )
            injection_id = f"fact_{new_id()[:10]}"
            sha = compute_sha256(excerpt)
            reality_meta = {
                "injection_id": injection_id,
                "artifact_kind": kind,
                "title": clean_title,
                "source_ref": clean_ref,
                "content_sha256": sha,
                "byte_length": excerpt_bytes,
                "actor": actor,
                "actor_verification": actor_verification,
            }
            if validated_meta:
                reality_meta["extra"] = validated_meta

            evt = append_timeline_event(
                bundle,
                layer=InfoLayer.FACT.value,
                event_type=TimelineEventType.REALITY_INJECTION.value,
                actor_id="reality",
                content=excerpt,
                stance=NonverbalStance.PROCEED.value,
                parent_trigger_id=parent_evt["event_id"] if parent_evt else None,
                source_record_id=injection_id,
                reality_meta=reality_meta,
                event_timestamp=normalized_ts,
            )
            _audit(bundle, "reality_injected", {
                "event_id": evt["event_id"],
                "injection_id": injection_id,
                "artifact_kind": kind,
                "title": clean_title,
                "source_ref": clean_ref,
                "content_sha256": sha,
                "actor": actor,
                "actor_verification": actor_verification,
                "resurfaced_fragment_ids": (evt.get("nonverbal") or {}).get("resurfaced_fragment_ids", []),
            })
            return {"ok": True, "event": evt}

    def record_owner_signal(
        self,
        room_id: str,
        *,
        signal_kind: str,
        note: str = "",
        target_event_id: str | None = None,
        actor: str = "owner",
        actor_verification: str = "direct_controller",
        event_timestamp: str | None = None,
    ) -> dict:
        """Record a low-friction Owner signal (`explore`/`unease`/`align`/`silence_brake`) atomically (Spec v1.2).

        P1-4: Enforces Owner-only authority so unauthenticated callers can never mutate OWNER friction or brake state.
        """
        kind = (signal_kind if isinstance(signal_kind, str) else "").strip().lower()
        clean_note = (note if isinstance(note, str) else "").strip()
        if kind not in ALLOWED_OWNER_SIGNALS:
            raise ValueError(f"unsupported signal_kind: {kind}")
        if len(clean_note) > MAX_SIGNAL_NOTE_CHARS:
            raise ValueError(f"signal note exceeds {MAX_SIGNAL_NOTE_CHARS} chars")
        normalized_ts = normalize_iso_utc(event_timestamp)

        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if actor != "owner":
                _audit(bundle, "owner_signal_blocked", {
                    "signal_kind": kind,
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {
                    "ok": False,
                    "reason": "owner_only",
                    "event": None,
                    "silence_brake_active": bool(ensure_deliberation_defaults(bundle).get("silence_brake_active")),
                    "cancelled_queued_reviews": [],
                }
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "stopped", "event": None}

            delib = ensure_deliberation_defaults(bundle)
            parent_id = target_event_id
            if parent_id is not None:
                if not any(e.get("event_id") == parent_id for e in reversed(delib["timeline_events"])):
                    raise ValueError(f"unknown target_event_id: {parent_id}")
            else:
                prev = find_latest_trigger_event(
                    delib["timeline_events"],
                    allowed_types=(
                        TimelineEventType.AI_TURN,
                        TimelineEventType.CROSS_AUDIT,
                        TimelineEventType.REALITY_INJECTION,
                        TimelineEventType.HUMAN_INPUT,
                    ),
                    room_epoch=int(room["room_epoch"]),
                )
                parent_id = prev["event_id"] if prev else None

            is_brake = kind == OwnerSignalKind.SILENCE_BRAKE.value
            evt = append_timeline_event(
                bundle,
                layer=InfoLayer.OWNER.value,
                event_type=(
                    TimelineEventType.SILENCE_HOLD.value
                    if is_brake
                    else TimelineEventType.OWNER_SIGNAL.value
                ),
                actor_id=actor,
                content=clean_note,
                stance=(NonverbalStance.HOLD_SILENCE.value if is_brake else NonverbalStance.PROCEED.value),
                silence_phase=(SilencePhase.BRAKE_SILENCE.value if is_brake else SilencePhase.NONE.value),
                silence_reason=(clean_note or "owner_silence_brake") if is_brake else "",
                parent_trigger_id=parent_id,
                signal_meta={
                    "signal_kind": kind,
                    "actor": actor,
                    "actor_verification": actor_verification,
                },
                event_timestamp=normalized_ts,
            )

            cancelled_reviews: list[str] = []
            if is_brake:
                delib["silence_brake_active"] = True
                delib["silence_brake_generation"] = int(delib.get("silence_brake_generation", 0)) + 1
                delib["silence_brake_reason"] = clean_note or "owner_silence_brake"
                delib["silence_brake_set_at"] = evt["timestamp"]
                delib["silence_brake_event_id"] = evt["event_id"]
                for rev in _records(state, "reviews", room_id):
                    if rev["status"] == ReviewStatus.QUEUED:
                        rev["status"] = ReviewStatus.CANCELLED
                        rev["execution_state"] = ExecutionState.CANCELLED
                        rev["cancel_tombstone"] = True
                        rev["cancelled_by_silence_brake"] = True
                        cancelled_reviews.append(rev["request_id"])

            _audit(bundle, "owner_signal_recorded", {
                "event_id": evt["event_id"],
                "signal_kind": kind,
                "target_event_id": parent_id,
                "silence_brake_active": bool(delib["silence_brake_active"]),
                "cancelled_queued_reviews": cancelled_reviews,
                "actor": actor,
                "actor_verification": actor_verification,
            })
            return {
                "ok": True,
                "event": evt,
                "silence_brake_active": bool(delib["silence_brake_active"]),
                "cancelled_queued_reviews": cancelled_reviews,
            }

    def release_silence_brake(
        self,
        room_id: str,
        *,
        reason: str = "owner_released",
        actor: str = "owner",
        actor_verification: str = "direct_controller",
        event_timestamp: str | None = None,
    ) -> dict:
        """Explicitly release an active brake silence (Owner-only boundary matching /resume)."""
        released_ts = normalize_iso_utc(event_timestamp)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            if actor != "owner":
                _audit(bundle, "silence_brake_release_blocked", {
                    "actor": actor,
                    "actor_verification": actor_verification,
                    "reason": "owner_only",
                })
                return {"ok": False, "reason": "owner_only"}
            delib = ensure_deliberation_defaults(bundle)
            was_active = bool(delib.get("silence_brake_active", False))
            delib["silence_brake_active"] = False
            delib["silence_brake_reason"] = None
            delib["silence_brake_set_at"] = None
            delib["silence_brake_event_id"] = None
            _audit(bundle, "silence_brake_released", {
                "was_active": was_active,
                "reason": (reason or "owner_released")[:MAX_SILENCE_REASON_CHARS],
                "actor": actor,
                "actor_verification": actor_verification,
                "released_at": released_ts,
            })
            return {"ok": True, "was_active": was_active, "silence_brake_active": False}

    def record_silence_hold(
        self,
        room_id: str,
        *,
        actor_id: str,
        phase: str = SilencePhase.MATURATION_SILENCE.value,
        reason: str = "",
        parent_trigger_id: str | None = None,
        is_simulated: bool = False,
        event_timestamp: str | None = None,
    ) -> dict:
        """Persist a non-verbal maturation silence event (P2-3: brake_silence MUST go through record_owner_signal)."""
        clean_phase = (phase if isinstance(phase, str) else SilencePhase.MATURATION_SILENCE.value).strip().lower()
        if clean_phase != SilencePhase.MATURATION_SILENCE.value:
            raise ValueError("record_silence_hold only accepts maturation_silence; use record_owner_signal(silence_brake) for brake control")
        clean_actor = (actor_id if isinstance(actor_id, str) else "").strip().lower()
        if clean_actor not in ("owner", "neon", "codex", "system"):
            raise ValueError(f"unsupported actor_id: {clean_actor}")
        normalized_ts = normalize_iso_utc(event_timestamp)
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            room = bundle["room"]
            if room["stopped"] or room["quota_halted"]:
                return {"ok": False, "reason": room["halt_reason"] or "stopped", "event": None}
            layer = InfoLayer.OWNER.value if clean_actor == "owner" else InfoLayer.AI_INTERP.value
            evt = append_timeline_event(
                bundle,
                layer=layer,
                event_type=TimelineEventType.SILENCE_HOLD.value,
                actor_id=clean_actor,
                content=(reason or "").strip()[:MAX_SILENCE_REASON_CHARS],
                stance=NonverbalStance.HOLD_SILENCE.value,
                silence_phase=clean_phase,
                silence_reason=reason,
                parent_trigger_id=parent_trigger_id,
                is_simulated=bool(is_simulated),
                reflex_observation={
                    "reflex_kind": ReflexKind.HELD_SILENCE.value,
                    "trigger_event_id": parent_trigger_id,
                    "advisory_only": True,
                },
                event_timestamp=normalized_ts,
            )
            _audit(bundle, "silence_hold_recorded", {
                "event_id": evt["event_id"],
                "actor_id": clean_actor,
                "silence_phase": clean_phase,
            })
            return {"ok": True, "event": evt}

    def get_handoff_anchor(
        self,
        room_id: str,
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict:
        """Return canonical 4-layer handoff anchor without atmosphere summaries or unverified self-reports."""
        room_state = self.get_room_state(room_id)
        return build_handoff_anchor(room_state, now_utc=now_utc, is_simulated=is_simulated)

    def _record_meta_observer_fallback_once(self, room_id: str, failed_observer_id: str, err_summary: str) -> bool:
        """Atomically deduplicate repeated identical observer fallback audits across concurrent GETs (P2-7)."""
        marker = {"failed_observer_id": failed_observer_id, "error": err_summary}
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            bundle = state["rooms"][room_id]
            delib = ensure_deliberation_defaults(bundle)
            if delib.get("last_observer_fallback") == marker:
                return False
            delib["last_observer_fallback"] = marker
            _audit(bundle, "meta_observer_fallback", dict(marker))
            return True

    def _clear_meta_observer_fallback_if_set(self, room_id: str) -> None:
        state_snap = self._read_normalized()
        delib_snap = (state_snap["rooms"][room_id].get("deliberation") or {})
        if not delib_snap.get("last_observer_fallback"):
            return
        with self._store.transaction() as state:
            ensure_state_defaults(state)
            delib = ensure_deliberation_defaults(state["rooms"][room_id])
            delib["last_observer_fallback"] = None

    def get_deliberation_view(
        self,
        room_id: str,
        *,
        observer: MetaObserverProtocol | None = None,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict:
        """Return 4-layer timeline, field fragments, canonical handoff anchor, and independent meta-observation.

        Hard invariants (P1-6 / P2-7 / New P2-1):
          - Observer receives an isolated deep copy of `room_state` with explicit resolved mode (`is_simulated`).
          - Canonical `handoff_anchor` is ALWAYS computed by the controller itself (observer cannot override it).
          - Observer output is strictly JSON-validated (`allow_nan=False`); failures fall back safely with bounded
            error summary and atomically deduplicated audit recording across concurrent GETs.
        """
        now_iso = normalize_iso_utc(now_utc)
        room_state = self.get_room_state(room_id)
        resolved_sim = resolve_effective_simulation_mode(room_state, is_simulated=is_simulated)
        canonical_anchor = build_handoff_anchor(room_state, now_utc=now_iso, is_simulated=resolved_sim)
        active_observer: MetaObserverProtocol = observer or DeterministicMetaObserver()
        fallback_error: str | None = None
        try:
            observer_input = copy.deepcopy(room_state)
            observer_input["resolved_is_simulated"] = resolved_sim
            obs_sig = inspect.signature(active_observer.observe)
            accepts_sim = "is_simulated" in obs_sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in obs_sig.parameters.values()
            )
            if accepts_sim:
                raw_obs = active_observer.observe(observer_input, now_utc=now_iso, is_simulated=resolved_sim)
            else:
                raw_obs = active_observer.observe(observer_input, now_utc=now_iso)
            if not isinstance(raw_obs, dict):
                raise TypeError("meta observer returned non-dict observation")
            cleaned_obs = {k: v for k, v in raw_obs.items() if k != "handoff_anchor"}
            cleaned_obs["advisory_only"] = True
            cleaned_obs.setdefault("is_simulated_scope", resolved_sim)
            json.dumps(cleaned_obs, ensure_ascii=False, allow_nan=False)
            meta_obs = cleaned_obs
            self._clear_meta_observer_fallback_if_set(room_id)
        except Exception as exc:
            err_summary = f"{type(exc).__name__}: {str(exc)[:160]}"
            fallback_error = err_summary
            failed_id = str(getattr(active_observer, "observer_id", "unknown"))[:80]
            fallback = DeterministicMetaObserver()
            meta_obs = fallback.observe(copy.deepcopy(room_state), now_utc=now_iso, is_simulated=resolved_sim)
            meta_obs["fallback_from_observer"] = failed_id
            meta_obs["fallback_error"] = err_summary
            self._record_meta_observer_fallback_once(room_id, failed_id, err_summary)

        delib = room_state.get("deliberation") or {}
        return {
            "room_id": room_id,
            "room_epoch": int(room_state["room"]["room_epoch"]),
            "is_simulated_scope": resolved_sim,
            "context_revision": int(room_state["room"]["active_context_revision"]),
            "board_revision": int(room_state["room"]["board_revision"]),
            "silence_brake_active": bool(delib.get("silence_brake_active", False)),
            "silence_brake_reason": delib.get("silence_brake_reason"),
            "timeline_events": list(delib.get("timeline_events") or []),
            "field_fragments": list(delib.get("field_fragments") or []),
            "meta_observation": meta_obs,
            "handoff_anchor": canonical_anchor,
            "observer_fallback_error": fallback_error,
        }

    def get_dispatch(self, dispatch_id: str) -> dict:
        return self._read_normalized()["dispatches"][dispatch_id]

    def get_review(self, request_id: str) -> dict:
        state = self._read_normalized()
        review = state["reviews"][request_id]
        return with_staleness(review, state["rooms"][review["room_id"]]["room"])
