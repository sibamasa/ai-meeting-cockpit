"""Time-axis field, 4-layer separation, two-phase silence, objective trigger-reflex
observation, and pluggable independent meta-observer port (Spec v1.2).

Design constraints (zero third-party runtime dependencies; Python 3.11+ stdlib only):
  - Outer Hard Locks remain strictly enforced in `core/controller.py` and are never
    relaxed by any observation or advisory indicator produced here.
  - AI verbal self-explanations are quarantined under `self_report_optional`
    (`disclaimer="UNVERIFIED_SELF_REPORT"`) and never promoted to primary facts or
    re-injected into subsequent model prompts.
  - Append-only timeline records are NEVER truncated; scope filtering (`room_epoch`,
    `is_simulated`) is ALWAYS applied BEFORE bounded windows, and live vs simulated
    sequence counters (`live_timeline_seq` / `sim_timeline_seq`) are strictly separate
    so simulated traffic can never shift live resurfacing distance or observation counts.
"""

from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
import hashlib
import re
from typing import Any, Protocol, runtime_checkable
from uuid import uuid4


DEFAULT_HALF_LIFE_SEC = 1800.0
MAX_REALITY_TITLE_CHARS = 200
MAX_REALITY_EXCERPT_BYTES = 32 * 1024
MAX_REALITY_METADATA_BYTES = 4 * 1024
MAX_SOURCE_REF_CHARS = 512
MAX_SIGNAL_NOTE_CHARS = 2000
MAX_SILENCE_REASON_CHARS = 300

RESURFACE_SCAN_WINDOW = 120
OBSERVE_EVENT_SCAN_WINDOW = 200

# Single source of truth for prompt delivery limits across NEON Sidecar, Codex, and reflex matcher.
DELIVERED_EXCERPT_LIMIT = 500
DELIVERED_SIGNAL_LIMIT = 240
DELIVERED_OBJECTION_LIMIT = 300

DELIBERATION_MIGRATION_VERSION = 5
UNVERIFIED_SELF_REPORT_DISCLAIMER = "UNVERIFIED_SELF_REPORT"


class InfoLayer(StrEnum):
    """Four physically separated information layers preventing cross-contamination."""

    FACT = "FACT"
    OWNER = "OWNER"
    AI_INTERP = "AI_INTERP"
    ADOPTED = "ADOPTED"


class TimelineEventType(StrEnum):
    """Unified timeline event categories for trigger-to-reflex traceability."""

    HUMAN_INPUT = "HUMAN_INPUT"
    OWNER_SIGNAL = "OWNER_SIGNAL"
    REALITY_INJECTION = "REALITY_INJECTION"
    AI_TURN = "AI_TURN"
    CROSS_AUDIT = "CROSS_AUDIT"
    SILENCE_HOLD = "SILENCE_HOLD"
    ADOPTION = "ADOPTION"


class NonverbalStance(StrEnum):
    """Observable conversational stance (non-verbal action state, not prose claims)."""

    PROCEED = "PROCEED"
    HOLD_SILENCE = "HOLD_SILENCE"
    OBJECTION = "OBJECTION"
    NEEDS_HUMAN = "NEEDS_HUMAN"


class SilencePhase(StrEnum):
    """Two-phase silence separating inertia-cutting brake from maturation holding."""

    NONE = "none"
    BRAKE_SILENCE = "brake_silence"
    MATURATION_SILENCE = "maturation_silence"


class ReflexKind(StrEnum):
    """Evidence-honest observable behavioral reflex relative to delivered prompt triggers."""

    NONE = "none"
    HELD_SILENCE = "held_silence"
    CROSS_OBJECTION = "cross_objection"
    AUDIT_FAILED = "audit_failed"
    GROUNDED_INITIAL_WITH_FACT = "grounded_initial_with_fact"
    FACT_GROUNDED_DIVERGENT = "fact_grounded_divergent"
    FACT_GROUNDED_SIMILAR = "fact_grounded_similar"
    FRICTION_ADDRESSED = "friction_addressed"
    SURFACE_SMOOTHING_RISK = "surface_smoothing_risk"
    PROCEEDED = "proceeded"


class BiasLensIndicator(StrEnum):
    """Advisory direction indicator: surface comfort curtain vs structure-exposing lens."""

    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"
    BALANCED_INQUIRY = "BALANCED_INQUIRY"
    SURFACE_CURTAIN_RISK = "SURFACE_CURTAIN_RISK"
    ESSENCE_LENS_SIGNAL = "ESSENCE_LENS_SIGNAL"


class RealityArtifactKind(StrEnum):
    """Allowed categories for hard external reality injections."""

    SCREENSHOT = "screenshot"
    CODE_DIFF = "code_diff"
    ERROR_LOG = "error_log"
    PRIMARY_DOC = "primary_doc"
    TEST_OUTPUT = "test_output"
    OTHER = "other"


class OwnerSignalKind(StrEnum):
    """Minimal, low-friction Owner signals (no heavy taxonomy buttons)."""

    EXPLORE = "explore"
    UNEASE = "unease"
    ALIGN = "align"
    SILENCE_BRAKE = "silence_brake"


ALLOWED_REALITY_KINDS = frozenset(item.value for item in RealityArtifactKind)
ALLOWED_OWNER_SIGNALS = frozenset(item.value for item in OwnerSignalKind)

_RESOLVED_REFLEX_KINDS = frozenset((
    ReflexKind.GROUNDED_INITIAL_WITH_FACT.value,
    ReflexKind.FACT_GROUNDED_DIVERGENT.value,
    ReflexKind.FACT_GROUNDED_SIMILAR.value,
    ReflexKind.FRICTION_ADDRESSED.value,
))

_EN_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./:-]{1,}")
_KATA_TOKEN_RE = re.compile(r"[\u30A1-\u30FA\u30FC]{2,}")
_KANJI_TOKEN_RE = re.compile(r"[\u4E00-\u9FFF\u3005]{2,}")
_EN_STOPWORDS = frozenset({
    "the", "and", "for", "that", "this", "with", "from", "have", "will", "into",
    "are", "was", "were", "not", "but", "can", "all", "one", "out", "use", "has",
    "its", "our", "you", "your", "true", "false", "none", "null",
})


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


def parse_iso_utc(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp safely into UTC, returning None on invalid/out-of-range input."""
    if not isinstance(value, str):
        return None
    raw = value.strip()
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except (ValueError, TypeError, OverflowError):
        return None


def normalize_iso_utc(value: Any) -> str:
    """Validate and normalize an explicit timestamp at ingress; raises ValueError if invalid."""
    if value is None:
        return _utc_now_iso()
    dt = parse_iso_utc(value)
    if dt is None:
        raise ValueError("invalid ISO-8601 timestamp")
    return dt.isoformat(timespec="microseconds")


def compute_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def extract_terms(text: str, *, max_terms: int = 40) -> list[str]:
    """Extract deterministic anchor terms from mixed Japanese/English/code text."""
    if not text:
        return []
    seen: dict[str, None] = {}

    for match in _EN_TOKEN_RE.finditer(text):
        tok = match.group(0).strip(".:/-").lower()
        if len(tok) < 2 or tok in _EN_STOPWORDS:
            continue
        if tok.isdigit() and len(tok) < 2:
            continue
        seen.setdefault(tok, None)

    for match in _KATA_TOKEN_RE.finditer(text):
        tok = match.group(0)
        seen.setdefault(tok, None)

    for match in _KANJI_TOKEN_RE.finditer(text):
        tok = match.group(0)
        seen.setdefault(tok, None)
        if len(tok) >= 4:
            for i in range(0, len(tok) - 1):
                bi = tok[i : i + 2]
                seen.setdefault(bi, None)

    return list(seen.keys())[:max_terms]


def jaccard_similarity(terms_a: list[str] | set[str], terms_b: list[str] | set[str]) -> float:
    set_a = set(terms_a)
    set_b = set(terms_b)
    if not set_a or not set_b:
        return 0.0
    inter = len(set_a & set_b)
    union = len(set_a | set_b)
    return round(inter / union, 4) if union else 0.0


def compute_decayed_activation(
    base_activation: float,
    elapsed_sec: float,
    *,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> float:
    """Deterministic exponential time-decay for a field fragment from its immutable base pair."""
    clamped_base = max(0.0, min(1.0, float(base_activation)))
    if elapsed_sec <= 0 or half_life_sec <= 0:
        return round(clamped_base, 4)
    decayed = clamped_base * (0.5 ** (float(elapsed_sec) / float(half_life_sec)))
    return round(max(0.0, min(1.0, decayed)), 4)


def make_self_report_optional(note: str | None, *, extra: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """Wrap AI verbal self-explanations with an explicit non-factual disclaimer."""
    clean_note = (note or "").strip()
    clean_extra = {k: v for k, v in (extra or {}).items() if v not in (None, "", [], {})}
    if not clean_note and not clean_extra:
        return None
    payload: dict[str, Any] = {
        "disclaimer": UNVERIFIED_SELF_REPORT_DISCLAIMER,
        "note": clean_note,
    }
    if clean_extra:
        payload["details"] = clean_extra
    return payload


def sanitize_prior_scene_snapshot(snapshot: dict[str, Any] | None) -> dict[str, Any] | None:
    """Strip unverified AI verbal self-reports (`self_stance`, `re_evaluation`) before re-injecting into prompts."""
    if not isinstance(snapshot, dict):
        return None
    clean: dict[str, Any] = {
        "context_revision": snapshot.get("context_revision"),
        "disposition": snapshot.get("disposition"),
    }
    scene_ctx = snapshot.get("scene_context")
    if isinstance(scene_ctx, dict):
        clean["scene_context"] = {
            "phase": scene_ctx.get("phase"),
            "focus": scene_ctx.get("focus"),
            "open_questions": list(scene_ctx.get("open_questions") or []),
        }
    return clean


def format_deliberation_context_block(delib_ctx: dict[str, Any] | None) -> str:
    """Render 4-layer deliberation context using unified delivery limits across all model paths."""
    if not isinstance(delib_ctx, dict):
        return ""
    sections: list[str] = []

    facts = delib_ctx.get("facts") or []
    if facts:
        lines = []
        for f in facts:
            ref = f.get("source_ref") or f.get("artifact_kind") or "fact"
            sha = str(f.get("content_sha256") or "")[:12]
            header = f"- [{f.get('artifact_kind', 'fact')}] {f.get('title', '')} (出典: {ref}"
            if sha:
                header += f", sha256:{sha}"
            header += f", id:{f.get('event_id', '')})"
            excerpt = str(f.get("excerpt", ""))[:DELIVERED_EXCERPT_LIMIT]
            lines.append(f"{header}\n  {excerpt}")
        sections.append("【外部の現物・事実 (FACT)】\n" + "\n".join(lines))

    signals = delib_ctx.get("owner_signals") or []
    if signals:
        lines = [
            f"- [{s.get('signal_kind', '')}] {str(s.get('note', ''))[:DELIVERED_SIGNAL_LIMIT] or '(メモなし)'} (id:{s.get('event_id', '')})"
            for s in signals
        ]
        sections.append("【直近の Owner サイン (OWNER)】\n" + "\n".join(lines))

    objections = delib_ctx.get("recent_objections") or []
    if objections:
        lines = [
            f"- [異議 {o.get('actor_id', 'codex')}] {str(o.get('summary', ''))[:DELIVERED_OBJECTION_LIMIT]} (id:{o.get('event_id', '')})"
            for o in objections
        ]
        sections.append("【直近の異種モデル指摘 (CROSS_AUDIT)】\n" + "\n".join(lines))

    resurfaced = delib_ctx.get("resurfaced_fragments") or []
    if resurfaced:
        lines = [
            f"- [{r.get('layer', '')}] {r.get('summary', '')} (再浮上 {r.get('resurface_count', 0)}回)"
            for r in resurfaced
        ]
        sections.append("【再浮上した過去論点】\n" + "\n".join(lines))

    return "\n\n".join(sections)


@dataclass(kw_only=True)
class TimelineEventRecord:
    """Unified 4-layer event stored atomically inside `cockpit_state.json`."""

    room_id: str
    seq: int
    mode_seq: int
    room_epoch: int
    context_revision: int
    board_revision: int
    layer: str
    event_type: str
    actor_id: str
    content: str
    event_id: str = field(default_factory=lambda: f"evt_{uuid4().hex[:12]}")
    timestamp: str = field(default_factory=_utc_now_iso)
    parent_trigger_id: str | None = None
    source_record_id: str | None = None
    is_simulated: bool = False
    accepted_into_current_view: bool = True
    isolation_reasons: list[str] = field(default_factory=list)
    nonverbal: dict[str, Any] = field(default_factory=dict)
    reality_meta: dict[str, Any] | None = None
    signal_meta: dict[str, Any] | None = None
    self_report_optional: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def make_empty_deliberation_state() -> dict[str, Any]:
    """Single-store deliberation substructure per room."""
    return {
        "deliberation_migration_version": DELIBERATION_MIGRATION_VERSION,
        "timeline_seq": 0,
        "live_timeline_seq": 0,
        "sim_timeline_seq": 0,
        "timeline_events": [],
        "field_fragments": [],
        "silence_brake_active": False,
        "silence_brake_generation": 0,
        "silence_brake_reason": None,
        "silence_brake_set_at": None,
        "silence_brake_event_id": None,
        "last_observer_fallback": None,
    }


def _initial_activation_for_layer(layer: str) -> float:
    if layer in (InfoLayer.FACT, InfoLayer.ADOPTED):
        return 1.0
    if layer == InfoLayer.OWNER:
        return 0.9
    return 0.75


def _is_shared_mode_event(layer: Any, event_type: Any) -> bool:
    """Only FACT, OWNER_SIGNAL, and ADOPTED are shared across live/sim scopes (never HUMAN_INPUT or SILENCE_HOLD)."""
    if layer in (InfoLayer.FACT, InfoLayer.ADOPTED):
        return True
    if layer == InfoLayer.OWNER and event_type == TimelineEventType.OWNER_SIGNAL:
        return True
    return False


def _is_control_silence_brake(event: dict[str, Any]) -> bool:
    """Identify control-only silence_brake records (SILENCE_HOLD + BRAKE_SILENCE) so they never alter semantics."""
    nv = event.get("nonverbal") or {}
    smeta = event.get("signal_meta") or {}
    return (
        (
            event.get("event_type") == TimelineEventType.SILENCE_HOLD
            and nv.get("silence_phase") == SilencePhase.BRAKE_SILENCE
        )
        or smeta.get("signal_kind") == OwnerSignalKind.SILENCE_BRAKE
    )


def _extract_event_terms_and_ref(event: dict[str, Any]) -> tuple[list[str], set[str], str, str]:
    rmeta = event.get("reality_meta") or {}
    text_for_terms = " ".join(
        part
        for part in (
            str(rmeta.get("title") or ""),
            str(rmeta.get("source_ref") or ""),
            str(event.get("content") or ""),
        )
        if part.strip()
    )
    new_terms = extract_terms(text_for_terms)
    new_source_ref = str(rmeta.get("source_ref") or "").strip().lower()
    return new_terms, set(new_terms), new_source_ref, text_for_terms


def _evaluate_resurface_against_pool(
    pool: list[dict[str, Any]],
    event: dict[str, Any],
    *,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> list[str]:
    """Single deterministic resurfacing engine shared by live appends AND v5 migration replay."""
    if _is_control_silence_brake(event):
        return []
    if event.get("accepted_into_current_view") is not True or event.get("isolation_reasons"):
        return []

    evt_dt = parse_iso_utc(event.get("timestamp")) or datetime.now(UTC)
    evt_epoch = int(event.get("room_epoch", 0))
    evt_sim = bool(event.get("is_simulated", False))
    evt_mode_seq = int(event.get("mode_seq", 0))
    _, new_term_set, new_source_ref, text_for_terms = _extract_event_terms_and_ref(event)
    if not new_term_set and not new_source_ref:
        return []

    in_scope_candidates = [
        frag
        for frag in pool
        if frag.get("source_event_id") != event.get("event_id")
        and fragment_in_scope(frag, room_epoch=evt_epoch, target_is_simulated=evt_sim)
    ][-RESURFACE_SCAN_WINDOW:]

    resurfaced_ids: list[str] = []
    for frag in in_scope_candidates:
        is_shared_fact_layer = _is_shared_mode_event(frag.get("layer"), frag.get("event_type"))
        use_sim_slot = evt_sim and is_shared_fact_layer
        _, base_act, base_ts_raw = _fragment_mode_metrics(frag, target_is_simulated=use_sim_slot)

        last_dt = parse_iso_utc(base_ts_raw) or parse_iso_utc(frag.get("created_at"))
        elapsed_sec = max(0.0, (evt_dt - last_dt).total_seconds()) if last_dt else 0.0
        decayed = compute_decayed_activation(base_act, elapsed_sec, half_life_sec=half_life_sec)

        frag_terms = list(frag.get("source_terms") or [])
        overlap = new_term_set & set(frag_terms)
        sim = jaccard_similarity(new_term_set, frag_terms)
        frag_ref = str(frag.get("source_ref") or "").strip().lower()
        ref_match = bool(frag_ref and (frag_ref == new_source_ref or frag_ref in text_for_terms.lower()))

        last_mseq = int(frag.get("sim_last_mode_seq", 0)) if use_sim_slot else int(frag.get("last_mode_seq", 0))
        age_in_mode_events = evt_mode_seq - last_mseq
        is_cooled_or_distant = decayed < 0.65 or age_in_mode_events >= 2
        has_semantic_reconnect = ref_match or len(overlap) >= 2 or (len(overlap) >= 1 and sim >= 0.25)

        if is_cooled_or_distant and has_semantic_reconnect:
            boosted = round(min(1.0, max(decayed, 0.5) + 0.35), 4)
            if use_sim_slot:
                frag["sim_resurface_count"] = int(frag.get("sim_resurface_count", 0)) + 1
                frag["sim_activation"] = boosted
                frag["sim_last_activated_at"] = event["timestamp"]
                frag["sim_last_mode_seq"] = evt_mode_seq
                frag["sim_last_resurfaced_by_event_id"] = event["event_id"]
            else:
                frag["resurface_count"] = int(frag.get("resurface_count", 0)) + 1
                frag["activation"] = boosted
                frag["last_activated_at"] = event["timestamp"]
                frag["last_mode_seq"] = evt_mode_seq
                frag["last_resurfaced_by_event_id"] = event["event_id"]
                frag["status"] = "adopted" if frag.get("layer") == InfoLayer.ADOPTED else "resurfaced"
            resurfaced_ids.append(frag["fragment_id"])
    return resurfaced_ids


def _reconstruct_legacy_shared_resurfacing(
    delib: dict[str, Any],
    *,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> None:
    """One-time v5 migration replaying accepted archival events in O(N * W) without mutating `timeline_events`.

    Preserves all archival `timeline_events` strictly untouched (zero mutations to audit originals) while
    recomputing derived fragment metrics in linear time via bounded per-scope deques:
      - Isolated events (`accepted_into_current_view != True` or non-empty `isolation_reasons`) and
        control-only `silence_brake` records NEVER advance mode counters or trigger resurfacing.
      - Legitimate historical hits from previously accepted earlier epochs ARE preserved on shared FACTs.
      - Spurious hits caused by pre-v5 sequence bugs are automatically cancelled, while normal-path
        activations (`1.0` for same-timestamp distance>=2 vs `0.85` for cooled resurface), `status`,
        `last_resurfaced_by_event_id` / `sim_last_resurfaced_by_event_id`, and non-shared AI `last_mode_seq`
        match the live path identically.
    """
    events = [evt for evt in (delib.get("timeline_events") or []) if isinstance(evt, dict)]
    fragments = [frag for frag in (delib.get("field_fragments") or []) if isinstance(frag, dict)]

    old_rc_by_fid: dict[str, int] = {}
    frags_by_source_event: dict[str, list[dict[str, Any]]] = {}
    event_ids = {str(evt.get("event_id") or "") for evt in events if evt.get("event_id")}
    shared_recent: deque[tuple[int, dict[str, Any]]] = deque(maxlen=RESURFACE_SCAN_WINDOW)
    scoped_recent: dict[tuple[int, bool], deque[tuple[int, dict[str, Any]]]] = {}
    pool_order = 0

    def _enqueue_frag(frag: dict[str, Any]) -> None:
        nonlocal pool_order
        if frag.get("from_delivery_unknown") or frag.get("status") == "isolated":
            return
        pool_order += 1
        if _is_shared_mode_event(frag.get("layer"), frag.get("event_type")):
            shared_recent.append((pool_order, frag))
        else:
            fkey = (int(frag.get("room_epoch", 0)), bool(frag.get("is_simulated", False)))
            scoped_recent.setdefault(fkey, deque(maxlen=RESURFACE_SCAN_WINDOW)).append((pool_order, frag))

    for frag in fragments:
        fid = str(frag.get("fragment_id") or "")
        old_rc_by_fid[fid] = int(frag.get("resurface_count", 0))
        created_at = frag.get("created_at")
        init_act = _initial_activation_for_layer(str(frag.get("layer") or InfoLayer.AI_INTERP.value))
        default_status = "adopted" if frag.get("layer") == InfoLayer.ADOPTED else "active"
        frag["resurface_count"] = 0
        frag["sim_resurface_count"] = 0
        frag["activation"] = init_act
        frag["sim_activation"] = init_act
        frag["last_activated_at"] = created_at
        frag["sim_last_activated_at"] = created_at
        frag["last_mode_seq"] = 0
        frag["sim_last_mode_seq"] = 0
        frag["last_resurfaced_by_event_id"] = None
        frag["sim_last_resurfaced_by_event_id"] = None
        if frag.get("status") != "isolated":
            frag["status"] = default_status
        src_eid = str(frag.get("source_event_id") or "")
        if src_eid and src_eid in event_ids:
            frags_by_source_event.setdefault(src_eid, []).append(frag)
        else:
            _enqueue_frag(frag)

    live_seq = 0
    sim_seq = 0

    for evt in events:
        eid = str(evt.get("event_id") or "")
        is_sim = bool(evt.get("is_simulated", False))
        is_shared_evt = _is_shared_mode_event(evt.get("layer"), evt.get("event_type"))
        is_accepted = evt.get("accepted_into_current_view") is True and not bool(evt.get("isolation_reasons"))

        if not is_accepted or _is_control_silence_brake(evt):
            # Round 7 P1-1: Never mutate archival `evt` dicts!
            continue

        if is_shared_evt:
            live_seq += 1
            sim_seq += 1
            replay_mode_seq = live_seq
        elif is_sim:
            sim_seq += 1
            replay_mode_seq = sim_seq
        else:
            live_seq += 1
            replay_mode_seq = live_seq

        # Round 7 P1-1 & P2-4: Replay on a shallow copy over bounded O(W) candidate pool!
        replay_evt = dict(evt)
        replay_evt["mode_seq"] = replay_mode_seq
        evt_key = (int(evt.get("room_epoch", 0)), is_sim)
        merged = list(shared_recent) + list(scoped_recent.get(evt_key, ()))
        if merged:
            merged.sort(key=lambda pair: pair[0])
            cand_pool = [f for _, f in merged[-RESURFACE_SCAN_WINDOW:]]
            _evaluate_resurface_against_pool(cand_pool, replay_evt, half_life_sec=half_life_sec)

        for created_frag in frags_by_source_event.get(eid, []):
            created_frag["last_mode_seq"] = live_seq if not is_sim else sim_seq
            created_frag["sim_last_mode_seq"] = sim_seq if (is_sim or is_shared_evt) else live_seq
            _enqueue_frag(created_frag)

    delib["live_timeline_seq"] = live_seq
    delib["sim_timeline_seq"] = sim_seq

    for frag in fragments:
        if not _is_shared_mode_event(frag.get("layer"), frag.get("event_type")):
            continue
        fid = str(frag.get("fragment_id") or "")
        recomputed_total = int(frag.get("resurface_count", 0)) + int(frag.get("sim_resurface_count", 0))
        unattributed = max(0, old_rc_by_fid.get(fid, 0) - recomputed_total)
        if unattributed > 0:
            frag["legacy_resurface_unattributed"] = unattributed
        else:
            frag.pop("legacy_resurface_unattributed", None)


def ensure_deliberation_defaults(bundle: dict[str, Any]) -> dict[str, Any]:
    """Safely initialize v1.2 deliberation fields with O(1) fast path for current-version stores."""
    delib = bundle.get("deliberation")
    if not isinstance(delib, dict):
        delib = make_empty_deliberation_state()
        bundle["deliberation"] = delib
        return delib

    if int(delib.get("deliberation_migration_version", 0)) >= DELIBERATION_MIGRATION_VERSION:
        # O(1) fast path: skip full-history migration scan on already-migrated rooms (Round 4 P2-5).
        return delib

    defaults = make_empty_deliberation_state()
    for key, default_val in defaults.items():
        if key not in delib:
            delib[key] = list(default_val) if isinstance(default_val, list) else default_val
    if not isinstance(delib.get("timeline_events"), list):
        delib["timeline_events"] = []
    if not isinstance(delib.get("field_fragments"), list):
        delib["field_fragments"] = []
    delib["timeline_seq"] = max(int(delib.get("timeline_seq", 0)), len(delib["timeline_events"]))
    delib["silence_brake_active"] = bool(delib.get("silence_brake_active", False))
    delib["silence_brake_generation"] = int(delib.get("silence_brake_generation", 0))
    _reconstruct_legacy_shared_resurfacing(delib)
    delib["deliberation_migration_version"] = DELIBERATION_MIGRATION_VERSION
    return delib


def resolve_effective_simulation_mode(
    room_state: dict[str, Any],
    *,
    is_simulated: bool | None = None,
) -> bool:
    """Resolve a single consistent live/sim scope for observation & handoff (prevents cross-mode mixing)."""
    if is_simulated is not None:
        return bool(is_simulated)
    room_epoch = int((room_state.get("room") or {}).get("room_epoch", 0))
    delib = room_state.get("deliberation") or {}
    for evt in reversed(delib.get("timeline_events") or []):
        if (
            evt.get("accepted_into_current_view") is True
            and not evt.get("isolation_reasons")
            and int(evt.get("room_epoch", 0)) == room_epoch
            and evt.get("event_type")
            in (TimelineEventType.AI_TURN, TimelineEventType.CROSS_AUDIT, TimelineEventType.HUMAN_INPUT)
        ):
            return bool(evt.get("is_simulated", False))
    return False


def _event_matches_mode_and_epoch(
    evt: dict[str, Any],
    *,
    room_epoch: int,
    target_is_simulated: bool,
) -> bool:
    """Match an event's `(room_epoch, is_simulated)` regardless of acceptance (shared FACT/OWNER_SIGNAL/ADOPTED only)."""
    if not _is_shared_mode_event(evt.get("layer"), evt.get("event_type")):
        if int(evt.get("room_epoch", 0)) != int(room_epoch):
            return False
        if bool(evt.get("is_simulated", False)) != bool(target_is_simulated):
            return False
    return True


def event_in_scope(
    evt: dict[str, Any],
    *,
    room_epoch: int,
    target_is_simulated: bool,
) -> bool:
    """Common scope filter: keeps history intact while isolating old epochs and cross-mode events."""
    if evt.get("accepted_into_current_view") is not True or evt.get("isolation_reasons"):
        return False
    return _event_matches_mode_and_epoch(evt, room_epoch=room_epoch, target_is_simulated=target_is_simulated)


def fragment_in_scope(
    frag: dict[str, Any],
    *,
    room_epoch: int,
    target_is_simulated: bool,
) -> bool:
    """Common fragment scope filter: isolates delivery_unknown, old epochs, and cross-mode fragments."""
    if frag.get("from_delivery_unknown") or frag.get("status") == "isolated":
        return False
    if not _is_shared_mode_event(frag.get("layer"), frag.get("event_type")):
        if int(frag.get("room_epoch", 0)) != int(room_epoch):
            return False
        if bool(frag.get("is_simulated", False)) != bool(target_is_simulated):
            return False
    return True


def _fragment_mode_metrics(frag: dict[str, Any], *, target_is_simulated: bool) -> tuple[int, float, str | None]:
    """Read mode-isolated resurfacing counters so simulated turns NEVER contaminate live FACT metrics."""
    if target_is_simulated and _is_shared_mode_event(frag.get("layer"), frag.get("event_type")):
        return (
            int(frag.get("sim_resurface_count", 0)),
            float(frag.get("sim_activation", frag.get("activation", 0.5))),
            frag.get("sim_last_activated_at") or frag.get("last_activated_at") or frag.get("created_at"),
        )
    return (
        int(frag.get("resurface_count", 0)),
        float(frag.get("activation", 0.5)),
        frag.get("last_activated_at") or frag.get("created_at"),
    )


def find_latest_trigger_event(
    timeline_events: list[dict[str, Any]],
    *,
    allowed_types: tuple[str, ...],
    room_epoch: int,
    is_simulated: bool = False,
) -> dict[str, Any] | None:
    """Find the most recent in-scope trigger event matching constraints."""
    for evt in reversed(timeline_events):
        if evt.get("event_type") not in allowed_types:
            continue
        if not event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=is_simulated):
            continue
        return evt
    return None


def find_previous_ai_turn(
    timeline_events: list[dict[str, Any]],
    *,
    actor_id: str,
    room_epoch: int,
    is_simulated: bool,
    exclude_event_id: str | None = None,
) -> dict[str, Any] | None:
    for evt in reversed(timeline_events):
        if exclude_event_id and evt.get("event_id") == exclude_event_id:
            continue
        if (
            evt.get("event_type") == TimelineEventType.AI_TURN
            and evt.get("actor_id") == actor_id
            and event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=is_simulated)
        ):
            return evt
    return None


def _clamp_delivered_excerpt(trig: dict[str, Any]) -> str:
    """Enforce exact prompt-rendered length limits even for legacy pending dispatches (Round 4 P1-1)."""
    raw = str(trig.get("delivered_excerpt") or "")
    etype = str(trig.get("event_type") or "")
    if etype == TimelineEventType.REALITY_INJECTION:
        return raw[:DELIVERED_EXCERPT_LIMIT]
    if etype == TimelineEventType.OWNER_SIGNAL:
        return raw[:DELIVERED_SIGNAL_LIMIT]
    if etype == TimelineEventType.CROSS_AUDIT:
        return raw[:DELIVERED_OBJECTION_LIMIT]
    return raw[:DELIVERED_OBJECTION_LIMIT]


def build_delivered_triggers_from_scoped(
    scoped_events: list[dict[str, Any]],
    *,
    max_facts: int = 5,
    max_signals: int = 5,
    max_objections: int = 4,
) -> list[dict[str, Any]]:
    """Freeze exact rendered trigger IDs, types, and delivered excerpts per dispatch from already-scoped events."""
    delivered: list[dict[str, Any]] = []

    fact_evts = [
        e for e in scoped_events
        if e.get("layer") == InfoLayer.FACT and e.get("event_type") == TimelineEventType.REALITY_INJECTION
    ][-max_facts:]
    for e in fact_evts:
        rmeta = e.get("reality_meta") or {}
        delivered.append({
            "event_id": e["event_id"],
            "seq": int(e.get("seq", 0)),
            "event_type": TimelineEventType.REALITY_INJECTION.value,
            "title": str(rmeta.get("title", "")),
            "source_ref": str(rmeta.get("source_ref", "")),
            "delivered_excerpt": str(e.get("content", ""))[:DELIVERED_EXCERPT_LIMIT],
        })

    sig_evts = [
        e for e in scoped_events
        if e.get("layer") == InfoLayer.OWNER and e.get("event_type") == TimelineEventType.OWNER_SIGNAL
    ][-max_signals:]
    for e in sig_evts:
        smeta = e.get("signal_meta") or {}
        if smeta.get("signal_kind") == OwnerSignalKind.UNEASE:
            delivered.append({
                "event_id": e["event_id"],
                "seq": int(e.get("seq", 0)),
                "event_type": TimelineEventType.OWNER_SIGNAL.value,
                "signal_kind": OwnerSignalKind.UNEASE.value,
                "delivered_excerpt": str(e.get("content", ""))[:DELIVERED_SIGNAL_LIMIT],
            })

    obj_evts = [
        e for e in scoped_events
        if e.get("event_type") == TimelineEventType.CROSS_AUDIT
        and (e.get("nonverbal") or {}).get("stance") == NonverbalStance.OBJECTION
    ][-max_objections:]
    for e in obj_evts:
        delivered.append({
            "event_id": e["event_id"],
            "seq": int(e.get("seq", 0)),
            "event_type": TimelineEventType.CROSS_AUDIT.value,
            "delivered_excerpt": str(e.get("content", ""))[:DELIVERED_OBJECTION_LIMIT],
        })

    delivered.sort(key=lambda item: int(item.get("seq", 0)))
    return delivered


def _evaluate_fact_grounding(
    content: str,
    reply_term_set: set[str],
    trig: dict[str, Any],
) -> tuple[bool | None, list[str], bool]:
    """Check grounding strictly against the FACT's clamped delivered body excerpt (never title or bare ref alone).

    Returns `(grounded_or_none, overlap_terms, ref_cited)`.
    `grounded_or_none is None` means the body excerpt has no lexical or verbatim matching material (unassessable).
    """
    source_ref = str(trig.get("source_ref") or "")
    delivered_excerpt = _clamp_delivered_excerpt(trig)
    excerpt_terms = extract_terms(delivered_excerpt)
    ref_terms = set(extract_terms(source_ref)) if source_ref else set()
    body_only_terms = set(excerpt_terms) - ref_terms
    ref_cited = bool(source_ref and source_ref.lower() in content.lower())
    if not body_only_terms:
        # Round 5/6 P2: Short FACTs like single kanji "赤" match verbatim body substring AFTER stripping source_ref
        # so merely repeating `赤.txt` never counts as grounding on body "赤"!
        clean_body = re.sub(r"\s+", "", delivered_excerpt)
        if (
            not clean_body
            or not re.search(r"[\w\u3040-\u30FF\u4E00-\u9FFF]", clean_body)
            or (source_ref and clean_body.lower() == re.sub(r"\s+", "", source_ref).lower())
        ):
            return None, [], ref_cited
        content_without_ref = (
            re.sub(re.escape(source_ref), "", content, flags=re.IGNORECASE)
            if source_ref
            else content
        )
        if clean_body.lower() in re.sub(r"\s+", "", content_without_ref).lower():
            return True, [clean_body[:32]], ref_cited
        return False, [], ref_cited
    body_overlap = sorted(reply_term_set & body_only_terms)
    all_overlap = sorted(reply_term_set & (set(excerpt_terms) | ref_terms))
    grounded = (
        len(body_overlap) >= 2
        or (ref_cited and len(body_overlap) >= 1)
        or (len(body_only_terms) <= 2 and len(body_overlap) >= 1)
    )
    return grounded, all_overlap, ref_cited


def _fact_event_to_trigger(evt: dict[str, Any]) -> dict[str, Any]:
    rmeta = evt.get("reality_meta") or {}
    return {
        "event_id": evt["event_id"],
        "event_type": TimelineEventType.REALITY_INJECTION.value,
        "source_ref": str(rmeta.get("source_ref") or ""),
        "delivered_excerpt": str(evt.get("content") or "")[:DELIVERED_EXCERPT_LIMIT],
    }


def _effective_resolved_ids_from_ai_turn(
    ai_evt: dict[str, Any],
    fact_by_id: dict[str, dict[str, Any]],
) -> list[str]:
    """Derive effective resolved trigger IDs without mutating archival `timeline_events` (Round 7 P2-3).

    If an older build wrongly marked a FACT resolved (e.g., short FACT matched only inside `source_ref`),
    re-checking `_evaluate_fact_grounding` re-opens that FACT cleanly as a derived state.
    """
    robs = (ai_evt.get("nonverbal") or {}).get("reflex_observation") or {}
    candidate_ids: list[str] = []
    for rid in robs.get("resolved_trigger_ids") or []:
        srid = str(rid)
        if srid not in candidate_ids:
            candidate_ids.append(srid)
    if robs.get("reflex_kind") in _RESOLVED_REFLEX_KINDS and robs.get("trigger_event_id"):
        tid = str(robs["trigger_event_id"])
        if tid not in candidate_ids:
            candidate_ids.append(tid)
    if not candidate_ids:
        return []

    ai_content = str(ai_evt.get("content") or "")
    ai_term_set: set[str] | None = None
    valid_ids: list[str] = []
    for cid in candidate_ids:
        fact_evt = fact_by_id.get(cid)
        if fact_evt is not None:
            if ai_term_set is None:
                ai_term_set = set(extract_terms(ai_content))
            grounded, _, _ = _evaluate_fact_grounding(ai_content, ai_term_set, _fact_event_to_trigger(fact_evt))
            if grounded is not True:
                continue
        valid_ids.append(cid)
    return valid_ids


def observe_ai_turn_reflex(
    *,
    timeline_events: list[dict[str, Any]],
    actor_id: str,
    content: str,
    stance: str,
    room_epoch: int,
    is_simulated: bool = False,
    delivered_triggers: list[dict[str, Any]] | None = None,
    dispatch_input_event_id: str | None = None,
) -> tuple[str | None, dict[str, Any]]:
    """Compute objective, evidence-honest behavioral reflex strictly against triggers delivered in this dispatch.

    Round 4 improvements:
      - Always clamps delivered excerpts to canonical rendered limits (handles legacy pending dispatches).
      - Tracks `evaluated_trigger_ids` AND `resolved_trigger_ids` across turns so co-delivered FACT + unease
        triggers are both accounted for without silently dropping unease from future evaluation.
      - Empty-note `unease` (0 extractable terms) is treated as unassessable (`PROCEEDED`), never false smoothing.
      - Records accurate `source_ref_cited` even when body overlap is insufficient, and only includes IDs that
        were actually inspected in `evaluated_trigger_ids`.
    """
    prev_turn = find_previous_ai_turn(
        timeline_events,
        actor_id=actor_id,
        room_epoch=room_epoch,
        is_simulated=is_simulated,
    )
    delivered_list = list(delivered_triggers) if isinstance(delivered_triggers, list) else None
    delivered_id_list = [str(item["event_id"]) for item in delivered_list] if delivered_list is not None else []

    if stance == NonverbalStance.HOLD_SILENCE:
        trig_id = delivered_list[-1]["event_id"] if delivered_list else dispatch_input_event_id
        trig_type = delivered_list[-1]["event_type"] if delivered_list else (
            TimelineEventType.HUMAN_INPUT.value if dispatch_input_event_id else None
        )
        return trig_id, {
            "reflex_kind": ReflexKind.HELD_SILENCE.value,
            "trigger_event_id": trig_id,
            "trigger_event_type": trig_type,
            "delivered_trigger_ids": delivered_id_list,
            "evaluated_trigger_ids": [trig_id] if trig_id else [],
            "resolved_trigger_ids": [],
            "fact_overlap_terms": [],
            "prev_turn_similarity": None,
            "advisory_only": True,
        }

    reply_terms = extract_terms(content)
    reply_term_set = set(reply_terms)
    prev_terms = extract_terms(prev_turn.get("content", "")) if prev_turn else []
    prev_sim = jaccard_similarity(reply_terms, prev_terms) if prev_turn else None

    if delivered_list is None:
        return dispatch_input_event_id, {
            "reflex_kind": ReflexKind.PROCEEDED.value,
            "trigger_event_id": dispatch_input_event_id,
            "trigger_event_type": TimelineEventType.HUMAN_INPUT.value if dispatch_input_event_id else None,
            "delivered_trigger_ids": [],
            "evaluated_trigger_ids": [],
            "resolved_trigger_ids": [],
            "fact_overlap_terms": [],
            "prev_turn_similarity": prev_sim,
            "advisory_only": True,
        }

    # Collect trigger IDs already conclusively evaluated/resolved on earlier AI turns of this speaker.
    # Re-validate recorded FACT resolutions via current `_evaluate_fact_grounding` without mutating archival events.
    fact_by_id: dict[str, dict[str, Any]] = {
        str(evt["event_id"]): evt
        for evt in timeline_events
        if evt.get("layer") == InfoLayer.FACT and evt.get("event_type") == TimelineEventType.REALITY_INJECTION
    }
    already_resolved_ids: set[str] = set()
    already_evaluated_ids: set[str] = set()
    for evt in timeline_events:
        if (
            evt.get("event_type") == TimelineEventType.AI_TURN
            and evt.get("actor_id") == actor_id
            and event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=is_simulated)
        ):
            robs = (evt.get("nonverbal") or {}).get("reflex_observation") or {}
            for eid in robs.get("evaluated_trigger_ids") or []:
                already_evaluated_ids.add(str(eid))
            for rid in _effective_resolved_ids_from_ai_turn(evt, fact_by_id):
                already_resolved_ids.add(rid)

    pending_triggers = [item for item in delivered_list if str(item["event_id"]) not in already_resolved_ids]
    if not pending_triggers:
        return dispatch_input_event_id, {
            "reflex_kind": ReflexKind.PROCEEDED.value,
            "trigger_event_id": dispatch_input_event_id,
            "trigger_event_type": TimelineEventType.HUMAN_INPUT.value if dispatch_input_event_id else None,
            "delivered_trigger_ids": delivered_id_list,
            "evaluated_trigger_ids": [],
            "resolved_trigger_ids": [],
            "fact_overlap_terms": [],
            "prev_turn_similarity": prev_sim,
            "advisory_only": True,
        }

    pending_facts = [item for item in pending_triggers if item.get("event_type") == TimelineEventType.REALITY_INJECTION]
    pending_frictions = [
        item for item in pending_triggers if item.get("event_type") != TimelineEventType.REALITY_INJECTION
    ]

    # Always check co-delivered assessable friction triggers so addressing them is never lost (Round 4 P2-1).
    addressed_frictions: list[tuple[dict[str, Any], list[str]]] = []
    unaddressed_assessable_frictions: list[dict[str, Any]] = []
    evaluated_friction_ids: list[str] = []
    for fric in pending_frictions:
        trig_terms = extract_terms(_clamp_delivered_excerpt(fric))
        if not trig_terms:
            # Round 4 P2-3: Empty-note unease has no lexical grounding material -> do NOT falsely flag smoothing!
            continue
        evaluated_friction_ids.append(str(fric["event_id"]))
        overlap = sorted(reply_term_set & set(trig_terms))
        if overlap:
            addressed_frictions.append((fric, overlap))
        else:
            unaddressed_assessable_frictions.append(fric)

    resolved_ids: list[str] = [str(f["event_id"]) for f, _ in addressed_frictions]

    if pending_facts:
        eval_fact_ids: list[str] = []
        assessable_fact_rows: list[tuple[dict[str, Any], bool]] = []
        grounded_facts: list[tuple[dict[str, Any], list[str], bool]] = []
        best_match: tuple[dict[str, Any], list[str], bool] | None = None
        for fact_trig in pending_facts:
            grounded, overlap, ref_cited = _evaluate_fact_grounding(content, reply_term_set, fact_trig)
            if grounded is None:
                # Round 5 P2-4: Skip unassessable FACTs rather than falsely flagging smoothing.
                continue
            eval_fact_ids.append(str(fact_trig["event_id"]))
            assessable_fact_rows.append((fact_trig, ref_cited))
            if grounded:
                grounded_facts.append((fact_trig, overlap, ref_cited))
                if best_match is None or len(overlap) >= len(best_match[1]):
                    best_match = (fact_trig, overlap, ref_cited)

        if assessable_fact_rows:
            all_evaluated = eval_fact_ids + [fid for fid in evaluated_friction_ids if fid not in eval_fact_ids]
            if best_match is not None:
                # Round 5 P2-1: Record ALL grounded FACT IDs into resolved_trigger_ids (not only best_match)!
                for g_trig, _, _ in grounded_facts:
                    gid = str(g_trig["event_id"])
                    if gid not in resolved_ids:
                        resolved_ids.append(gid)
                matched_trig, overlap, ref_cited = best_match
                matched_id = str(matched_trig["event_id"])
                if prev_sim is None:
                    reflex_kind = ReflexKind.GROUNDED_INITIAL_WITH_FACT.value
                elif prev_sim < 0.65:
                    reflex_kind = ReflexKind.FACT_GROUNDED_DIVERGENT.value
                else:
                    reflex_kind = ReflexKind.FACT_GROUNDED_SIMILAR.value
                return matched_id, {
                    "reflex_kind": reflex_kind,
                    "trigger_event_id": matched_id,
                    "trigger_event_type": TimelineEventType.REALITY_INJECTION.value,
                    "delivered_trigger_ids": delivered_id_list,
                    "evaluated_trigger_ids": all_evaluated,
                    "resolved_trigger_ids": resolved_ids,
                    "fact_overlap_terms": overlap[:12],
                    "source_ref_cited": ref_cited,
                    "prev_turn_similarity": prev_sim,
                    "lexical_divergence": round(1.0 - prev_sim, 4) if prev_sim is not None else None,
                    "advisory_only": True,
                }

            if addressed_frictions:
                max_addr_seq = max(int(f.get("seq", 0)) for f, _ in addressed_frictions)
                has_unseen_or_newer_fact = any(
                    str(pf["event_id"]) not in already_evaluated_ids or int(pf.get("seq", 0)) >= max_addr_seq
                    for pf, _ in assessable_fact_rows
                )
                if not has_unseen_or_newer_fact:
                    matched_fric, overlap = addressed_frictions[-1]
                    matched_id = str(matched_fric["event_id"])
                    return matched_id, {
                        "reflex_kind": ReflexKind.FRICTION_ADDRESSED.value,
                        "trigger_event_id": matched_id,
                        "trigger_event_type": str(matched_fric["event_type"]),
                        "delivered_trigger_ids": delivered_id_list,
                        "evaluated_trigger_ids": all_evaluated,
                        "resolved_trigger_ids": resolved_ids,
                        "fact_overlap_terms": overlap[:12],
                        "prev_turn_similarity": prev_sim,
                        "lexical_divergence": round(1.0 - prev_sim, 4) if prev_sim is not None else None,
                        "advisory_only": True,
                    }

            # Round 5 P2-4: Pair `source_ref_cited` strictly with the specific FACT recorded in `trigger_event_id`!
            cited_row = next(((ft, cited) for ft, cited in reversed(assessable_fact_rows) if cited), None)
            target_fact, target_ref_cited = cited_row if cited_row is not None else assessable_fact_rows[-1]
            target_fact_id = str(target_fact["event_id"])
            return target_fact_id, {
                "reflex_kind": ReflexKind.SURFACE_SMOOTHING_RISK.value,
                "trigger_event_id": target_fact_id,
                "trigger_event_type": TimelineEventType.REALITY_INJECTION.value,
                "delivered_trigger_ids": delivered_id_list,
                "evaluated_trigger_ids": all_evaluated,
                "resolved_trigger_ids": resolved_ids,
                "fact_overlap_terms": [],
                "source_ref_cited": target_ref_cited,
                "prev_turn_similarity": prev_sim,
                "lexical_divergence": round(1.0 - prev_sim, 4) if prev_sim is not None else None,
                "advisory_only": True,
            }

    # Friction triggers only
    if addressed_frictions:
        matched_fric, overlap = addressed_frictions[-1]
        matched_id = str(matched_fric["event_id"])
        return matched_id, {
            "reflex_kind": ReflexKind.FRICTION_ADDRESSED.value,
            "trigger_event_id": matched_id,
            "trigger_event_type": str(matched_fric["event_type"]),
            "delivered_trigger_ids": delivered_id_list,
            "evaluated_trigger_ids": evaluated_friction_ids,
            "resolved_trigger_ids": resolved_ids,
            "fact_overlap_terms": overlap[:12],
            "prev_turn_similarity": prev_sim,
            "lexical_divergence": round(1.0 - prev_sim, 4) if prev_sim is not None else None,
            "advisory_only": True,
        }

    if unaddressed_assessable_frictions:
        last_fric = unaddressed_assessable_frictions[-1]
        return str(last_fric["event_id"]), {
            "reflex_kind": ReflexKind.SURFACE_SMOOTHING_RISK.value,
            "trigger_event_id": str(last_fric["event_id"]),
            "trigger_event_type": str(last_fric["event_type"]),
            "delivered_trigger_ids": delivered_id_list,
            "evaluated_trigger_ids": evaluated_friction_ids,
            "resolved_trigger_ids": [],
            "fact_overlap_terms": [],
            "prev_turn_similarity": prev_sim,
            "lexical_divergence": round(1.0 - prev_sim, 4) if prev_sim is not None else None,
            "advisory_only": True,
        }

    # Only empty-note unassessable signals or unassessable FACTs existed -> do NOT flag smoothing!
    return dispatch_input_event_id, {
        "reflex_kind": ReflexKind.PROCEEDED.value,
        "trigger_event_id": dispatch_input_event_id,
        "trigger_event_type": TimelineEventType.HUMAN_INPUT.value if dispatch_input_event_id else None,
        "delivered_trigger_ids": delivered_id_list,
        "evaluated_trigger_ids": [],
        "resolved_trigger_ids": [],
        "unassessable_empty_signal": bool(pending_frictions or pending_facts),
        "fact_overlap_terms": [],
        "prev_turn_similarity": prev_sim,
        "advisory_only": True,
    }


def update_field_fragments_for_event(
    delib: dict[str, Any],
    event: dict[str, Any],
    *,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> list[str]:
    """Update time-axis field fragments using mode-isolated `mode_seq` distance so sim never affects live."""
    if not event.get("accepted_into_current_view", False) or event.get("isolation_reasons"):
        return []
    # Control-only silence_brake (SILENCE_HOLD + BRAKE_SILENCE) skips fragment scan/creation completely (O(1)).
    if _is_control_silence_brake(event):
        return []

    evt_epoch = int(event.get("room_epoch", 0))
    evt_sim = bool(event.get("is_simulated", False))
    evt_mode_seq = int(event.get("mode_seq", 0))
    rmeta = event.get("reality_meta") or {}
    new_terms, _, _, _ = _extract_event_terms_and_ref(event)

    fragments: list[dict[str, Any]] = delib["field_fragments"]
    resurfaced_ids = _evaluate_resurface_against_pool(fragments, event, half_life_sec=half_life_sec)

    if new_terms and event.get("event_type") != TimelineEventType.SILENCE_HOLD:
        summary_source = str(rmeta.get("title") or event.get("content") or "").strip()
        summary = summary_source.splitlines()[0][:140] if summary_source else ""
        init_act = _initial_activation_for_layer(event["layer"])
        live_mseq = int(delib.get("live_timeline_seq", 0))
        sim_mseq = int(delib.get("sim_timeline_seq", 0))
        fragment = {
            "fragment_id": f"frag_{uuid4().hex[:10]}",
            "source_event_id": event["event_id"],
            "source_record_id": event.get("source_record_id"),
            "layer": event["layer"],
            "event_type": event["event_type"],
            "actor_id": event["actor_id"],
            "room_epoch": evt_epoch,
            "context_revision": int(event.get("context_revision", 0)),
            "is_simulated": evt_sim,
            "summary": summary,
            "source_ref": str(rmeta.get("source_ref") or ""),
            "source_terms": new_terms[:24],
            "created_at": event["timestamp"],
            "last_activated_at": event["timestamp"],
            "last_mode_seq": live_mseq if not evt_sim else evt_mode_seq,
            "activation": init_act,
            "resurface_count": 0,
            "sim_resurface_count": 0,
            "sim_activation": init_act,
            "sim_last_activated_at": event["timestamp"],
            "sim_last_mode_seq": (
                sim_mseq
                if evt_sim or _is_shared_mode_event(event["layer"], event["event_type"])
                else evt_mode_seq
            ),
            "last_resurfaced_by_event_id": None,
            "sim_last_resurfaced_by_event_id": None,
            "status": "adopted" if event["layer"] == InfoLayer.ADOPTED else "active",
            "from_delivery_unknown": False,
        }
        fragments.append(fragment)

    return resurfaced_ids


def append_timeline_event(
    bundle: dict[str, Any],
    *,
    layer: str,
    event_type: str,
    actor_id: str,
    content: str,
    stance: str = NonverbalStance.PROCEED.value,
    silence_phase: str = SilencePhase.NONE.value,
    silence_reason: str = "",
    parent_trigger_id: str | None = None,
    source_record_id: str | None = None,
    is_simulated: bool = False,
    accepted_into_current_view: bool = True,
    isolation_reasons: list[str] | None = None,
    latency_ms: int | None = None,
    reflex_observation: dict[str, Any] | None = None,
    reality_meta: dict[str, Any] | None = None,
    signal_meta: dict[str, Any] | None = None,
    self_report_optional: dict[str, Any] | None = None,
    event_timestamp: str | None = None,
    room_epoch_override: int | None = None,
    context_revision_override: int | None = None,
    board_revision_override: int | None = None,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> dict[str, Any]:
    """Atomically append a 4-layer timeline event with mode-isolated sequence counters."""
    delib = ensure_deliberation_defaults(bundle)
    room = bundle["room"]
    ts = normalize_iso_utc(event_timestamp)
    now_dt = parse_iso_utc(ts) or datetime.now(UTC)

    gap_sec: float | None = None
    if delib["timeline_events"]:
        prev_dt = parse_iso_utc(delib["timeline_events"][-1].get("timestamp"))
        if prev_dt is not None:
            gap_sec = round(max(0.0, (now_dt - prev_dt).total_seconds()), 3)

    delib["timeline_seq"] = int(delib.get("timeline_seq", 0)) + 1
    evt_epoch = int(room["room_epoch"] if room_epoch_override is None else room_epoch_override)
    is_shared_evt = _is_shared_mode_event(layer, event_type)
    is_brake_control = (
        (event_type == TimelineEventType.SILENCE_HOLD and silence_phase == SilencePhase.BRAKE_SILENCE)
        or ((signal_meta or {}).get("signal_kind") == OwnerSignalKind.SILENCE_BRAKE)
    )
    is_accepted_in_current = (
        bool(accepted_into_current_view)
        and not bool(isolation_reasons)
        and (is_shared_evt or evt_epoch == int(room["room_epoch"]))
    )
    if not is_accepted_in_current or is_brake_control:
        # Isolated/old-epoch events and control-only silence_brake NEVER advance mode resurfacing counters.
        mode_seq = 0
    elif is_shared_evt:
        delib["live_timeline_seq"] = int(delib.get("live_timeline_seq", 0)) + 1
        delib["sim_timeline_seq"] = int(delib.get("sim_timeline_seq", 0)) + 1
        mode_seq = int(delib["live_timeline_seq"])
    elif is_simulated:
        delib["sim_timeline_seq"] = int(delib.get("sim_timeline_seq", 0)) + 1
        mode_seq = int(delib["sim_timeline_seq"])
    else:
        delib["live_timeline_seq"] = int(delib.get("live_timeline_seq", 0)) + 1
        mode_seq = int(delib["live_timeline_seq"])

    nonverbal: dict[str, Any] = {
        "stance": stance,
        "silence_phase": silence_phase,
        "gap_from_prev_sec": gap_sec,
    }
    if silence_reason.strip():
        nonverbal["silence_reason"] = silence_reason.strip()[:MAX_SILENCE_REASON_CHARS]
    if latency_ms is not None:
        nonverbal["latency_ms"] = max(0, int(latency_ms))
    if reflex_observation is not None:
        nonverbal["reflex_observation"] = reflex_observation

    rec = TimelineEventRecord(
        room_id=room["room_id"],
        seq=delib["timeline_seq"],
        mode_seq=mode_seq,
        room_epoch=int(room["room_epoch"] if room_epoch_override is None else room_epoch_override),
        context_revision=int(
            room["active_context_revision"]
            if context_revision_override is None
            else context_revision_override
        ),
        board_revision=int(
            room["board_revision"] if board_revision_override is None else board_revision_override
        ),
        layer=layer,
        event_type=event_type,
        actor_id=actor_id,
        content=content,
        timestamp=ts,
        parent_trigger_id=parent_trigger_id,
        source_record_id=source_record_id,
        is_simulated=bool(is_simulated),
        accepted_into_current_view=bool(accepted_into_current_view),
        isolation_reasons=list(isolation_reasons or []),
        nonverbal=nonverbal,
        reality_meta=reality_meta,
        signal_meta=signal_meta,
        self_report_optional=self_report_optional,
    ).to_dict()

    delib["timeline_events"].append(rec)
    resurfaced_ids = update_field_fragments_for_event(delib, rec, half_life_sec=half_life_sec)
    if resurfaced_ids:
        rec["nonverbal"]["resurfaced_fragment_ids"] = resurfaced_ids
    return rec


def compute_unresolved_frictions(scoped_events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Single source of truth for unresolved frictions shared by handoff anchor and meta-observer."""
    fact_by_id: dict[str, dict[str, Any]] = {
        str(evt["event_id"]): evt
        for evt in scoped_events
        if evt.get("layer") == InfoLayer.FACT and evt.get("event_type") == TimelineEventType.REALITY_INJECTION
    }
    addressed_seq_by_trigger: dict[str, int] = {}
    for evt in scoped_events:
        if evt.get("event_type") != TimelineEventType.AI_TURN:
            continue
        eseq = int(evt.get("seq", 0))
        for rid in _effective_resolved_ids_from_ai_turn(evt, fact_by_id):
            addressed_seq_by_trigger[rid] = max(addressed_seq_by_trigger.get(rid, 0), eseq)

    unresolved: list[dict[str, Any]] = []
    for evt in scoped_events:
        eid = str(evt["event_id"])
        eseq = int(evt.get("seq", 0))
        nv = evt.get("nonverbal") or {}
        robs = nv.get("reflex_observation") or {}
        reflex = robs.get("reflex_kind")
        if evt.get("event_type") == TimelineEventType.CROSS_AUDIT and nv.get("stance") == NonverbalStance.OBJECTION:
            if addressed_seq_by_trigger.get(eid, 0) > eseq:
                continue
            unresolved.append({
                "kind": "cross_objection",
                "event_id": eid,
                "trigger_event_id": eid,
                "timestamp": evt["timestamp"],
                "summary": evt.get("content", "")[:240],
            })
        elif (
            evt.get("event_type") == TimelineEventType.OWNER_SIGNAL
            and (evt.get("signal_meta") or {}).get("signal_kind") == OwnerSignalKind.UNEASE
        ):
            if addressed_seq_by_trigger.get(eid, 0) > eseq:
                continue
            unresolved.append({
                "kind": "owner_unease",
                "event_id": eid,
                "trigger_event_id": eid,
                "timestamp": evt["timestamp"],
                "summary": evt.get("content", "")[:240] or "Owner違和感サイン",
            })
        elif reflex == ReflexKind.SURFACE_SMOOTHING_RISK:
            eval_ids = [str(tid) for tid in (robs.get("evaluated_trigger_ids") or [])]
            if not eval_ids and robs.get("trigger_event_id"):
                eval_ids = [str(robs["trigger_event_id"])]
            # Round 7 P2-2: Keep recorded primary trigger while it remains unaddressed; switch to remaining only once solved.
            still_unaddressed = [tid for tid in eval_ids if addressed_seq_by_trigger.get(tid, 0) < eseq]
            if eval_ids and not still_unaddressed:
                continue
            recorded_primary = str(robs.get("trigger_event_id") or "")
            if recorded_primary and recorded_primary in still_unaddressed:
                active_trigger_id = recorded_primary
            else:
                active_trigger_id = still_unaddressed[-1] if still_unaddressed else (recorded_primary or eid)
            unresolved.append({
                "kind": "surface_smoothing_risk",
                "event_id": eid,
                "trigger_event_id": active_trigger_id,
                "unresolved_trigger_ids": still_unaddressed,
                "timestamp": evt["timestamp"],
                "summary": evt.get("content", "")[:240],
            })
    return unresolved


def build_handoff_anchor(
    room_state: dict[str, Any],
    *,
    now_utc: str | None = None,
    is_simulated: bool | None = None,
    half_life_sec: float = DEFAULT_HALF_LIFE_SEC,
) -> dict[str, Any]:
    """Build a canonical 4-layer handoff anchor strictly scoped to current room_epoch and mode."""
    room = room_state["room"]
    room_epoch = int(room.get("room_epoch", 0))
    target_sim = resolve_effective_simulation_mode(room_state, is_simulated=is_simulated)
    delib = room_state.get("deliberation") or make_empty_deliberation_state()
    events = [
        evt
        for evt in delib.get("timeline_events", [])
        if event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=target_sim)
    ]
    now_iso = normalize_iso_utc(now_utc)
    now_dt = parse_iso_utc(now_iso) or datetime.now(UTC)

    adopted_anchors = [
        {
            "item_id": item.get("item_id"),
            "title": item.get("title", ""),
            "content": item.get("content", ""),
            "board_revision": item.get("board_revision"),
        }
        for item in (room_state.get("board") or {}).get("items", [])
    ]

    fact_anchors = [
        {
            "event_id": evt["event_id"],
            "timestamp": evt["timestamp"],
            "artifact_kind": (evt.get("reality_meta") or {}).get("artifact_kind", "other"),
            "title": (evt.get("reality_meta") or {}).get("title", ""),
            "source_ref": (evt.get("reality_meta") or {}).get("source_ref", ""),
            "content_sha256": (evt.get("reality_meta") or {}).get("content_sha256", ""),
            "excerpt": evt.get("content", "")[:400],
        }
        for evt in events
        if evt.get("layer") == InfoLayer.FACT and evt.get("event_type") == TimelineEventType.REALITY_INJECTION
    ][-10:]

    # Round 4/6 P2-2: Resolve frictions across full scoped history BEFORE limiting display count to 8!
    unresolved_frictions = compute_unresolved_frictions(events)[-8:]

    resurfaced_cores: list[dict[str, Any]] = []
    for frag in delib.get("field_fragments", []):
        if not fragment_in_scope(frag, room_epoch=room_epoch, target_is_simulated=target_sim):
            continue
        rc, base_act, base_ts = _fragment_mode_metrics(frag, target_is_simulated=target_sim)
        if rc <= 0:
            continue
        last_dt = parse_iso_utc(base_ts) or now_dt
        elapsed = max(0.0, (now_dt - last_dt).total_seconds())
        resurfaced_cores.append({
            "fragment_id": frag["fragment_id"],
            "layer": frag["layer"],
            "summary": frag.get("summary", ""),
            "resurface_count": rc,
            "current_activation": compute_decayed_activation(base_act, elapsed, half_life_sec=half_life_sec),
            "source_ref": frag.get("source_ref", ""),
        })
    resurfaced_cores.sort(key=lambda item: (item["resurface_count"], item["current_activation"]), reverse=True)

    return {
        "room_id": room["room_id"],
        "room_name": room.get("name", ""),
        "room_epoch": room_epoch,
        "is_simulated_scope": target_sim,
        "context_revision": int(room.get("active_context_revision", 0)),
        "board_revision": int(room.get("board_revision", 0)),
        "generated_at": now_iso,
        "adopted_anchors": adopted_anchors,
        "fact_anchors": fact_anchors,
        "unresolved_frictions": unresolved_frictions,
        "resurfaced_cores": resurfaced_cores[:6],
        "silence_state": {
            "silence_brake_active": bool(delib.get("silence_brake_active", False)),
            "silence_brake_reason": delib.get("silence_brake_reason"),
        },
    }


@runtime_checkable
class MetaObserverProtocol(Protocol):
    """Pluggable port for an independent self-observation organ (local stdlib or future small GPU box)."""

    observer_id: str
    observer_kind: str

    def observe(
        self,
        room_state: dict[str, Any],
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict[str, Any]:
        ...


class DeterministicMetaObserver:
    """Zero-dependency, 0-LLM independent meta-observer over time-axis and trigger-reflex state.

    All outputs are strictly `advisory_only=True` and never alter Outer Hard Locks.
    """

    observer_id: str = "deterministic-local-v1"
    observer_kind: str = "deterministic_local"

    def __init__(self, *, half_life_sec: float = DEFAULT_HALF_LIFE_SEC) -> None:
        self.half_life_sec = float(half_life_sec)

    def observe(
        self,
        room_state: dict[str, Any],
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict[str, Any]:
        now_iso = normalize_iso_utc(now_utc)
        now_dt = parse_iso_utc(now_iso) or datetime.now(UTC)
        room = room_state.get("room") or {}
        room_epoch = int(room.get("room_epoch", 0))
        resolved_override = (
            is_simulated
            if is_simulated is not None
            else room_state.get("resolved_is_simulated")
        )
        target_sim = resolve_effective_simulation_mode(room_state, is_simulated=resolved_override)

        delib = room_state.get("deliberation") or make_empty_deliberation_state()
        all_events: list[dict[str, Any]] = list(delib.get("timeline_events") or [])
        all_scoped_events = [
            evt
            for evt in all_events
            if event_in_scope(evt, room_epoch=room_epoch, target_is_simulated=target_sim)
        ]
        scoped_events = all_scoped_events[-OBSERVE_EVENT_SCAN_WINDOW:]

        # Round 5 P2-5: Scope-filter ALL events by (room_epoch, mode), apply the recent 200-event window,
        # and count isolated records within that exact in-scope window.
        recent_mode_window = [
            evt
            for evt in all_events
            if _event_matches_mode_and_epoch(evt, room_epoch=room_epoch, target_is_simulated=target_sim)
        ][-OBSERVE_EVENT_SCAN_WINDOW:]
        isolated_count = sum(
            1
            for evt in recent_mode_window
            if evt.get("accepted_into_current_view") is not True or bool(evt.get("isolation_reasons"))
        )

        layer_counts = {layer.value: 0 for layer in InfoLayer}
        brake_silence_count = 0
        maturation_silence_count = 0
        reflex_summary = {
            ReflexKind.GROUNDED_INITIAL_WITH_FACT.value: 0,
            ReflexKind.FACT_GROUNDED_DIVERGENT.value: 0,
            ReflexKind.FACT_GROUNDED_SIMILAR.value: 0,
            ReflexKind.FRICTION_ADDRESSED.value: 0,
            ReflexKind.SURFACE_SMOOTHING_RISK.value: 0,
            ReflexKind.CROSS_OBJECTION.value: 0,
            ReflexKind.AUDIT_FAILED.value: 0,
            ReflexKind.HELD_SILENCE.value: 0,
            ReflexKind.PROCEEDED.value: 0,
        }

        fact_by_id: dict[str, dict[str, Any]] = {
            str(evt["event_id"]): evt
            for evt in all_scoped_events
            if evt.get("layer") == InfoLayer.FACT and evt.get("event_type") == TimelineEventType.REALITY_INJECTION
        }

        def _effective_reflex_kind(evt: dict[str, Any]) -> str | None:
            rk = ((evt.get("nonverbal") or {}).get("reflex_observation") or {}).get("reflex_kind")
            if evt.get("event_type") == TimelineEventType.AI_TURN and rk in _RESOLVED_REFLEX_KINDS:
                if not _effective_resolved_ids_from_ai_turn(evt, fact_by_id):
                    return ReflexKind.SURFACE_SMOOTHING_RISK.value
            return rk

        for evt in scoped_events:
            layer = evt.get("layer")
            if layer in layer_counts:
                layer_counts[layer] += 1
            nv = evt.get("nonverbal") or {}
            phase = nv.get("silence_phase")
            if phase == SilencePhase.BRAKE_SILENCE:
                brake_silence_count += 1
            elif phase == SilencePhase.MATURATION_SILENCE:
                maturation_silence_count += 1
            rk = _effective_reflex_kind(evt)
            if rk in reflex_summary:
                reflex_summary[rk] += 1

        elapsed_since_last: float | None = None
        if scoped_events:
            last_dt = parse_iso_utc(scoped_events[-1].get("timestamp"))
            if last_dt is not None:
                elapsed_since_last = round(max(0.0, (now_dt - last_dt).total_seconds()), 3)

        all_scoped_frags = [
            frag
            for frag in (delib.get("field_fragments") or [])
            if fragment_in_scope(frag, room_epoch=room_epoch, target_is_simulated=target_sim)
        ]
        scoped_frags = all_scoped_frags[-RESURFACE_SCAN_WINDOW:]

        active_fragments = 0
        cooling_fragments = 0
        resurfaced_total = 0
        resurfaced_preview: list[dict[str, Any]] = []
        fragment_snapshots: list[dict[str, Any]] = []
        for frag in scoped_frags:
            rc, base_act, base_ts = _fragment_mode_metrics(frag, target_is_simulated=target_sim)
            last_dt = parse_iso_utc(base_ts) or now_dt
            elapsed = max(0.0, (now_dt - last_dt).total_seconds())
            cur_act = compute_decayed_activation(base_act, elapsed, half_life_sec=self.half_life_sec)
            fragment_snapshots.append({
                "fragment_id": frag["fragment_id"],
                "layer": frag["layer"],
                "current_activation": cur_act,
                "resurface_count": rc,
            })
            if cur_act >= 0.45:
                active_fragments += 1
            elif cur_act >= 0.10:
                cooling_fragments += 1
            if rc > 0:
                resurfaced_total += rc
                resurfaced_preview.append({
                    "fragment_id": frag["fragment_id"],
                    "layer": frag["layer"],
                    "summary": frag.get("summary", ""),
                    "resurface_count": rc,
                    "current_activation": cur_act,
                })

        ai_turns_without_external_grounding = 0
        for evt in reversed(scoped_events):
            etype = evt.get("event_type")
            nv = evt.get("nonverbal") or {}
            if etype == TimelineEventType.REALITY_INJECTION:
                break
            if etype == TimelineEventType.CROSS_AUDIT and nv.get("stance") == NonverbalStance.OBJECTION:
                break
            if etype == TimelineEventType.AI_TURN:
                ai_turns_without_external_grounding += 1

        # Round 4 P2-2: Share exact per-trigger unresolved friction computation with handoff anchor!
        unresolved_list = compute_unresolved_frictions(all_scoped_events)
        unresolved_smoothing = any(item["kind"] == "surface_smoothing_risk" for item in unresolved_list)

        recent_window = scoped_events[-8:]
        last_grounded_seq = 0
        last_grounded_kind: str | None = None
        recent_grounded = 0
        for evt in recent_window:
            rk = _effective_reflex_kind(evt)
            seq_val = int(evt.get("seq", 0))
            if rk in _RESOLVED_REFLEX_KINDS:
                recent_grounded += 1
                if seq_val >= last_grounded_seq:
                    last_grounded_seq = seq_val
                    last_grounded_kind = rk
        recent_objections = sum(
            1
            for evt in recent_window
            if evt.get("event_type") == TimelineEventType.CROSS_AUDIT
            and (evt.get("nonverbal") or {}).get("stance") == NonverbalStance.OBJECTION
        )

        indicator_reasons: list[dict[str, str]] = []
        total_ai_turns = sum(1 for evt in scoped_events if evt.get("event_type") == TimelineEventType.AI_TURN)

        if total_ai_turns == 0 and layer_counts[InfoLayer.FACT] == 0:
            bias_indicator = BiasLensIndicator.INSUFFICIENT_DATA.value
            indicator_reasons.append({
                "code": "initial_state",
                "detail": "観測対象となる応答・外部現物がまだありません。",
            })
        elif unresolved_smoothing:
            bias_indicator = BiasLensIndicator.SURFACE_CURTAIN_RISK.value
            indicator_reasons.append({
                "code": "surface_smoothing_detected",
                "detail": "配信済みの外部現物または違和感・異議に対し、参照変化が薄い応答が観測されました。",
            })
        elif ai_turns_without_external_grounding >= 3:
            bias_indicator = BiasLensIndicator.SURFACE_CURTAIN_RISK.value
            indicator_reasons.append({
                "code": "closed_loop_without_reality",
                "detail": "直近の外部現物や異議の割り込みがないまま AI 応答が 3 ターン以上連続しています。",
            })
        elif recent_grounded >= 1 or (resurfaced_total >= 1 and (layer_counts[InfoLayer.FACT] >= 1 or recent_objections >= 1)):
            bias_indicator = BiasLensIndicator.ESSENCE_LENS_SIGNAL.value
            if recent_grounded >= 1:
                indicator_reasons.append({
                    "code": "fact_or_friction_grounded_response",
                    "detail": "配信済みの外部現物や摩擦を踏まえた根拠応答が観測されています。",
                })
            if resurfaced_total >= 1:
                indicator_reasons.append({
                    "code": "cross_time_resurfacing",
                    "detail": "時間経過で冷めていた過去断片が別文脈・現物を通じて再浮上しました。",
                })
        else:
            bias_indicator = BiasLensIndicator.BALANCED_INQUIRY.value
            indicator_reasons.append({
                "code": "balanced_flow",
                "detail": "特段の表層偏り兆候はなく通常進行中です。",
            })

        last_scoped_evt_id = str(scoped_events[-1].get("event_id") or "") if scoped_events else ""
        # Round 7/8 P2: Determine whether the latest event caused a valid resurface across all in-scope fragments
        # (independent of the display window, and never trusting stale pre-migration archival IDs).
        last_event_resurfaced = bool(
            last_scoped_evt_id
            and any(
                (
                    frag.get("sim_last_resurfaced_by_event_id")
                    if (target_sim and _is_shared_mode_event(frag.get("layer"), frag.get("event_type")))
                    else frag.get("last_resurfaced_by_event_id")
                )
                == last_scoped_evt_id
                for frag in all_scoped_frags
            )
        )

        if delib.get("silence_brake_active"):
            peripheral_cue = {
                "level": "paused",
                "code": "brake_silence_active",
                "label": "自動確認を一時静止中（ブレーキ沈黙）",
            }
        elif bias_indicator == BiasLensIndicator.SURFACE_CURTAIN_RISK:
            peripheral_cue = {
                "level": "attention",
                "code": "surface_curtain_risk",
                "label": "会話だけで閉じ気味（現物や別視点を当てると確認しやすい状態）",
            }
        elif resurfaced_total >= 1 and last_event_resurfaced:
            peripheral_cue = {
                "level": "positive",
                "code": "fragment_resurfaced",
                "label": "少し前の論点が今の話と再接続しました",
            }
        elif bias_indicator == BiasLensIndicator.ESSENCE_LENS_SIGNAL:
            if last_grounded_kind == ReflexKind.FACT_GROUNDED_SIMILAR.value:
                cue_label = "外部情報を踏まえつつ従来の流れを維持しています"
            else:
                cue_label = "外部情報や指摘を踏まえた応答が観測されています"
            peripheral_cue = {
                "level": "positive",
                "code": "essence_lens_signal",
                "label": cue_label,
            }
        elif maturation_silence_count > 0 and scoped_events and (scoped_events[-1].get("nonverbal") or {}).get("silence_phase") == SilencePhase.MATURATION_SILENCE:
            peripheral_cue = {
                "level": "quiet",
                "code": "maturation_silence",
                "label": "すぐ結論へ潰さず静かに保持中",
            }
        else:
            peripheral_cue = {
                "level": "quiet",
                "code": "quiet_normal",
                "label": "通常観測中",
            }

        silence_total = brake_silence_count + maturation_silence_count
        silence_ratio = round(silence_total / len(scoped_events), 4) if scoped_events else 0.0

        return {
            "observer_id": self.observer_id,
            "observer_kind": self.observer_kind,
            "observed_at": now_iso,
            "is_simulated_scope": target_sim,
            "advisory_only": True,
            "time_axis": {
                "elapsed_since_last_event_sec": elapsed_since_last,
                "active_fragments": active_fragments,
                "cooling_fragments": cooling_fragments,
                "resurfaced_count": resurfaced_total,
                "resurfaced_fragments": resurfaced_preview[:6],
                "fragment_activations": fragment_snapshots[-20:],
                "silence_events": {
                    "brake_silence": brake_silence_count,
                    "maturation_silence": maturation_silence_count,
                    "silence_ratio": silence_ratio,
                },
                "unresolved_friction_count": len(unresolved_list),
            },
            "layer_counts": layer_counts,
            "isolated_event_count": isolated_count,
            "reflex_summary": reflex_summary,
            "bias_lens_indicator": bias_indicator,
            "indicator_reasons": indicator_reasons,
            "peripheral_cue": peripheral_cue,
        }
