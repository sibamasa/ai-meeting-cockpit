"""Local HTTP server and orchestration runtime for AI Meeting Cockpit."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import sys
import threading
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.live_adapters import ALLOWED_CODEX_EFFORTS, CodexAdapter, read_codex_config_defaults
from core.controller import ContextValve, MeetingController
from core.deliberation import DeterministicMetaObserver, MetaObserverProtocol
from core.lock import SingleInstanceLock

STATIC_DIR = Path(__file__).resolve().parent / "static"
DEFAULT_RUNTIME_DIR = REPO_ROOT / "runtime"
DEFAULT_NEON_MODEL = "gemini-4-neon-xhigh"
DEFAULT_UI_LEASE_SEC = 30.0
DEFAULT_JOIN_REQUEST_TTL_SEC = 90.0
DEFAULT_DISPATCH_ACK_TIMEOUT_SEC = 60.0
OWNER_TOKEN_PLACEHOLDER = "__COCKPIT_OWNER_TOKEN__"
OWNER_SESSION_COOKIE = "cockpit_owner_session"
ALLOWED_UPLOAD_MIMES = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/webp": ".webp",
    "image/gif": ".gif",
}
UPLOAD_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]+\.(png|jpg|webp|gif)$")
MAX_UPLOAD_BYTES = 10 * 1024 * 1024
MAX_JSON_BODY_BYTES = 256 * 1024
MAX_UPLOAD_JSON_BODY_BYTES = 15 * 1024 * 1024


class _PayloadTooLargeError(Exception):
    """Raised before reading an oversized HTTP JSON request body (P2-5)."""

NEON_MODEL_OPTIONS = [
    {"id": "gemini-4-neon", "label": "Gemini 4 Neon（推奨）", "supports_effort": True},
    {"id": "gemini-4-carbon", "label": "Gemini 4 Carbon", "supports_effort": True},
    {"id": "gemini-4-hydrogen", "label": "Gemini 4 Hydrogen（軽量高速）", "supports_effort": True},
    {"id": "claude-opus-5-5", "label": "Claude Opus 5.5", "supports_effort": False},
]
NEON_EFFORT_OPTIONS = [
    {"id": "low", "label": "Low"},
    {"id": "medium", "label": "Medium（公式標準）"},
    {"id": "high", "label": "High"},
    {"id": "xhigh", "label": "Extra（xhigh）"},
]
CODEX_MODEL_OPTIONS = [
    {"id": "", "label": "ローカル既定（~/.codex/config.toml）"},
    {"id": "gpt-6.2-astra", "label": "gpt-6.2-astra"},
    {"id": "gpt-6.2-sol", "label": "gpt-6.2-sol"},
    {"id": "gpt-6.1-terra", "label": "gpt-6.1-terra"},
    {"id": "gpt-6.1-sol", "label": "gpt-6.1-sol"},
]
CODEX_EFFORT_OPTIONS = [
    {"id": "low", "label": "low（最速・省枠）"},
    {"id": "medium", "label": "medium（既定バランス）"},
    {"id": "high", "label": "high"},
    {"id": "xhigh", "label": "xhigh"},
    {"id": "max", "label": "max"},
    {"id": "ultra", "label": "ultra"},
]


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_once_snapshot(
    snapshots_root: Path,
    room_id: str,
    context_revision: int,
    request_id: str,
    snapshot: dict[str, Any],
) -> tuple[str | None, str | None, str | None]:
    """Persist an immutable (write-once) frozen scene snapshot on disk; returns (path, err_kind, err_detail)."""
    try:
        room_dir = snapshots_root / room_id
        room_dir.mkdir(parents=True, exist_ok=True)
        path = room_dir / f"r{context_revision}_{request_id[:8]}.json"
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(snapshot, fp, ensure_ascii=False, indent=2)
            fp.flush()
        return str(path), None, None
    except FileExistsError as exc:
        return None, "snapshot_already_exists", str(exc)
    except Exception as exc:
        return None, "snapshot_write_failed", str(exc)


class CockpitRuntime:
    """Connects MeetingController, Codex live/mock workers, and the official Antigravity Sidecar bridge."""

    def __init__(
        self,
        store_path: Path,
        bridge_state_path: Path,
        *,
        disable_adopt: bool = False,
        start_workers: bool = True,
        codex_adapter: CodexAdapter | None = None,
        ui_lease_sec: float | None = DEFAULT_UI_LEASE_SEC,
        join_request_ttl_sec: float = DEFAULT_JOIN_REQUEST_TTL_SEC,
        dispatch_ack_timeout_sec: float = DEFAULT_DISPATCH_ACK_TIMEOUT_SEC,
        owner_bootstrap_token: str | None = None,
        meta_observer: MetaObserverProtocol | None = None,
    ) -> None:
        self.store_path = Path(store_path).resolve()
        self.bridge_state_path = Path(bridge_state_path).resolve()
        self.disable_adopt = bool(disable_adopt)
        self.ui_lease_sec = float(ui_lease_sec) if ui_lease_sec is not None else None
        self.join_request_ttl_sec = max(1.0, float(join_request_ttl_sec))
        self.dispatch_ack_timeout_sec = max(1.0, float(dispatch_ack_timeout_sec))
        self.server_instance_id: str = uuid.uuid4().hex[:12]

        # Round2 P1-1 / Round4 P1-1: Separate public viewing from Owner privilege via a one-time
        # bootstrap secret. Pop from process env immediately so child processes (Codex / Sidecar)
        # NEVER inherit it and a restart in the same shell NEVER reuses it.
        env_bootstrap = (os.environ.pop("COCKPIT_OWNER_BOOTSTRAP_TOKEN", "") or "").strip()
        self._owner_bootstrap_token: str = (
            owner_bootstrap_token.strip()
            if owner_bootstrap_token and owner_bootstrap_token.strip()
            else (env_bootstrap or secrets.token_urlsafe(32))
        )
        self._owner_bootstrap_consumed: bool = False
        self._owner_sessions: dict[str, str] = {}

        self._started_mono: float = time.monotonic()
        self._last_ui_seen_mono: float | None = None
        self._last_ui_seen_iso: str | None = None

        # F03: Reject dual server launches against the same JSON store.
        self._instance_lock = SingleInstanceLock(self.store_path.with_suffix(".lock"))
        self._instance_lock.acquire()

        try:
            self.controller = MeetingController(store_path=self.store_path)
            self._meta_observer: MetaObserverProtocol = meta_observer or DeterministicMetaObserver()
            self.snapshots_dir = self.bridge_state_path.parent / "snapshots"
            self._lock = threading.RLock()
            self._shutdown = threading.Event()
            # Round4 P2-3: Track in-flight HTTP handlers so stop_workers() waits for BOTH workers and HTTP handlers
            # before releasing the store lock and rejects new authorizations once shutdown begins.
            self._http_cond = threading.Condition()
            self._http_inflight: int = 0

            # Runtime-only live dispatch queue tracking (prevents auto-resending stale queued jobs after restart).
            self._active_session_dispatch_ids: set[str] = set()
            self._claimed_by_sidecar: set[str] = set()
            self._claimed_mock_neon: set[str] = set()
            # Round2 P1-8: Retain completed in-memory outcomes whose final disk save transiently failed
            # so subsequent worker steps retry persistence WITHOUT re-spawning external providers.
            self._pending_review_commits: dict[str, dict[str, Any]] = {}
            self._pending_direct_commits: dict[str, dict[str, Any]] = {}

            self._bridge_heartbeat: dict[str, Any] = {
                "connected": False,
                "last_seen_at": None,
                "pid": None,
                "agentapi_available": False,
                "agentapi_path": None,
            }
            self._last_join_results: dict[str, dict[str, Any]] = {}
            self._last_join_result: dict[str, Any] | None = None

            self._bridge_meta = self._load_bridge_meta()
            self.codex = codex_adapter or CodexAdapter(
                workdir=REPO_ROOT,
                model=str(self._bridge_meta.get("codex_model", "") or ""),
                reasoning_effort=str(self._bridge_meta.get("codex_effort", "medium") or "medium"),
            )

            # F03 / Round4 single-store: Absorb legacy bridge_state sessions as unverified/retired,
            # then quarantine ALL leftover queued/dispatching/running/reviewing/delivery_unknown work BEFORE workers start.
            self._startup_quarantine = self._quarantine_and_sync_on_startup()

            self._threads: list[threading.Thread] = []
            if start_workers:
                self._threads = [
                    threading.Thread(target=self._review_worker_loop, name="review-worker", daemon=True),
                    threading.Thread(target=self._direct_codex_worker_loop, name="direct-codex-worker", daemon=True),
                    threading.Thread(target=self._mock_neon_worker_loop, name="mock-neon-worker", daemon=True),
                ]
                for th in self._threads:
                    th.start()
        except Exception:
            self._instance_lock.release()
            raise

    @property
    def owner_bootstrap_token(self) -> str:
        return self._owner_bootstrap_token

    def consume_owner_bootstrap(self, provided_bootstrap: str | None) -> tuple[str, str] | None:
        """Redeem the one-time Owner bootstrap secret exactly once for a (session_id, csrf_token) pair (Round2 P1-1)."""
        if not provided_bootstrap or not isinstance(provided_bootstrap, str):
            return None
        with self._lock:
            if self._owner_bootstrap_consumed:
                return None
            if not secrets.compare_digest(provided_bootstrap, self._owner_bootstrap_token):
                return None
            self._owner_bootstrap_consumed = True
            session_id = secrets.token_urlsafe(32)
            csrf_token = secrets.token_urlsafe(32)
            self._owner_sessions[session_id] = csrf_token
            return session_id, csrf_token

    def get_csrf_for_owner_session(self, session_id: str | None) -> str | None:
        if not session_id:
            return None
        with self._lock:
            return self._owner_sessions.get(session_id)

    def verify_owner_session_and_token(
        self,
        *,
        session_id: str | None,
        csrf_token: str | None,
    ) -> tuple[bool, str]:
        """Verify BOTH HttpOnly Owner session cookie and matching X-Cockpit-Owner-Token header (Round2 P1-1)."""
        if not session_id:
            return False, "missing_owner_session"
        with self._lock:
            expected_csrf = self._owner_sessions.get(session_id)
        if not expected_csrf:
            return False, "invalid_owner_session"
        if not csrf_token:
            return False, "missing_owner_token"
        if not secrets.compare_digest(csrf_token, expected_csrf):
            return False, "invalid_owner_token"
        return True, "owner_session_cookie_and_token"

    def _load_bridge_meta(self) -> dict[str, Any]:
        """Load lightweight model/UI preferences from bridge_state.json; external sessions live in the single store."""
        base: dict[str, Any] = {
            "neon_model": DEFAULT_NEON_MODEL,
            "codex_model": "",
            "codex_effort": "medium",
            "default_mode": "live",
        }
        if self.bridge_state_path.is_file():
            try:
                loaded = json.loads(self.bridge_state_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    base.update(loaded)
            except Exception:
                pass
        if not base.get("neon_model"):
            base["neon_model"] = DEFAULT_NEON_MODEL
        return base

    def _save_bridge_meta(self) -> None:
        """Persist lightweight model settings only (NEVER external session authority — Round4 single-store)."""
        payload = {
            "neon_model": self._bridge_meta.get("neon_model") or DEFAULT_NEON_MODEL,
            "codex_model": self._bridge_meta.get("codex_model") or "",
            "codex_effort": self._bridge_meta.get("codex_effort") or "medium",
            "default_mode": self._bridge_meta.get("default_mode") or "live",
        }
        self.bridge_state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.bridge_state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.bridge_state_path)

    def mark_session_tainted(self, room_id: str, lane: str, reason: str, *, bump_generation: bool = False) -> None:
        """Delegate session tainting directly to the single JSON store (Round4 single-store consolidation)."""
        self.controller.taint_external_session(room_id, lane, reason, bump_generation=bump_generation)

    def get_active_codex_thread(self, room_id: str, expected_epoch: int | None = None) -> str | None:
        """Return active reusable Codex thread_id from the single JSON store."""
        return self.controller.get_active_external_session(room_id, "codex")

    def get_active_neon_conversation(self, room_id: str, expected_epoch: int | None = None) -> str | None:
        """Return active reusable NEON conversation_id from the single JSON store."""
        return self.controller.get_active_external_session(room_id, "neon")

    def _quarantine_and_sync_on_startup(self) -> dict[str, Any]:
        """Absorb any legacy bridge_state session IDs as unverified, then quarantine leftover work before workers start."""
        # Round4 P1-3 / single-store: Any session IDs still sitting only in legacy bridge_state.json are imported
        # into the single store as unverified/retired so they are never blindly trusted or re-attached.
        self.controller.import_legacy_bridge_sessions(self._bridge_meta)

        summary = self.controller.quarantine_unprocessed_on_startup()
        epochs = self.controller.list_room_epochs()
        for rid, ep in epochs.items():
            self.codex.processes.sync_room_epoch(rid, ep)

        codex_ok = self.codex.status_info()["available"]
        for room in self.controller.list_rooms():
            rid = room["room_id"]
            conv_id = self.get_active_neon_conversation(rid)
            if not room.get("stopped"):
                self.controller.set_connection_state(
                    rid,
                    "neon",
                    "idle" if conv_id else "disconnected",
                    detail=f"conversation_id={conv_id}" if conv_id else "部屋別遅延作成待ち",
                )
                self.controller.set_connection_state(
                    rid,
                    "codex",
                    "idle" if codex_ok else "error",
                    detail="ChatGPT認証CLI準備完了" if codex_ok else "codex.exe未検出",
                )
        return summary

    def begin_http_request(self) -> bool:
        """Register an active HTTP handler; rejects new requests once shutdown has begun (Round4 P2-3)."""
        with self._http_cond:
            if self._shutdown.is_set():
                return False
            self._http_inflight += 1
            return True

    def end_http_request(self) -> None:
        with self._http_cond:
            self._http_inflight = max(0, self._http_inflight - 1)
            if self._http_inflight == 0:
                self._http_cond.notify_all()

    def stop_workers(self, timeout: float = 5.0) -> bool:
        """Stop workers AND wait for in-flight HTTP handlers before releasing the store lock (P2-2/Round4 P2-3)."""
        with self._http_cond:
            self._shutdown.set()
        self.codex.processes.terminate_all()
        deadline = time.monotonic() + max(0.0, float(timeout))
        for th in self._threads:
            if th.is_alive():
                remaining = max(0.0, deadline - time.monotonic())
                th.join(timeout=remaining)
        with self._http_cond:
            while self._http_inflight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._http_cond.wait(timeout=remaining)
            inflight_remaining = self._http_inflight
        alive = [th.name for th in self._threads if th.is_alive()]
        if alive or inflight_remaining > 0:
            print(
                f"[cockpit-runtime] WARNING: keeping store lock because workers={alive} http_inflight={inflight_remaining}",
                file=sys.stderr,
                flush=True,
            )
            return False
        self._instance_lock.release()
        return True

    def close(self, timeout: float = 5.0) -> bool:
        return self.stop_workers(timeout=timeout)

    def create_room(
        self,
        *,
        name: str,
        goal: str = "",
        constraints: list[str] | None = None,
        experiment_mode: bool = False,
        room_id: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            room = self.controller.create_room(
                name=name,
                goal=goal,
                constraints=constraints,
                experiment_mode=experiment_mode,
                room_id=room_id,
            )
            rid = room["room_id"]
            self.codex.processes.sync_room_epoch(rid, int(room["room_epoch"]))
            codex_ok = self.codex.status_info()["available"]
            self.controller.set_connection_state(rid, "neon", "disconnected", detail="部屋別遅延作成待ち")
            self.controller.set_connection_state(
                rid,
                "codex",
                "idle" if codex_ok else "error",
                detail="ChatGPT認証CLI準備完了" if codex_ok else "codex.exe未検出",
            )
            return room

    def update_model_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            codex_model = payload.get("codex_model")
            codex_effort = payload.get("codex_effort")
            neon_model = payload.get("neon_model")
            reset_room = payload.get("reset_codex_thread_room")

            if codex_model is not None:
                m = str(codex_model).strip()
                if m and not re.fullmatch(r"[a-zA-Z0-9._-]{1,80}", m):
                    raise ValueError("invalid codex model name")
                self.codex.configure(model=m)
                self._bridge_meta["codex_model"] = m

            if codex_effort is not None:
                eff = str(codex_effort).strip().lower()
                if eff not in ALLOWED_CODEX_EFFORTS:
                    raise ValueError(f"unsupported codex effort: {eff}")
                self.codex.configure(reasoning_effort=eff)
                self._bridge_meta["codex_effort"] = eff

            if neon_model is not None:
                nm = str(neon_model).strip()
                if nm and not re.fullmatch(r"[a-zA-Z0-9._-]{1,80}", nm):
                    raise ValueError("invalid neon model name")
                self._bridge_meta["neon_model"] = nm or DEFAULT_NEON_MODEL

            if reset_room:
                rid = str(reset_room).strip()
                self.controller.reset_external_session(rid, "codex", reason="manual_reset")

            self._save_bridge_meta()
            return {"ok": True, "bridge": self.get_bridge_status()}

    def set_meta_observer(self, observer: MetaObserverProtocol) -> dict[str, str]:
        """Swap the independent self-observation organ (e.g., local stdlib or future external GPU observer)."""
        if not isinstance(observer, MetaObserverProtocol):
            raise TypeError("observer must implement MetaObserverProtocol")
        with self._lock:
            self._meta_observer = observer
            return self.get_meta_observer_info()

    def get_meta_observer_info(self) -> dict[str, Any]:
        with self._lock:
            obs = self._meta_observer
            return {
                "observer_id": str(getattr(obs, "observer_id", "unknown")),
                "observer_kind": str(getattr(obs, "observer_kind", "unknown")),
                "advisory_only": True,
            }

    def get_room_deliberation(
        self,
        room_id: str,
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            obs = self._meta_observer
        return self.controller.get_deliberation_view(
            room_id,
            observer=obs,
            now_utc=now_utc,
            is_simulated=is_simulated,
        )

    def apply_owner_signal_with_gate(
        self,
        room_id: str,
        *,
        signal_kind: str,
        note: str = "",
        target_event_id: str | None = None,
        actor: str = "owner",
        actor_verification: str = "direct_controller",
    ) -> dict[str, Any]:
        """Serialize silence_brake commit with ProcessRegistry._gate so unspawned reviews observe brake before Popen (P1-5)."""
        clean_kind = (signal_kind if isinstance(signal_kind, str) else "").strip().lower()
        if clean_kind == "silence_brake":
            return self.codex.processes.run_under_gate(
                lambda: self.controller.record_owner_signal(
                    room_id=room_id,
                    signal_kind=signal_kind,
                    note=note,
                    target_event_id=target_event_id,
                    actor=actor,
                    actor_verification=actor_verification,
                )
            )
        return self.controller.record_owner_signal(
            room_id=room_id,
            signal_kind=signal_kind,
            note=note,
            target_event_id=target_event_id,
            actor=actor,
            actor_verification=actor_verification,
        )

    def get_bridge_status(self) -> dict[str, Any]:
        with self._lock:
            self.controller.prune_expired_join_requests()
            hb = dict(self._bridge_heartbeat)
            last_seen = hb.get("last_seen_at")
            connected = False
            if last_seen:
                try:
                    dt = datetime.fromisoformat(last_seen)
                    connected = (datetime.now(timezone.utc) - dt).total_seconds() < 8.0
                except Exception:
                    connected = False
            hb["connected"] = connected
            codex_info = self.codex.status_info()
            active_codex_threads = self.controller.list_active_external_sessions("codex")
            active_neon_convs = self.controller.list_active_external_sessions("neon")
            primary_neon_conv = active_neon_convs.get("room-a") or next(
                (cid for cid in active_neon_convs.values() if cid), None
            )
            pending_joins = self.controller.list_pending_join_requests()
            pending_join_rooms = sorted({jr["room_id"] for jr in pending_joins})
            neon_meta_a = self.controller.get_external_session_meta("room-a", "neon") if "room-a" in active_neon_convs else {}
            return {
                "sidecar": hb,
                "neon_conversation_id": primary_neon_conv,
                "neon_conversations": {
                    rid: (cid[:8] + "..." if cid else None)
                    for rid, cid in active_neon_convs.items()
                    if cid
                },
                "neon_joined_at": neon_meta_a.get("updated_at"),
                "neon_model": self._bridge_meta.get("neon_model") or DEFAULT_NEON_MODEL,
                "join_pending": bool(pending_joins),
                "pending_join_rooms": pending_join_rooms,
                "last_join_result": self._last_join_result,
                "codex": codex_info,
                "codex_threads": {
                    rid: (tid[:8] + "..." if tid else None)
                    for rid, tid in active_codex_threads.items()
                    if tid
                },
                "disable_adopt": self.disable_adopt,
                "ui_lease_sec": self.ui_lease_sec,
                "meta_observer": self.get_meta_observer_info(),
                "model_catalog": {
                    "neon_models": NEON_MODEL_OPTIONS,
                    "neon_efforts": NEON_EFFORT_OPTIONS,
                    "codex_models": CODEX_MODEL_OPTIONS,
                    "codex_efforts": CODEX_EFFORT_OPTIONS,
                    "codex_defaults": read_codex_config_defaults(),
                },
            }

    def register_session_dispatch(self, dispatch: dict[str, Any]) -> None:
        with self._lock:
            self._active_session_dispatch_ids.add(dispatch["dispatch_id"])

    def _resolve_now_utc(self, *, now_utc: str | None = None, now_mono: float | None = None) -> str | None:
        if now_utc is not None:
            return now_utc
        if now_mono is not None:
            from datetime import timedelta
            origin = datetime(2026, 1, 1, tzinfo=timezone.utc)
            return (origin + timedelta(seconds=float(now_mono))).isoformat()
        return None

    def register_room_neon_session(
        self,
        *,
        room_id: str,
        conversation_id: str,
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
        require_generation: bool = False,
        dispatch_id: str | None = None,
        expected_context_revision: int | None = None,
        attempt_id: str | None = None,
        method: str = "lazy_new_conversation",
    ) -> dict[str, Any]:
        """Atomically validate and register a room's NEON session inside the single JSON store (Round4 P1-3)."""
        return self.controller.register_external_session(
            room_id=room_id,
            lane="neon",
            session_id=conversation_id,
            expected_epoch=expected_epoch,
            expected_generation=expected_generation,
            require_generation=require_generation,
            dispatch_id=dispatch_id,
            expected_context_revision=expected_context_revision,
            attempt_id=attempt_id,
            method=method,
        )

    def request_join_neon(
        self,
        *,
        room_id: str = "room-a",
        conversation_id: str | None = None,
        model: str = "",
        room_name: str = "案件A",
        title: str = "AI会議コックピット (NEON)",
        now_mono: float | None = None,
        now_utc: str | None = None,
    ) -> dict[str, Any]:
        resolved_now = self._resolve_now_utc(now_utc=now_utc, now_mono=now_mono)
        with self._lock:
            room_state = self.controller.get_room_state(room_id)
            room = room_state["room"]
            actual_room_name = room["name"]
            if room.get("stopped") or room.get("quota_halted"):
                return {"ok": False, "reason": room.get("halt_reason") or "room_stopped"}
            if conversation_id:
                reg = self.register_room_neon_session(
                    room_id=room_id,
                    conversation_id=conversation_id,
                    method="attach",
                )
                result_entry = {
                    "ok": bool(reg.get("ok")),
                    "room_id": room_id,
                    "conversation_id": conversation_id.strip(),
                    "method": "attach",
                    **({"reason": reg.get("reason")} if not reg.get("ok") else {}),
                }
                self._last_join_results[room_id] = result_entry
                self._last_join_result = result_entry
                if not reg.get("ok"):
                    return reg
                if model:
                    self._bridge_meta["neon_model"] = model
                    self._save_bridge_meta()
                return {"ok": True, "status": "attached", "room_id": room_id, "conversation_id": conversation_id.strip()}

            resolved_model = model.strip() or str(self._bridge_meta.get("neon_model") or DEFAULT_NEON_MODEL)
            res = self.controller.create_join_request(
                room_id,
                model=resolved_model,
                room_name=room_name or actual_room_name,
                title=title,
                ttl_sec=self.join_request_ttl_sec,
                now_utc=resolved_now,
            )
            if res.get("ok"):
                self._bridge_meta["neon_model"] = resolved_model
                try:
                    self._save_bridge_meta()
                except Exception:
                    pass
                self._last_join_results.pop(room_id, None)
                self._last_join_result = None
            return res

    def authorize_bridge_dispatch_launch(
        self,
        dispatch_id: str,
        *,
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        """Final pre-launch authorization gate for Sidecar before spawning agentapi (Round4 P1-6/P2-2/P2-3)."""
        if self._shutdown.is_set():
            return {"ok": False, "reason": "server_shutting_down"}
        res = self.controller.authorize_dispatch_launch(
            dispatch_id,
            expected_epoch=expected_epoch,
            expected_generation=expected_generation,
        )
        if not res.get("ok"):
            # Release Sidecar in-memory claim so a re-queued dispatch (e.g. after UI hold resume) can be claimed cleanly.
            with self._lock:
                self._claimed_by_sidecar.discard(dispatch_id)
        return res

    def authorize_bridge_join_launch(
        self,
        join_request_id: str,
        *,
        room_id: str = "",
        expected_epoch: int | None = None,
        expected_generation: int | None = None,
        now_mono: float | None = None,
        now_utc: str | None = None,
    ) -> dict[str, Any]:
        """Final pre-launch authorization gate for Sidecar join requests before spawning agentapi (Round4 P1-6/P2-2/P2-3)."""
        if self._shutdown.is_set():
            return {"ok": False, "reason": "server_shutting_down"}
        return self.controller.authorize_join_launch(
            join_request_id,
            room_id=room_id,
            expected_epoch=expected_epoch,
            expected_generation=expected_generation,
            now_utc=self._resolve_now_utc(now_utc=now_utc, now_mono=now_mono),
        )

    def handle_bridge_dispatch_failed(
        self,
        dispatch_id: str,
        *,
        error: str,
        delivery_unknown: bool = False,
        is_quota_error: bool = False,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        """Handle bridge dispatch failure; ignore stale/duplicate quota notifications, serialize active quota via shared gate (Round4 P1-7)."""
        job = self.controller.get_dispatch(dispatch_id)
        rid = job["room_id"]
        if is_quota_error:
            # Round4 P1-7: Never re-halt a resumed room or kill newer processes on duplicate/stale failure replay!
            if not self.controller.is_dispatch_active_for_failure(dispatch_id, attempt_id=attempt_id):
                return self.controller.mark_dispatch_failed(
                    dispatch_id,
                    error=error,
                    delivery_unknown=delivery_unknown,
                    is_quota_error=True,
                    attempt_id=attempt_id,
                )
            out_box: list[dict[str, Any]] = []

            def _fail_and_stop_meta() -> dict[str, Any]:
                out = self.controller.mark_dispatch_failed(
                    dispatch_id,
                    error=error,
                    delivery_unknown=delivery_unknown,
                    is_quota_error=True,
                    attempt_id=attempt_id,
                )
                out_box.append(out)
                return {
                    "room_epoch": self.controller.get_room_epoch(rid),
                    "in_flight_review_ids": [],
                    "in_flight_dispatch_ids": [dispatch_id],
                }

            _, term_results = self.codex.processes.cancel_room_with_commit(rid, _fail_and_stop_meta)
            if term_results:
                self.controller.record_audit_event(
                    rid,
                    "stop_process_results",
                    {"room_epoch": self.controller.get_room_epoch(rid), "results": term_results},
                )
            return out_box[0]

        return self.controller.mark_dispatch_failed(
            dispatch_id,
            error=error,
            delivery_unknown=delivery_unknown,
            is_quota_error=False,
            attempt_id=attempt_id,
        )

    def record_bridge_heartbeat(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            self._bridge_heartbeat = {
                "connected": True,
                "last_seen_at": _now_iso(),
                "pid": payload.get("pid"),
                "agentapi_available": bool(payload.get("agentapi_available")),
                "agentapi_path": payload.get("agentapi_path"),
            }
            return {"ok": True}

    def complete_join_request(
        self,
        payload: dict[str, Any],
        *,
        now_mono: float | None = None,
        now_utc: str | None = None,
    ) -> dict[str, Any]:
        """Complete a per-room persistent join request inside the single store (Round4 P1-6/P2-3)."""
        resolved_now = self._resolve_now_utc(now_utc=now_utc, now_mono=now_mono)
        req_id = payload.get("join_request_id")
        room_id = str(payload.get("room_id") or "")
        ok = bool(payload.get("ok"))
        spawn_failed = bool(payload.get("spawn_failed", False))
        # Fail-closed default: any non-spawn failure on new-conversation defaults to delivery_unknown=True!
        is_unknown = bool(payload.get("delivery_unknown", (not ok) and (not spawn_failed)))
        res = self.controller.complete_join_request(
            join_request_id=str(req_id) if req_id else None,
            room_id=room_id,
            ok=ok,
            conversation_id=str(payload["conversation_id"]) if payload.get("conversation_id") else None,
            error=str(payload.get("error", "join failed")),
            delivery_unknown=is_unknown,
            expected_epoch=payload.get("room_epoch"),
            expected_generation=payload.get("session_generation"),
            now_utc=resolved_now,
        )
        with self._lock:
            if not res.get("ignored"):
                target_rid = str(res.get("room_id") or room_id)
                if target_rid:
                    self._last_join_results[target_rid] = payload
                self._last_join_result = payload
        return res

    def touch_ui_heartbeat(self, *, now_mono: float | None = None) -> dict[str, Any]:
        """Check expiration BEFORE updating the UI clock so reconnect after a gap NEVER bypasses ui_disconnected_hold (Round4 P1-8)."""
        with self._lock:
            current = time.monotonic() if now_mono is None else float(now_mono)
            # Round4 P1-8: Evaluate lease expiry against the PREVIOUS timestamp BEFORE overwriting it!
            self.check_ui_connection_health(now_mono=current)
            self._last_ui_seen_mono = current
            self._last_ui_seen_iso = _now_iso()
            return {"ok": True, "last_seen_at": self._last_ui_seen_iso}

    def _effective_ui_lease_for_room(self, room: dict[str, Any]) -> float | None:
        """Experiment rooms ALWAYS enforce a positive UI lease; normal rooms default to DEFAULT_UI_LEASE_SEC (P1-8)."""
        if self.ui_lease_sec is not None and self.ui_lease_sec > 0:
            return self.ui_lease_sec
        if room.get("experiment_mode"):
            return DEFAULT_UI_LEASE_SEC
        return None

    def _rooms_awaiting_initial_ui(self) -> set[str]:
        """Experiment rooms wait for initial UI connection before any automated dispatch runs (P1-8)."""
        with self._lock:
            if self._last_ui_seen_mono is not None:
                return set()
        return {
            r["room_id"]
            for r in self.controller.list_rooms()
            if r.get("experiment_mode")
        }

    def check_ui_connection_health(self, *, now_mono: float | None = None) -> list[str]:
        """Enforce UI disconnect & initial-connect lease expiration holds (§3.1 / P1-8)."""
        with self._lock:
            current = time.monotonic() if now_mono is None else float(now_mono)
            last_seen = self._last_ui_seen_mono
            started_mono = self._started_mono

        held_rooms: list[str] = []
        for room in self.controller.list_rooms():
            lease = self._effective_ui_lease_for_room(room)
            if lease is None or lease <= 0:
                continue
            if room.get("ui_disconnected_hold"):
                continue
            if last_seen is None:
                if (current - started_mono) > lease:
                    self.controller.hold_for_ui_disconnect(
                        room["room_id"],
                        reason=f"ui_initial_connect_expired>{lease}s",
                    )
                    held_rooms.append(room["room_id"])
            else:
                if (current - last_seen) > lease:
                    self.controller.hold_for_ui_disconnect(
                        room["room_id"],
                        reason=f"ui_heartbeat_expired>{lease}s",
                    )
                    held_rooms.append(room["room_id"])
        return held_rooms

    def reap_stale_dispatches(self, *, now_utc: str | None = None) -> list[dict[str, Any]]:
        """Promote stale unconfirmed live `dispatching` jobs and joins to delivery_unknown (atomic in single store)."""
        return self.controller.reap_stale_dispatching_intents(
            timeout_sec=self.dispatch_ack_timeout_sec,
            now_utc=now_utc,
        )

    def claim_next_for_sidecar(
        self,
        *,
        now_mono: float | None = None,
        now_utc: str | None = None,
    ) -> dict[str, Any]:
        if self._shutdown.is_set():
            return {"join_request": None, "dispatch": None}
        resolved_now = self._resolve_now_utc(now_utc=now_utc, now_mono=now_mono)
        self.check_ui_connection_health(now_mono=now_mono)
        self.reap_stale_dispatches(now_utc=resolved_now)
        with self._lock:
            awaiting_ui = self._rooms_awaiting_initial_ui()

            # Round4 P1-6: Persistently claim next eligible per-room join request (`queued -> dispatching`) with mutual exclusion.
            claimed_join = self.controller.claim_next_join_request(
                skip_rooms=awaiting_ui,
                now_utc=resolved_now,
            )
            if claimed_join is not None:
                return {"join_request": claimed_join, "dispatch": None}

            pending_join_rooms = {jr["room_id"] for jr in self.controller.list_pending_join_requests()}
            pending = self.controller.list_pending_dispatches(target="neon")
            for disp in pending:
                did = disp["dispatch_id"]
                rid = disp["room_id"]
                if disp.get("is_simulated"):
                    continue
                if did not in self._active_session_dispatch_ids:
                    continue
                if did in self._claimed_by_sidecar:
                    continue
                if rid in pending_join_rooms:
                    continue
                if rid in awaiting_ui:
                    continue

                # F07 / Round4 P1-5/P1-6: Hold Sidecar dispatches on unresolved delivery_unknown OR unconfirmed dispatching.
                if self.controller.has_delivery_unknown(rid, target="neon"):
                    continue
                if self.controller.has_in_flight_unconfirmed_dispatch(rid, target="neon"):
                    continue

                room_state = self.controller.get_room_state(rid)
                room = room_state["room"]
                if room.get("stopped") or room.get("quota_halted") or room.get("ui_disconnected_hold"):
                    continue

                disp_epoch = int(disp.get("room_epoch", room["room_epoch"]))
                disp_is_sim = bool(disp.get("is_simulated", False))

                # P1-5: Persist outbound dispatch intent (`dispatching`) to disk BEFORE handing work to Sidecar.
                try:
                    persisted_disp = self.controller.mark_dispatch_dispatching(
                        did,
                        metadata={"claimed_by": "sidecar"},
                    )
                except ValueError:
                    continue

                snapshot = next(
                    (
                        s
                        for s in room_state["snapshots"]
                        if s["context_revision"] == disp["context_revision"]
                    ),
                    None,
                )
                # Inner Variable Valve (Spec §3.0 / v1.2): Context selection cleanly separated from outer hard locks.
                recent_turns, recent_reviews = ContextValve.select_neon_context(
                    room_state,
                    room_epoch=disp_epoch,
                    is_simulated=disp_is_sim,
                )
                # P1-1 / Round 8 P2-4: Use ONLY frozen dispatch-time deliberation context (legacy dispatches without
                # frozen context stay empty so post-dispatch FACTs never diverge from `delivered_triggers=None`).
                frozen_delib = persisted_disp.get("delivered_deliberation_context")
                deliberation_context = frozen_delib if isinstance(frozen_delib, dict) else {}
                self._claimed_by_sidecar.add(did)
                room_conv_id = self.get_active_neon_conversation(rid)
                cur_gen = self.controller.get_session_generation(rid, "neon")
                return {
                    "join_request": None,
                    "dispatch": {
                        "dispatch_id": did,
                        "attempt_id": persisted_disp.get("attempt_id"),
                        "room_id": rid,
                        "room_name": room["name"],
                        "room_epoch": disp_epoch,
                        "session_generation": cur_gen,
                        "is_simulated": disp_is_sim,
                        "context_revision": disp["context_revision"],
                        "board_revision": disp["board_revision"],
                        "goal": room.get("goal", ""),
                        "constraints": room.get("constraints", []),
                        "board_items": room_state["board"].get("items", []),
                        "recent_turns": recent_turns,
                        "recent_reviews": recent_reviews,
                        "deliberation_context": deliberation_context,
                        "submitted_actor": persisted_disp.get("submitted_actor", "local_user"),
                        "snapshot_text": snapshot["combined_text"] if snapshot else "",
                        "conversation_id": room_conv_id,
                        "neon_model": self._bridge_meta.get("neon_model") or DEFAULT_NEON_MODEL,
                    },
                }
            return {"join_request": None, "dispatch": None}

    def stop_room_and_cancel_processes(self, room_id: str, reason: str = "owner_stop") -> dict[str, Any]:
        # P1-9 / Spec §3.0: Persist stop+epoch (+ selective taint ONLY for interrupted live lanes) at shared gate.
        res, term_results = self.codex.processes.cancel_room_with_commit(
            room_id,
            lambda: self.controller.stop_room(room_id, reason=reason),
        )
        new_epoch = int(res["room_epoch"])
        if term_results:
            self.controller.record_audit_event(
                room_id,
                "stop_process_results",
                {"room_epoch": new_epoch, "results": term_results},
            )
        res["process_stop_results"] = term_results
        return res

    def halt_room_for_quota_and_cancel(self, room_id: str, source: str, detail: str) -> dict[str, Any]:
        """Atomically persist quota halt (including full session taint in single store) and terminate active processes."""
        res, term_results = self.codex.processes.cancel_room_with_commit(
            room_id,
            lambda: self.controller.handle_quota_error(room_id, source, detail),
        )
        if term_results:
            self.controller.record_audit_event(
                room_id,
                "stop_process_results",
                {"room_epoch": int(res["room_epoch"]), "results": term_results},
            )
        res["process_stop_results"] = term_results
        return res

    def _commit_review_outcome(self, commit_rec: dict[str, Any]) -> None:
        """Atomically persist review outcome + external thread settlement inside single store (Round4 P1-4/P1-8/P1-10)."""
        request_id = commit_rec["request_id"]
        room_id = commit_rec["room_id"]
        attempt_id = commit_rec.get("attempt_id")
        is_sim = bool(commit_rec.get("is_sim", False))
        context_revision = int(commit_rec.get("context_revision", 0))
        started_session_gen = commit_rec.get("started_session_generation")
        kind = commit_rec.get("kind", "outcome")

        with self._lock:
            self._pending_review_commits[request_id] = commit_rec

        try:
            if kind == "cancel":
                self.controller.mark_review_cancelled(
                    request_id,
                    reason=str(commit_rec.get("reason", "worker_exception")),
                    attempt_id=attempt_id,
                    delivery_unknown=bool(commit_rec.get("delivery_unknown", False)),
                )
                with self._lock:
                    self._pending_review_commits.pop(request_id, None)
                return

            outcome = commit_rec["outcome"]
            if outcome.get("aborted_by_stop"):
                is_unknown = bool(outcome.get("delivery_unknown", False))
                self.controller.mark_review_cancelled(
                    request_id,
                    reason=str(outcome.get("abort_reason", "stopped")),
                    attempt_id=attempt_id,
                    delivery_unknown=is_unknown,
                )
                with self._lock:
                    self._pending_review_commits.pop(request_id, None)
                return

            # P1-6 / Round2 P1-7: Timeout or ambiguous post-spawn Codex failure enters persistent delivery_unknown lane hold.
            if outcome.get("delivery_unknown"):
                self.controller.mark_review_delivery_unknown(
                    request_id,
                    reason=str(outcome.get("rationale") or outcome.get("summary") or "codex_delivery_unknown"),
                    attempt_id=attempt_id,
                    summary=str(outcome.get("summary") or ""),
                    usage_observable=outcome.get("usage_observable"),
                )
                with self._lock:
                    self._pending_review_commits.pop(request_id, None)
                return

            scene_snapshot = outcome.get("scene_snapshot")
            candidate_tid = str(outcome["thread_id"]) if outcome.get("thread_id") else None

            def _record_review() -> dict[str, Any]:
                return self.controller.record_review_result(
                    request_id=request_id,
                    attempt_id=attempt_id,
                    status=outcome["status"],
                    summary=outcome["summary"],
                    rationale=outcome["rationale"],
                    evidence=outcome.get("evidence", []),
                    assumptions=outcome.get("assumptions", []),
                    target_claim=outcome.get("target_claim", ""),
                    is_simulated=bool(outcome.get("is_simulated", is_sim)),
                    usage_observable=outcome.get("usage_observable"),
                    is_quota_error=bool(outcome.get("is_quota_error", False)),
                    scene_snapshot=scene_snapshot,
                    candidate_thread_id=candidate_tid,
                    started_session_generation=started_session_gen,
                )

            try:
                if outcome.get("is_quota_error"):
                    recorded_box: list[dict[str, Any]] = []

                    def _record_and_stop_meta() -> dict[str, Any]:
                        rec = _record_review()
                        recorded_box.append(rec)
                        return {
                            "room_epoch": self.controller.get_room_epoch(room_id),
                            "in_flight_review_ids": [request_id],
                            "in_flight_dispatch_ids": [],
                        }

                    self.codex.processes.cancel_room_with_commit(room_id, _record_and_stop_meta)
                    recorded = recorded_box[0]
                else:
                    recorded = _record_review()
            except ValueError as val_exc:
                # Non-transient payload validation error: quarantine ONLY this room's review so other rooms are never blocked.
                self.controller.mark_review_delivery_unknown(
                    request_id,
                    reason=f"result_commit_value_error:{val_exc}",
                    attempt_id=attempt_id,
                )
                with self._lock:
                    self._pending_review_commits.pop(request_id, None)
                return

            # Round4 P1-10: Core review outcome + external thread registration/taint are now atomically committed
            # inside cockpit_state.json -> clear pending commit immediately so optional side artifacts NEVER block other rooms!
            with self._lock:
                self._pending_review_commits.pop(request_id, None)

            accepted = bool(recorded.get("accepted_into_current_view", False))
            if accepted and isinstance(scene_snapshot, dict) and not is_sim:
                try:
                    snap_path, err_kind, err_detail = _write_once_snapshot(
                        self.snapshots_dir,
                        room_id,
                        context_revision,
                        request_id,
                        scene_snapshot,
                    )
                except Exception as snap_exc:
                    snap_path, err_kind, err_detail = None, "snapshot_write_failed", str(snap_exc)
                try:
                    if err_kind is not None:
                        self.controller.record_audit_event(
                            room_id,
                            err_kind,
                            {"request_id": request_id, "detail": err_detail},
                        )
                    elif snap_path:
                        self.controller.record_audit_event(
                            room_id,
                            "snapshot_frozen",
                            {"request_id": request_id, "path": snap_path},
                        )
                except Exception:
                    pass
        except Exception:
            # Keep commit_rec in self._pending_review_commits ONLY when core store persistence failed.
            raise

    def _flush_pending_review_commits(self) -> bool:
        """Retry persistence for any completed review whose previous disk save transiently failed (Round2 P1-8)."""
        with self._lock:
            pending_items = list(self._pending_review_commits.values())
        if not pending_items:
            return False
        self._commit_review_outcome(pending_items[0])
        return True

    def process_one_review_step(self) -> bool:
        """Execute a single claimed Codex review step; separated for deterministic fault-boundary tests."""
        self.check_ui_connection_health()
        if self._flush_pending_review_commits():
            return True

        awaiting_ui = self._rooms_awaiting_initial_ui()

        # P2-5: Snapshot model & reasoning_effort ONCE so reservation and execution always match.
        cfg_snapshot = self.codex.current_config()
        eff = cfg_snapshot.get("reasoning_effort", "medium")
        model_snap = cfg_snapshot.get("model", "")
        is_high_effort = eff in ("high", "xhigh", "max", "ultra")

        # P1-7 / P1-6: Claim review AND reserve budget with an attempt_id in ONE atomic transaction.
        claim_res = self.controller.claim_and_reserve_next_review(
            reviewer_id="codex",
            reasoning_effort=eff,
            is_high_effort=is_high_effort,
            skip_rooms=awaiting_ui,
        )
        if not claim_res:
            return False
        if claim_res.get("outcome") != "claimed":
            return True

        review = claim_res["review"]
        attempt_id = claim_res.get("attempt_id")
        reserved_effort = claim_res.get("reasoning_effort") or eff
        room_id = review["room_id"]
        request_id = review["request_id"]
        review_epoch = int(review.get("room_epoch", 0))
        self.codex.processes.sync_room_epoch(room_id, review_epoch)

        is_sim = bool(review.get("is_simulated"))
        room_thread_id: str | None = None
        started_codex_gen = self.controller.get_session_generation(room_id, "codex")
        try:
            room_state = self.controller.get_room_state(room_id)
            room = room_state["room"]
            artifact = next(
                (a for a in room_state["artifacts"] if a["artifact_id"] == review["lead_artifact_id"]),
                None,
            )
            snapshot = next(
                (
                    s
                    for s in room_state["snapshots"]
                    if s["context_revision"] == review["context_revision"]
                ),
                None,
            )

            is_sim = bool(artifact.get("is_simulated")) if artifact else bool(review.get("is_simulated"))
            # Inner Variable Valve (Spec §3.0): Select clean prior snapshots without leaking isolated/uncertain origins.
            prior_snapshots = ContextValve.select_codex_prior_snapshots(
                room_state,
                exclude_request_id=request_id,
                room_epoch=review_epoch,
                is_simulated=is_sim,
            )
            review_delib_ctx = ContextValve.build_deliberation_context(
                room_state,
                room_epoch=review_epoch,
                is_simulated=is_sim,
            )
            room_thread_id = None if is_sim else self.get_active_codex_thread(room_id)

            self.controller.record_audit_event(
                room_id,
                "model_started",
                {
                    "source": "codex_auto_review",
                    "request_id": request_id,
                    "attempt_id": attempt_id,
                    "room_epoch": review_epoch,
                    "session_generation": started_codex_gen,
                    "reasoning_effort": reserved_effort,
                    "is_simulated": is_sim,
                    "resume_thread_id": room_thread_id,
                },
            )
            source_dispatch = next(
                (d for d in room_state["dispatches"] if artifact and d["dispatch_id"] == artifact.get("dispatch_id")),
                None,
            )
            review_submitted_actor = str((source_dispatch or {}).get("submitted_actor", "local_user"))
            outcome = self.codex.run_auto_review(
                request_id=request_id,
                attempt_id=attempt_id,
                room_id=room_id,
                room_name=room["name"],
                goal=room.get("goal", ""),
                constraints=room.get("constraints", []),
                board_items=room_state["board"].get("items", []),
                snapshot_text=snapshot["combined_text"] if snapshot else "",
                lead_answer=artifact["content"] if artifact else "",
                context_revision=review["context_revision"],
                board_revision=review["board_revision"],
                room_epoch=review_epoch,
                thread_id=room_thread_id,
                prior_snapshots=prior_snapshots,
                deliberation_context=review_delib_ctx,
                submitted_actor=review_submitted_actor,
                is_simulated=is_sim,
                effort_override=reserved_effort,
                model_override=model_snap,
                can_start=lambda: self.controller.can_execute_review(request_id, review_epoch),
            )
        except Exception as exc:
            cancel_rec = {
                "kind": "cancel",
                "request_id": request_id,
                "room_id": room_id,
                "attempt_id": attempt_id,
                "is_sim": is_sim,
                "review_epoch": review_epoch,
                "context_revision": int(review.get("context_revision", 0)),
                "reason": f"worker_exception:{exc}",
                "delivery_unknown": not is_sim,
            }
            try:
                self._commit_review_outcome(cancel_rec)
            except Exception:
                pass
            raise

        commit_rec = {
            "kind": "outcome",
            "request_id": request_id,
            "room_id": room_id,
            "attempt_id": attempt_id,
            "is_sim": is_sim,
            "review_epoch": review_epoch,
            "context_revision": int(review.get("context_revision", 0)),
            "room_thread_id": room_thread_id,
            "started_session_generation": started_codex_gen,
            "outcome": outcome,
        }
        self._commit_review_outcome(commit_rec)
        return True

    def _review_worker_loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                did_work = self.process_one_review_step()
                if not did_work:
                    time.sleep(0.35)
            except Exception as exc:
                print(f"[review-worker] error: {exc}", file=sys.stderr, flush=True)
                time.sleep(1.0)

    def _commit_direct_outcome(self, commit_rec: dict[str, Any]) -> None:
        """Persist a completed or aborted direct-Codex outcome with retry support on transient write failure."""
        did = commit_rec["dispatch_id"]
        rid = commit_rec["room_id"]
        attempt_id = commit_rec.get("attempt_id")
        res = commit_rec["res"]

        with self._lock:
            self._pending_direct_commits[did] = commit_rec

        try:
            if res.get("aborted_by_stop"):
                is_unknown = bool(res.get("delivery_unknown", False))
                if is_unknown:
                    self.controller.mark_dispatch_failed(
                        did,
                        error=f"direct_codex_aborted_after_spawn:{res.get('abort_reason')}",
                        delivery_unknown=True,
                        is_quota_error=False,
                        attempt_id=attempt_id,
                    )
                else:
                    # Round4 P2-1: Definitively cancelled before external spawn -> settle persistent status cleanly!
                    self.controller.mark_dispatch_cancelled_before_start(
                        did,
                        reason=str(res.get("abort_reason", "aborted_before_spawn")),
                        attempt_id=attempt_id,
                    )
                with self._lock:
                    self._pending_direct_commits.pop(did, None)
                return

            if res.get("ok"):
                self.controller.post_lead_response(
                    room_id=rid,
                    dispatch_id=did,
                    content=res["content"],
                    speaker="codex",
                    is_simulated=bool(res.get("is_simulated")),
                    usage_observable=res.get("usage_observable"),
                )
            else:
                is_unknown = bool(res.get("delivery_unknown", False))
                is_quota = bool(res.get("is_quota_error", False))
                if is_quota and self.controller.is_dispatch_active_for_failure(did, attempt_id=attempt_id):
                    def _fail_and_stop_meta() -> dict[str, Any]:
                        self.controller.mark_dispatch_failed(
                            did,
                            error=str(res.get("error", "direct codex failed")),
                            delivery_unknown=is_unknown,
                            is_quota_error=True,
                            attempt_id=attempt_id,
                        )
                        return {
                            "room_epoch": self.controller.get_room_epoch(rid),
                            "in_flight_review_ids": [],
                            "in_flight_dispatch_ids": [did],
                        }

                    self.codex.processes.cancel_room_with_commit(rid, _fail_and_stop_meta)
                else:
                    self.controller.mark_dispatch_failed(
                        did,
                        error=str(res.get("error", "direct codex failed")),
                        delivery_unknown=is_unknown,
                        is_quota_error=is_quota,
                        attempt_id=attempt_id,
                    )
            with self._lock:
                self._pending_direct_commits.pop(did, None)
        except Exception:
            raise

    def _flush_pending_direct_commits(self) -> bool:
        with self._lock:
            pending_items = list(self._pending_direct_commits.values())
        if not pending_items:
            return False
        self._commit_direct_outcome(pending_items[0])
        return True

    def process_one_direct_codex_step(self) -> bool:
        """Atomically claim & execute one direct-Codex dispatch without stale head-of-line blocking (Round4 P1-9/P2-1)."""
        self.check_ui_connection_health()
        self.reap_stale_dispatches()
        if self._flush_pending_direct_commits():
            return True

        awaiting_ui = self._rooms_awaiting_initial_ui()
        with self._lock:
            allowed_ids = set(self._active_session_dispatch_ids)

        # Round4 P1-9 / P2-1: Single atomic claim (`queued -> dispatching`) isolates superseded stale items
        # and leaves NO dangling in-memory claim set if disk write transiently fails!
        chosen = self.controller.claim_next_direct_dispatch(
            target="codex",
            allowed_dispatch_ids=allowed_ids,
            skip_rooms=awaiting_ui,
            metadata={"source": "direct_codex"},
        )
        if not chosen:
            return False

        did = chosen["dispatch_id"]
        rid = chosen["room_id"]
        attempt_id = chosen.get("attempt_id")
        job_epoch = int(chosen.get("room_epoch", 0))
        self.codex.processes.sync_room_epoch(rid, job_epoch)

        room_state = self.controller.get_room_state(rid)
        room = room_state["room"]
        snapshot = next(
            (
                s
                for s in room_state["snapshots"]
                if s["context_revision"] == chosen["context_revision"]
            ),
            None,
        )
        cfg_snapshot = self.codex.current_config()
        frozen_direct_delib = chosen.get("delivered_deliberation_context")
        direct_delib_ctx = frozen_direct_delib if isinstance(frozen_direct_delib, dict) else {}
        res = self.codex.run_direct_turn(
            dispatch_id=did,
            attempt_id=attempt_id,
            room_id=rid,
            room_name=room["name"],
            goal=room.get("goal", ""),
            constraints=room.get("constraints", []),
            board_items=room_state["board"].get("items", []),
            snapshot_text=snapshot["combined_text"] if snapshot else "",
            context_revision=chosen["context_revision"],
            board_revision=chosen["board_revision"],
            room_epoch=job_epoch,
            is_simulated=bool(chosen.get("is_simulated")),
            deliberation_context=direct_delib_ctx,
            submitted_actor=str(chosen.get("submitted_actor", "local_user")),
            effort_override=cfg_snapshot.get("reasoning_effort", "medium"),
            model_override=cfg_snapshot.get("model", ""),
            can_start=lambda: self.controller.can_execute_dispatch(did, job_epoch),
        )
        self._commit_direct_outcome(
            {
                "dispatch_id": did,
                "room_id": rid,
                "attempt_id": attempt_id,
                "is_sim": bool(chosen.get("is_simulated")),
                "res": res,
            }
        )
        return True

    def _direct_codex_worker_loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                did_work = self.process_one_direct_codex_step()
                if not did_work:
                    time.sleep(0.35)
            except Exception as exc:
                print(f"[direct-codex-worker] error: {exc}", file=sys.stderr, flush=True)
                time.sleep(1.0)

    def _mock_neon_worker_loop(self) -> None:
        while not self._shutdown.is_set():
            try:
                self.check_ui_connection_health()
                awaiting_ui = self._rooms_awaiting_initial_ui()
                pending = self.controller.list_pending_dispatches(target="neon")
                chosen = None
                with self._lock:
                    for disp in pending:
                        did = disp["dispatch_id"]
                        rid = disp["room_id"]
                        if rid in awaiting_ui:
                            continue
                        room = self.controller.get_room_state(rid)["room"]
                        if room.get("stopped") or room.get("quota_halted") or room.get("ui_disconnected_hold"):
                            continue
                        if (
                            disp.get("is_simulated")
                            and did in self._active_session_dispatch_ids
                            and did not in self._claimed_mock_neon
                        ):
                            self._claimed_mock_neon.add(did)
                            chosen = disp
                            break
                if not chosen:
                    time.sleep(0.35)
                    continue

                did = chosen["dispatch_id"]
                rid = chosen["room_id"]
                try:
                    self.controller.mark_dispatch_running(
                        did,
                        host_accepted_at=_now_iso(),
                        model_started_at=_now_iso(),
                        metadata={"source": "simulated_neon"},
                    )
                except Exception:
                    with self._lock:
                        self._claimed_mock_neon.discard(did)
                    continue
                time.sleep(0.7)
                room_state = self.controller.get_room_state(rid)
                room = room_state["room"]
                snapshot = next(
                    (
                        s
                        for s in room_state["snapshots"]
                        if s["context_revision"] == chosen["context_revision"]
                    ),
                    None,
                )
                snap_text = snapshot["combined_text"] if snapshot else ""
                reply = (
                    f"[模擬NEON回答 / {room['name']} r{chosen['context_revision']}] "
                    f"「{snap_text[:80]}」の前提を踏まえ、安全ルールを守った最小構成で進める案をまとめました。\n\n"
                    f"・整理対象: {snap_text[:220]}\n"
                    "・次のアクション案: ローカル制御で版管理と停止条件を維持しつつ最小構成で検証します（模擬モードのため実NEON推論とは区別されます）。"
                )
                self.controller.post_lead_response(
                    room_id=rid,
                    dispatch_id=did,
                    content=reply,
                    speaker="neon",
                    is_simulated=True,
                    usage_observable={"observed": False, "simulated": True},
                )
            except Exception as exc:
                print(f"[mock-neon-worker] error: {exc}", file=sys.stderr, flush=True)
                time.sleep(1.0)


def make_handler(runtime: CockpitRuntime) -> type[BaseHTTPRequestHandler]:
    class CockpitHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            pass

        def _send_json(self, status: int, data: Any) -> None:
            raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _get_owner_session_cookie(self) -> str | None:
            raw_cookie = self.headers.get("Cookie")
            if not raw_cookie:
                return None
            jar = SimpleCookie()
            try:
                jar.load(raw_cookie)
            except Exception:
                return None
            morsel = jar.get(OWNER_SESSION_COOKIE)
            return morsel.value if morsel is not None else None

        def _send_html(self, path: Path, *, owner_token: str = "") -> None:
            html_text = path.read_text(encoding="utf-8")
            # Round2 P1-1: Inject per-session Owner CSRF token ONLY for browsers holding an authenticated
            # HttpOnly Owner session cookie; unauthenticated viewers receive an empty token.
            html_text = html_text.replace(
                f'content="{OWNER_TOKEN_PLACEHOLDER}"',
                f'content="{owner_token}"',
                1,
            )
            raw = html_text.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(raw)

        def _authenticate_owner(self) -> tuple[bool, str, str]:
            """Verify Owner-only HTTP action using BOTH HttpOnly Owner session cookie and paired CSRF token (Round2 P1-1)."""
            claimed_actor = (self.headers.get("X-Cockpit-Actor") or "").strip().lower()
            if claimed_actor and claimed_actor != "owner":
                return False, claimed_actor, "non_owner_actor_header"
            session_id = self._get_owner_session_cookie()
            provided_token = self.headers.get("X-Cockpit-Owner-Token")
            ok, detail = runtime.verify_owner_session_and_token(
                session_id=session_id,
                csrf_token=provided_token,
            )
            if not ok:
                return False, "unauthenticated", detail
            return True, "owner", detail

        def _read_json_body(self, *, max_bytes: int = MAX_JSON_BODY_BYTES) -> dict[str, Any]:
            raw_len = self.headers.get("Content-Length", "0") or "0"
            try:
                length = int(raw_len)
            except ValueError as exc:
                raise ValueError("invalid Content-Length") from exc
            if length < 0:
                raise ValueError("negative Content-Length")
            if length > max_bytes:
                raise _PayloadTooLargeError(f"request body exceeds {max_bytes} bytes")
            if length == 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            if not raw.strip():
                return {}
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("JSON body must be an object")
            return parsed

        @staticmethod
        def _parse_mode_query(query: str) -> bool | None:
            qs = urllib.parse.parse_qs(query, keep_blank_values=False)
            raw_mode = (qs.get("mode", [""])[0] or "").strip().lower()
            if raw_mode == "sim":
                return True
            if raw_mode == "live":
                return False
            return None

        def do_GET(self) -> None:
            if not runtime.begin_http_request():
                self._send_json(503, {"ok": False, "reason": "server_shutting_down"})
                return
            try:
                parsed = urllib.parse.urlparse(self.path)
                path = parsed.path
                try:
                    if path in ("/", "/index.html"):
                        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
                        if "owner_bootstrap" in qs:
                            bootstrap_val = qs["owner_bootstrap"][0]
                            redeemed = runtime.consume_owner_bootstrap(bootstrap_val)
                            if redeemed is None:
                                self._send_json(403, {"ok": False, "reason": "invalid_or_used_owner_bootstrap"})
                                return
                            session_id, _ = redeemed
                            self.send_response(HTTPStatus.FOUND)
                            self.send_header("Location", "/")
                            self.send_header(
                                "Set-Cookie",
                                f"{OWNER_SESSION_COOKIE}={session_id}; HttpOnly; SameSite=Strict; Path=/",
                            )
                            self.send_header("Cache-Control", "no-store")
                            self.send_header("Content-Length", "0")
                            self.end_headers()
                            return
                        cookie_sid = self._get_owner_session_cookie()
                        csrf = runtime.get_csrf_for_owner_session(cookie_sid) or ""
                        self._send_html(STATIC_DIR / "index.html", owner_token=csrf)
                        return
                    if path == "/api/health":
                        self._send_json(200, {"ok": True, "timestamp": _now_iso(), "server_instance_id": runtime.server_instance_id})
                        return
                    if path == "/api/state":
                        # Round2 P1-9: Only an authenticated Owner UI session advances UI liveness heartbeat.
                        ok_auth, _, _ = self._authenticate_owner()
                        if ok_auth:
                            runtime.touch_ui_heartbeat()
                        self._send_json(
                            200,
                            {
                                "rooms": runtime.controller.list_rooms(),
                                "bridge": runtime.get_bridge_status(),
                                "server_time": _now_iso(),
                                "server_instance_id": runtime.server_instance_id,
                                "owner_authenticated": ok_auth,
                            },
                        )
                        return
                    if path == "/api/bridge/next":
                        self._send_json(200, runtime.claim_next_for_sidecar())
                        return
                    if path.startswith("/api/uploads/"):
                        fname = path.split("/api/uploads/", 1)[1]
                        if not UPLOAD_NAME_RE.fullmatch(fname):
                            self._send_json(400, {"error": "invalid_upload_name"})
                            return
                        file_path = (DEFAULT_RUNTIME_DIR / "uploads" / fname).resolve()
                        if not file_path.is_file():
                            self._send_json(404, {"error": "upload_not_found"})
                            return
                        ext_to_mime = {v: k for k, v in ALLOWED_UPLOAD_MIMES.items()}
                        raw = file_path.read_bytes()
                        self.send_response(HTTPStatus.OK)
                        self.send_header("Content-Type", ext_to_mime.get(file_path.suffix.lower(), "application/octet-stream"))
                        self.send_header("Content-Length", str(len(raw)))
                        self.send_header("Cache-Control", "public, max-age=3600")
                        self.end_headers()
                        self.wfile.write(raw)
                        return
                    if path.startswith("/api/rooms/"):
                        parts = [p for p in path.split("/") if p]
                        if len(parts) == 3:
                            room_id = parts[2]
                            # Round2 P1-9: Unauthenticated polling / monitoring scripts MUST NOT keep UI lease alive.
                            ok_auth, _, _ = self._authenticate_owner()
                            if ok_auth:
                                runtime.touch_ui_heartbeat()
                            self._send_json(200, runtime.controller.get_room_state(room_id))
                            return
                        if len(parts) == 4 and parts[3] == "deliberation":
                            room_id = parts[2]
                            ok_auth, _, _ = self._authenticate_owner()
                            if ok_auth:
                                runtime.touch_ui_heartbeat()
                            mode_sim = self._parse_mode_query(parsed.query)
                            self._send_json(200, runtime.get_room_deliberation(room_id, is_simulated=mode_sim))
                            return
                        if len(parts) == 4 and parts[3] == "handoff-anchor":
                            room_id = parts[2]
                            mode_sim = self._parse_mode_query(parsed.query)
                            self._send_json(200, runtime.controller.get_handoff_anchor(room_id, is_simulated=mode_sim))
                            return
                    self._send_json(404, {"error": "not_found", "path": path})
                except _PayloadTooLargeError as exc:
                    self._send_json(413, {"error": "payload_too_large", "detail": str(exc)})
                except KeyError as exc:
                    self._send_json(404, {"error": "room_not_found", "detail": str(exc)})
                except Exception as exc:
                    self._send_json(500, {"error": "internal_error", "detail": str(exc)})
            finally:
                runtime.end_http_request()

        def do_POST(self) -> None:
            if not runtime.begin_http_request():
                self._send_json(503, {"ok": False, "reason": "server_shutting_down"})
                return
            try:
                parsed = urllib.parse.urlparse(self.path)
                path = parsed.path
                try:
                    max_body = MAX_UPLOAD_JSON_BODY_BYTES if path == "/api/uploads" else MAX_JSON_BODY_BYTES
                    body = self._read_json_body(max_bytes=max_body)
                    if path == "/api/rooms":
                        room = runtime.create_room(
                            name=str(body.get("name", "")),
                            goal=str(body.get("goal", "")),
                            constraints=[str(c) for c in (body.get("constraints") or []) if str(c).strip()],
                            experiment_mode=bool(body.get("experiment_mode", False)),
                            room_id=body.get("room_id"),
                        )
                        self._send_json(201, {"ok": True, "room": room})
                        return
                    if path == "/api/uploads":
                        data_url = str(body.get("data_url", ""))
                        orig_name = str(body.get("name", "image")).strip() or "image"
                        m = re.match(r"^data:(image/[a-zA-Z0-9.+-]+);base64,(.+)$", data_url, re.DOTALL)
                        if not m:
                            raise ValueError("invalid image data_url")
                        mime = m.group(1).lower()
                        if mime not in ALLOWED_UPLOAD_MIMES:
                            raise ValueError(f"unsupported image type: {mime}")
                        raw = base64.b64decode(m.group(2), validate=True)
                        if len(raw) > MAX_UPLOAD_BYTES:
                            raise ValueError("image exceeds 10MB limit")
                        uploads_dir = DEFAULT_RUNTIME_DIR / "uploads"
                        uploads_dir.mkdir(parents=True, exist_ok=True)
                        fname = f"img_{uuid.uuid4().hex[:12]}{ALLOWED_UPLOAD_MIMES[mime]}"
                        (uploads_dir / fname).write_bytes(raw)
                        self._send_json(201, {"ok": True, "url": f"/api/uploads/{fname}", "name": orig_name, "bytes": len(raw)})
                        return
                    if path == "/api/settings/models":
                        self._send_json(200, runtime.update_model_settings(body))
                        return
                    if path == "/api/ui/heartbeat":
                        # Round2 P1-9: Require authenticated Owner UI session to assert UI presence.
                        ok_auth, actor, auth_detail = self._authenticate_owner()
                        if not ok_auth:
                            self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail, "actor": actor})
                            return
                        self._send_json(200, runtime.touch_ui_heartbeat())
                        return
                    if path == "/api/bridge/heartbeat":
                        self._send_json(200, runtime.record_bridge_heartbeat(body))
                        return
                    if path == "/api/bridge/room-session":
                        res = runtime.register_room_neon_session(
                            room_id=str(body["room_id"]),
                            conversation_id=str(body["conversation_id"]),
                            expected_epoch=body.get("room_epoch"),
                            expected_generation=body.get("session_generation"),
                            require_generation=True,
                            dispatch_id=body.get("dispatch_id"),
                            expected_context_revision=body.get("context_revision"),
                            attempt_id=body.get("attempt_id"),
                            method=str(body.get("method", "lazy_new_conversation")),
                        )
                        self._send_json(200 if res.get("ok") else 409, res)
                        return
                    if path == "/api/bridge/join-neon":
                        res = runtime.request_join_neon(
                            room_id=str(body.get("room_id", "room-a")),
                            conversation_id=body.get("conversation_id"),
                            model=str(body.get("model", "")),
                            room_name=str(body.get("room_name", "案件A")),
                            title=str(body.get("title", "AI会議コックピット (NEON)")),
                        )
                        self._send_json(200 if res.get("ok") else 409, res)
                        return
                    if path == "/api/bridge/joined":
                        res = runtime.complete_join_request(body)
                        self._send_json(200 if res.get("ok") else 409, res)
                        return
                    if path.startswith("/api/bridge/join/"):
                        parts = [p for p in path.split("/") if p]
                        if len(parts) == 5 and parts[4] == "authorize-launch":
                            join_req_id = parts[3]
                            res = runtime.authorize_bridge_join_launch(
                                join_req_id,
                                room_id=str(body.get("room_id") or ""),
                                expected_epoch=body.get("room_epoch"),
                                expected_generation=body.get("session_generation"),
                            )
                            self._send_json(200 if res.get("ok") else 409, res)
                            return
                    if path.startswith("/api/bridge/dispatch/"):
                        parts = [p for p in path.split("/") if p]
                        if len(parts) == 5:
                            dispatch_id, action = parts[3], parts[4]
                            if action == "authorize-launch":
                                res = runtime.authorize_bridge_dispatch_launch(
                                    dispatch_id,
                                    expected_epoch=body.get("room_epoch"),
                                    expected_generation=body.get("session_generation"),
                                )
                                self._send_json(200 if res.get("ok") else 409, res)
                                return
                            if action == "running":
                                out = runtime.controller.mark_dispatch_running(
                                    dispatch_id,
                                    host_accepted_at=body.get("host_accepted_at"),
                                    model_started_at=body.get("model_started_at"),
                                    metadata=body.get("metadata"),
                                )
                                self._send_json(200, out)
                                return
                            if action == "failed":
                                out = runtime.handle_bridge_dispatch_failed(
                                    dispatch_id,
                                    error=str(body.get("error", "bridge failed")),
                                    delivery_unknown=bool(body.get("delivery_unknown", False)),
                                    is_quota_error=bool(body.get("is_quota_error", False)),
                                    attempt_id=body.get("attempt_id"),
                                )
                                self._send_json(200, out)
                                return

                    if path.startswith("/api/rooms/"):
                        parts = [p for p in path.split("/") if p]
                        if len(parts) == 4:
                            room_id, action = parts[2], parts[3]
                            if action == "memos":
                                memo = runtime.controller.add_memo(room_id, str(body.get("text", "")))
                                self._send_json(201, {"ok": True, "memo": memo})
                                return
                            if action == "send":
                                target = str(body.get("target", "neon"))
                                extra_text = body.get("extra_text")
                                is_sim = bool(body.get("is_simulated", False))
                                ok_auth, auth_actor, auth_detail = self._authenticate_owner()
                                res = runtime.controller.commit_and_dispatch(
                                    room_id=room_id,
                                    target=target,
                                    extra_text=extra_text,
                                    is_simulated=is_sim,
                                    actor="owner" if ok_auth else "local_user",
                                    actor_verification=auth_detail if ok_auth else "local_loopback",
                                )
                                if res.get("ok") and res.get("dispatch"):
                                    runtime.register_session_dispatch(res["dispatch"])
                                self._send_json(200, res)
                                return
                            if action == "lead-response":
                                res = runtime.controller.post_lead_response(
                                    room_id=room_id,
                                    dispatch_id=str(body["dispatch_id"]),
                                    content=str(body["content"]),
                                    speaker=str(body.get("speaker", "neon")),
                                    is_simulated=bool(body.get("is_simulated", False)),
                                    usage_observable=body.get("usage_observable"),
                                )
                                self._send_json(200, res)
                                return
                            if action == "adopt":
                                # F04 / P1-1: Unconditionally block on --experiment-no-adopt or experiment_mode rooms;
                                # require verified Owner session cookie + CSRF token on normal rooms.
                                room_state = runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if runtime.disable_adopt:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "adopt_blocked",
                                        {
                                            "reason": "adopt_disabled_on_server",
                                            "artifact_id": body.get("artifact_id"),
                                            "actor": actor,
                                            "actor_verification": auth_detail,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "adopt_disabled_on_server"})
                                    return
                                if room_state["room"].get("experiment_mode"):
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "adopt_blocked",
                                        {
                                            "reason": "adopt_disabled_in_experiment_room",
                                            "artifact_id": body.get("artifact_id"),
                                            "actor": actor,
                                            "actor_verification": auth_detail,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "adopt_disabled_in_experiment_room"})
                                    return
                                if not ok_auth:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "adopt_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                            "artifact_id": body.get("artifact_id"),
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                res = runtime.controller.adopt_artifact(
                                    room_id=room_id,
                                    artifact_id=str(body["artifact_id"]),
                                    title=str(body.get("title", "決定事項")),
                                    content=body.get("content"),
                                    expected_board_revision=body.get("expected_board_revision"),
                                    allow_stale=bool(body.get("allow_stale", False)),
                                    actor=actor,
                                    actor_verification=auth_detail,
                                )
                                if not res.get("ok") and res.get("reason") in (
                                    "owner_only",
                                    "adopt_disabled_in_experiment_room",
                                ):
                                    self._send_json(403, res)
                                    return
                                self._send_json(200, res)
                                return
                            if action == "stop":
                                res = runtime.stop_room_and_cancel_processes(
                                    room_id, reason=str(body.get("reason", "owner_stop"))
                                )
                                self._send_json(200, res)
                                return
                            if action == "resume":
                                # P1-1: Require verified Owner session cookie + CSRF token to resume a stopped or UI-held room.
                                runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if not ok_auth:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "resume_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                runtime.touch_ui_heartbeat()
                                res = runtime.controller.resume_room(
                                    room_id,
                                    actor=actor,
                                    actor_verification=auth_detail,
                                )
                                if res.get("ok") is False:
                                    self._send_json(403, res)
                                    return
                                self._send_json(200, res)
                                return
                            if action == "resolve-delivery-unknown":
                                # P1-1: Require verified Owner session cookie + CSRF token to clear a persistent delivery_unknown hold.
                                runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if not ok_auth:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "delivery_unknown_resolve_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                            "target": str(body.get("target", "neon")),
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                res = runtime.controller.resolve_delivery_unknown(
                                    room_id,
                                    target=str(body.get("target", "neon")),
                                    resolution=str(body.get("resolution", "owner_confirmed")),
                                    actor=actor,
                                    actor_verification=auth_detail,
                                )
                                self._send_json(200 if res.get("ok") else 403, res)
                                return
                            if action == "simulate-quota-error":
                                res = runtime.halt_room_for_quota_and_cancel(
                                    room_id,
                                    source="owner_simulated_quota_test",
                                    detail="模擬枠不足エラー（追加有料経路へフォールバックせず停止）",
                                )
                                self._send_json(200, res)
                                return
                            if action == "manual-review":
                                res = runtime.controller.enqueue_manual_review_check(
                                    room_id=room_id,
                                    lead_artifact_id=str(body["lead_artifact_id"]),
                                    reviewer_id="codex",
                                )
                                status_code = 409 if res.get("ok") is False else 200
                                self._send_json(status_code, res)
                                return
                            if action == "reality-inject":
                                # P1-4: FACT layer injections require verified Owner cookie + CSRF token.
                                runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if not ok_auth:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "reality_inject_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                res = runtime.controller.inject_reality(
                                    room_id=room_id,
                                    title=body.get("title"),
                                    excerpt=body.get("excerpt"),
                                    artifact_kind=body.get("artifact_kind", "primary_doc"),
                                    source_ref=body.get("source_ref", ""),
                                    actor=actor,
                                    actor_verification=auth_detail,
                                    metadata=body.get("metadata") if "metadata" in body else None,
                                )
                                if not res.get("ok") and res.get("reason") == "owner_only":
                                    self._send_json(403, res)
                                    return
                                self._send_json(201 if res.get("ok") else 409, res)
                                return
                            if action == "signal":
                                # P1-4 / P1-5: OWNER signals & silence_brake require verified Owner cookie + CSRF
                                # and serialize silence_brake against ProcessRegistry launch gate.
                                runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if not ok_auth:
                                    raw_sk = body.get("signal_kind", "")
                                    safe_sk = raw_sk[:64] if isinstance(raw_sk, str) else type(raw_sk).__name__
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "owner_signal_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                            "signal_kind": safe_sk,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                res = runtime.apply_owner_signal_with_gate(
                                    room_id=room_id,
                                    signal_kind=body.get("signal_kind"),
                                    note=body.get("note", ""),
                                    target_event_id=body.get("target_event_id"),
                                    actor=actor,
                                    actor_verification=auth_detail,
                                )
                                if not res.get("ok") and res.get("reason") == "owner_only":
                                    self._send_json(403, res)
                                    return
                                self._send_json(201 if res.get("ok") else 409, res)
                                return
                            if action == "silence-release":
                                # Outer Hard Lock symmetry with /resume: releasing silence brake requires Owner cookie + CSRF.
                                runtime.controller.get_room_state(room_id)
                                ok_auth, actor, auth_detail = self._authenticate_owner()
                                if not ok_auth:
                                    runtime.controller.record_audit_event(
                                        room_id,
                                        "silence_brake_release_blocked",
                                        {
                                            "reason": "owner_only",
                                            "auth_reason": auth_detail,
                                            "actor": actor,
                                        },
                                    )
                                    self._send_json(403, {"ok": False, "reason": "owner_only", "auth_reason": auth_detail})
                                    return
                                res = runtime.controller.release_silence_brake(
                                    room_id=room_id,
                                    reason=str(body.get("reason", "owner_released")),
                                    actor=actor,
                                    actor_verification=auth_detail,
                                )
                                self._send_json(200 if res.get("ok") else 403, res)
                                return

                    self._send_json(404, {"error": "not_found", "path": path})
                except _PayloadTooLargeError as exc:
                    self._send_json(413, {"error": "payload_too_large", "detail": str(exc)})
                except KeyError as exc:
                    self._send_json(404, {"error": "not_found", "detail": str(exc)})
                except ValueError as exc:
                    self._send_json(400, {"error": "bad_request", "detail": str(exc)})
                except Exception as exc:
                    self._send_json(500, {"error": "internal_error", "detail": str(exc)})
            finally:
                runtime.end_http_request()

    return CockpitHandler


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="AI Meeting Cockpit local server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--store", default=str(DEFAULT_RUNTIME_DIR / "cockpit_state.json"))
    parser.add_argument("--bridge-state", default=str(DEFAULT_RUNTIME_DIR / "bridge_state.json"))
    parser.add_argument(
        "--experiment-no-adopt",
        action="store_true",
        help="Physically disable /api/rooms/<id>/adopt on this server instance (F04).",
    )
    parser.add_argument(
        "--ui-lease-sec",
        type=float,
        default=DEFAULT_UI_LEASE_SEC,
        help="Hold next automated dispatches if UI heartbeat expires beyond this many seconds (§3.1 / P1-8).",
    )
    return parser.parse_args(argv)


def build_runtime_from_args(args: argparse.Namespace, *, start_workers: bool = True) -> CockpitRuntime:
    lease = None if (args.ui_lease_sec is not None and args.ui_lease_sec <= 0) else args.ui_lease_sec
    return CockpitRuntime(
        store_path=Path(args.store),
        bridge_state_path=Path(args.bridge_state),
        disable_adopt=bool(args.experiment_no_adopt),
        start_workers=start_workers,
        ui_lease_sec=lease,
    )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    runtime = build_runtime_from_args(args, start_workers=True)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(runtime))
    print(f"AI Meeting Cockpit listening on http://{args.host}:{args.port}", flush=True)
    print(
        f"Owner URL (one-time): http://{args.host}:{args.port}/?owner_bootstrap={runtime.owner_bootstrap_token}",
        flush=True,
    )
    stopped_cleanly = True
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        # Round4 P2-3: Close listening socket first, then drain BOTH workers and in-flight HTTP handlers
        # before releasing the single-instance store lock.
        server.server_close()
        stopped_cleanly = runtime.stop_workers()
    return 0 if stopped_cleanly else 1


if __name__ == "__main__":
    raise SystemExit(main())
