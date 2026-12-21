"""Deterministic Stage A fault-boundary tests (0 live model calls) covering F01-F08 and F10."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import subprocess
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.cookies import SimpleCookie
from http.server import ThreadingHTTPServer
from pathlib import Path
from shutil import rmtree
from tempfile import gettempdir
from unittest.mock import patch
from uuid import uuid4

from app.live_adapters import CodexAdapter
from app.server import (
    DEFAULT_UI_LEASE_SEC,
    OWNER_SESSION_COOKIE,
    CockpitRuntime,
    build_runtime_from_args,
    main as server_main,
    make_handler,
    parse_args,
)
from core import MeetingController, SingleInstanceLockError
from core.controller import ContextValve
from core.models import ensure_state_defaults, initial_state
from sidecar import neon_bridge

# P2-4 / Round4 P1-1: Independent hard-coded contract expectations (NEVER imported from production constants).
CONTRACT_FORBIDDEN_API_ENV_VARS = (
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_BASE_URL",
    "OPENAI_API_BASE",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "ANTHROPIC_API_KEY",
    "COCKPIT_OWNER_BOOTSTRAP_TOKEN",
)
CONTRACT_REQUIRED_CODEX_FLAG_PAIRS = (
    ("--disable", "memories"),
    ("-c", 'forced_login_method="chatgpt"'),
    ("-c", "memories.use_memories=false"),
    ("-c", "memories.generate_memories=false"),
)


def _extract_owner_token_from_html(html: str) -> str:
    match = re.search(r'<meta\s+name="cockpit-owner-token"\s+content="([^"]*)"', html)
    return match.group(1) if match else ""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _assert_flag_pair_present(test_case: unittest.TestCase, cmd: list[str], flag: str, value: str) -> None:
    for idx in range(len(cmd) - 1):
        if cmd[idx] == flag and cmd[idx + 1] == value:
            return
    test_case.fail(f"Required CLI flag pair ({flag!r}, {value!r}) missing from cmd: {cmd}")


def _valid_review_json(disposition: str = "agree_silent", summary: str = "問題なし") -> str:
    return json.dumps(
        {
            "disposition": disposition,
            "summary": summary,
            "rationale": "検証用の正常出力",
            "target_claim": "対象主張",
            "evidence": ["観測1"],
            "assumptions": ["仮定1"],
            "scene_context": {"phase": "reviewing", "focus": "確認", "open_questions": []},
            "self_stance": {"why_silent_or_speak": "確認完了", "private_concern": "", "trigger_hint": ""},
            "re_evaluation": {"prior_status": "none", "diff_from_prior": "初回"},
        },
        ensure_ascii=False,
    )


class _FakePopen:
    """Controllable in-memory subprocess double for testing stop races and CLI isolation."""

    def __init__(
        self,
        *,
        cmd: list[str],
        env: dict[str, str],
        on_start: threading.Event | None = None,
        release_event: threading.Event | None = None,
        normal_rc: int = 0,
        killed_rc: int = 1,
        thread_id: str = "01999999-aaaa-bbbb-cccc-111111111111",
        output_payload: str | None = None,
        stderr_text: str = "",
        raise_timeout: bool = False,
        raise_communicate_exc: Exception | None = None,
    ) -> None:
        self.cmd = list(cmd)
        self.env = dict(env)
        self.pid = 999999
        self._on_start = on_start
        self._release = release_event
        self._normal_rc = normal_rc
        self._killed_rc = killed_rc
        self._thread_id = thread_id
        self._output_payload = output_payload
        self._stderr_text = stderr_text
        self._raise_timeout = raise_timeout
        self._raise_communicate_exc = raise_communicate_exc
        self._timeout_raised_once = False
        self._terminated = threading.Event()
        self.terminated_called = False
        self.killed_called = False
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return self.returncode

    def terminate(self) -> None:
        self.terminated_called = True
        self._terminated.set()
        if self._release:
            self._release.set()

    def kill(self) -> None:
        self.killed_called = True
        self._terminated.set()
        if self._release:
            self._release.set()

    def wait(self, timeout: float | None = None) -> int:
        self._terminated.wait(timeout=timeout or 1.0)
        if self.returncode is None:
            self.returncode = self._killed_rc
        return self.returncode

    def _find_output_file(self) -> Path | None:
        for flag in ("-o", "--output-last-message"):
            if flag in self.cmd:
                idx = self.cmd.index(flag)
                if idx + 1 < len(self.cmd):
                    return Path(self.cmd[idx + 1])
        return None

    def communicate(self, input: str | None = None, timeout: float | None = None) -> tuple[str, str]:
        if self._on_start:
            self._on_start.set()
        if self._raise_communicate_exc is not None:
            raise self._raise_communicate_exc
        if self._raise_timeout and not self._timeout_raised_once:
            self._timeout_raised_once = True
            raise subprocess.TimeoutExpired(cmd=self.cmd, timeout=timeout or 1)
        if self._release:
            self._release.wait(timeout=timeout or 5.0)
        if self._terminated.is_set():
            self.returncode = self._killed_rc
            return "", "terminated by owner stop"
        out_file = self._find_output_file()
        if out_file is not None and self._output_payload is not None:
            out_file.write_text(self._output_payload, encoding="utf-8")
        self.returncode = self._normal_rc
        stdout_jsonl = json.dumps({"type": "thread.started", "thread_id": self._thread_id}) + "\n"
        return stdout_jsonl, self._stderr_text


class FaultBoundaryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = Path(gettempdir()) / f"cockpit-fault-{uuid4().hex}"
        self.tmp_dir.mkdir(parents=True, exist_ok=True)
        self.addCleanup(rmtree, self.tmp_dir, True)
        self.store_path = self.tmp_dir / "cockpit_state.json"
        self.bridge_path = self.tmp_dir / "bridge_state.json"

    def _make_runtime(
        self,
        *,
        codex_adapter: CodexAdapter | None = None,
        disable_adopt: bool = False,
        start_workers: bool = False,
        ui_lease_sec: float | None = DEFAULT_UI_LEASE_SEC,
        join_request_ttl_sec: float = 90.0,
        dispatch_ack_timeout_sec: float = 60.0,
    ) -> CockpitRuntime:
        rt = CockpitRuntime(
            store_path=self.store_path,
            bridge_state_path=self.bridge_path,
            disable_adopt=disable_adopt,
            start_workers=start_workers,
            codex_adapter=codex_adapter,
            ui_lease_sec=ui_lease_sec,
            join_request_ttl_sec=join_request_ttl_sec,
            dispatch_ack_timeout_sec=dispatch_ack_timeout_sec,
        )
        self.addCleanup(rt.close)
        return rt

    def _write_valid_bridge_state(
        self,
        *,
        codex_threads: dict[str, str] | None = None,
        neon_conversations: dict[str, str] | None = None,
        bound_epoch: int = 0,
        bound_generation: int = 0,
    ) -> None:
        """Write a modern bridge_state.json with verified session_meta for tests expecting active session reuse."""
        data: dict = {
            "codex_threads": dict(codex_threads or {}),
            "codex_session_meta": {},
            "neon_conversations": dict(neon_conversations or {}),
            "neon_session_meta": {},
        }
        for rid, tid in (codex_threads or {}).items():
            data["codex_session_meta"][rid] = {
                "session_id": tid,
                "room_id": rid,
                "bound_epoch": bound_epoch,
                "bound_generation": bound_generation,
                "tainted": False,
                "tainted_reason": None,
                "tainted_at": None,
                "retired_ids": [],
            }
        for rid, cid in (neon_conversations or {}).items():
            data["neon_session_meta"][rid] = {
                "session_id": cid,
                "room_id": rid,
                "bound_epoch": bound_epoch,
                "bound_generation": bound_generation,
                "tainted": False,
                "tainted_reason": None,
                "tainted_at": None,
                "retired_ids": [],
            }
        self.bridge_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")

    def _http_get_text(
        self,
        base_url: str,
        path: str,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, str]:
        req = urllib.request.Request(f"{base_url}{path}", headers=dict(headers or {}), method="GET")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode("utf-8", errors="replace")

    def _bootstrap_owner_session(
        self,
        base_url: str,
        bootstrap_token: str,
    ) -> tuple[str, str, dict[str, str]]:
        """Redeem the one-time Owner bootstrap URL and return (cookie_header, csrf_token, combined_headers)."""
        opener = urllib.request.build_opener(_NoRedirectHandler())
        url = f"{base_url}/?owner_bootstrap={urllib.parse.quote(bootstrap_token)}"
        req = urllib.request.Request(url, method="GET")
        try:
            opener.open(req, timeout=5)
            self.fail("Expected 302 redirect from valid owner_bootstrap redemption")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 302, f"Expected 302 redirect, got {exc.code}")
            set_cookie = exc.headers.get("Set-Cookie") or ""
            self.assertIn("HttpOnly", set_cookie)
            self.assertIn("SameSite=Strict", set_cookie)
            jar = SimpleCookie()
            jar.load(set_cookie)
            sid = jar[OWNER_SESSION_COOKIE].value
            cookie_header = f"{OWNER_SESSION_COOKIE}={sid}"
        html_code, html_body = self._http_get_text(base_url, "/", headers={"Cookie": cookie_header})
        self.assertEqual(html_code, 200)
        csrf = _extract_owner_token_from_html(html_body)
        self.assertTrue(csrf and "COCKPIT_OWNER_TOKEN" not in csrf)
        return cookie_header, csrf, {"Cookie": cookie_header, "X-Cockpit-Owner-Token": csrf}

    def _http_call(
        self,
        base_url: str,
        method: str,
        path: str,
        payload: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, dict]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        req_headers = {"Content-Type": "application/json; charset=utf-8"} if data is not None else {}
        if headers:
            req_headers.update(headers)
        req = urllib.request.Request(f"{base_url}{path}", data=data, headers=req_headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            return exc.code, json.loads(raw) if raw.strip() else {}

    def test_f01_stop_during_resume_never_falls_back_to_fresh_exec(self) -> None:
        """Stopping an in-flight Codex resume must NEVER trigger a fresh `codex exec` fallback."""
        started_evt = threading.Event()
        release_evt = threading.Event()
        spawned: list[_FakePopen] = []

        def fake_popen(cmd, **kwargs):
            proc = _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt if len(spawned) == 0 else None,
                release_event=release_evt if len(spawned) == 0 else None,
                output_payload=_valid_review_json(),
            )
            spawned.append(proc)
            return proc

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)
        # Round4 single-store: register verified existing Codex thread in cockpit_state.json.
        reg = rt.controller.register_external_session(
            room_id="room-a",
            lane="codex",
            session_id="thread-existing-a",
            expected_epoch=0,
            expected_generation=0,
            method="test_setup",
        )
        self.assertTrue(reg["ok"])

        sent = rt.controller.commit_and_dispatch("room-a", "neon", "停止再現テスト", is_simulated=False)
        posted = rt.controller.post_lead_response("room-a", sent["dispatch"]["dispatch_id"], "NEON回答", is_simulated=False)
        req_id = posted["auto_review_request"]["request_id"]

        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(started_evt.wait(timeout=3.0), "fake codex resume did not start")

        stop_res = rt.stop_room_and_cancel_processes("room-a", reason="owner_stop")
        worker_th.join(timeout=5.0)
        self.assertFalse(worker_th.is_alive())

        # Exactly 1 spawn (the resume attempt); ZERO fallback `codex exec` spawns!
        self.assertEqual(len(spawned), 1, f"Unexpected fallback spawn: {[p.cmd for p in spawned]}")
        self.assertIn("resume", spawned[0].cmd)
        self.assertTrue(spawned[0].terminated_called)
        self.assertEqual(stop_res["room_epoch"], 1)
        self.assertEqual(rt.controller.get_review(req_id)["status"], "cancelled")
        codex_meta = rt.controller.get_external_session_meta("room-a", "codex")
        self.assertEqual(codex_meta["session_id"], "thread-existing-a")
        self.assertTrue(codex_meta["tainted"])
        self.assertIsNone(rt.get_active_codex_thread("room-a"))

        # Verify room-b is NOT blocked by room-a's aborted review.
        sent_b = rt.controller.commit_and_dispatch("room-b", "neon", "Bの継続確認", is_simulated=False)
        posted_b = rt.controller.post_lead_response("room-b", sent_b["dispatch"]["dispatch_id"], "B回答", is_simulated=False)
        req_b = posted_b["auto_review_request"]["request_id"]
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(rt.controller.get_review(req_b)["status"], "reviewed_no_objection")

    def test_f02_stop_before_spawn_gate_prevents_popen_launch_race(self) -> None:
        """Stop winning the serialized launch gate must guarantee 0 Popen calls."""
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        sent = rt.controller.commit_and_dispatch("room-a", "neon", "競合テスト", is_simulated=False)
        posted = rt.controller.post_lead_response("room-a", sent["dispatch"]["dispatch_id"], "回答", is_simulated=False)
        review = rt.controller.claim_next_review()
        self.assertIsNotNone(review)

        # Simulate stop occurring right between claim and subprocess spawn.
        rt.stop_room_and_cancel_processes("room-a", reason="owner_stop_race")

        outcome = adapter.run_auto_review(
            request_id=review["request_id"],
            room_id="room-a",
            room_name="案件A",
            goal="g",
            constraints=[],
            board_items=[],
            snapshot_text="競合テスト",
            lead_answer="回答",
            context_revision=review["context_revision"],
            board_revision=review["board_revision"],
            room_epoch=review["room_epoch"],
            is_simulated=False,
            can_start=lambda: rt.controller.can_execute_review(review["request_id"], review["room_epoch"]),
        )
        self.assertTrue(outcome["aborted_by_stop"])
        self.assertEqual(spawn_count, 0)

    def test_f02_spawn_winning_gate_is_captured_and_terminated_by_stop(self) -> None:
        """If Popen wins the serialized launch gate, subsequent stop MUST capture and terminate it."""
        entered_popen = threading.Event()
        release_popen = threading.Event()
        spawned: list[_FakePopen] = []

        def fake_popen(cmd, **kwargs):
            # Inside the short gate: signal stop thread to race right here while we are spawning/registering.
            entered_popen.set()
            proc = _FakePopen(cmd=cmd, env=kwargs["env"], release_event=release_popen, output_payload=_valid_review_json())
            spawned.append(proc)
            return proc

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        sent = rt.controller.commit_and_dispatch("room-a", "neon", "先行起動競合テスト", is_simulated=False)
        req_id = rt.controller.post_lead_response("room-a", sent["dispatch"]["dispatch_id"], "回答", is_simulated=False)["auto_review_request"]["request_id"]

        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(entered_popen.wait(timeout=3.0))

        # Race stop immediately while Popen is creating/registering inside the gate.
        stop_res = rt.stop_room_and_cancel_processes("room-a", reason="owner_stop_after_spawn")
        worker_th.join(timeout=5.0)
        self.assertFalse(worker_th.is_alive())
        self.assertEqual(len(spawned), 1)
        self.assertTrue(spawned[0].terminated_called)
        self.assertEqual(rt.controller.get_review(req_id)["status"], "cancelled")
        self.assertIn(req_id, stop_res["process_stop_results"])

    def test_f03_startup_quarantines_orphan_reviewing_and_queued_without_blocking_next_room(self) -> None:
        """Server restart must quarantine orphaned reviewing/queued/running/delivery_unknown work before workers start."""
        ctrl = MeetingController(self.store_path)
        d_running = ctrl.commit_and_dispatch("room-a", "neon", "実行中だった送信", is_simulated=False)["dispatch"]["dispatch_id"]
        ctrl.mark_dispatch_running(d_running)
        d_unknown = ctrl.commit_and_dispatch("room-a", "neon", "送達不明だった送信", is_simulated=False)["dispatch"]["dispatch_id"]
        ctrl.mark_dispatch_failed(d_unknown, "timeout", delivery_unknown=True)
        d_queued = ctrl.commit_and_dispatch("room-a", "neon", "未送信だった送信", is_simulated=False)["dispatch"]["dispatch_id"]

        # Create an orphaned `reviewing` review on room-a and a leftover `queued` review on room-b.
        d_orphan_review = ctrl.commit_and_dispatch("room-a", "neon", "孤児レビュー元", is_simulated=True)["dispatch"]["dispatch_id"]
        a_orphan = ctrl.post_lead_response("room-a", d_orphan_review, "回答1")["auto_review_request"]["request_id"]
        claimed = ctrl.claim_next_review()
        self.assertEqual(claimed["request_id"], a_orphan)  # Stuck in "reviewing" on disk!

        d_queued_review = ctrl.commit_and_dispatch("room-b", "neon", "待機レビュー元", is_simulated=True)["dispatch"]["dispatch_id"]
        r_queued = ctrl.post_lead_response("room-b", d_queued_review, "回答2")["auto_review_request"]["request_id"]
        self.assertEqual(ctrl.get_review(r_queued)["status"], "queued")

        # Simulate restart into a fresh CockpitRuntime.
        rt = self._make_runtime(start_workers=False)

        for did in (d_running, d_unknown, d_queued):
            job = rt.controller.get_dispatch(did)
            self.assertEqual(job["status"], "quarantined_after_restart")
            self.assertTrue(job["cancel_tombstone"])
        for rid in (a_orphan, r_queued):
            rev = rt.controller.get_review(rid)
            self.assertEqual(rev["status"], "cancelled")
            self.assertEqual(rev["execution_state"], "quarantined_after_restart")
            self.assertTrue(rev["cancel_tombstone"])

        self.assertEqual(rt.controller.get_room_epoch("room-a"), 1)
        self.assertEqual(rt.controller.get_room_epoch("room-b"), 1)
        self.assertEqual(rt.controller.list_pending_dispatches(), [])
        self.assertIsNone(rt.controller.claim_next_review())

        # Late reply arriving for a quarantined pre-restart dispatch must be isolated with 0 auto-reviews.
        late = rt.controller.post_lead_response("room-a", d_running, "再起動前の遅着回答")
        self.assertFalse(late["artifact"]["accepted_into_current_view"])
        self.assertTrue(late["artifact"]["arrived_after_stop"])
        self.assertIsNone(late["auto_review_request"])

        # Crucially: room-b MUST NOT be deadlocked by room-a's old orphaned `reviewing` record.
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "再起動後の正常B", is_simulated=True)["dispatch"]["dispatch_id"]
        r_b = rt.controller.post_lead_response("room-b", d_b, "正常回答B")["auto_review_request"]["request_id"]
        claimed_b = rt.controller.claim_next_review()
        self.assertIsNotNone(claimed_b)
        self.assertEqual(claimed_b["request_id"], r_b)

    def test_f03_dual_server_instance_lock_rejected(self) -> None:
        """Two CockpitRuntime instances must never open the same JSON store concurrently."""
        rt1 = self._make_runtime(start_workers=False)
        with self.assertRaises(SingleInstanceLockError):
            CockpitRuntime(
                store_path=self.store_path,
                bridge_state_path=self.bridge_path,
                start_workers=False,
            )
        rt1.close()
        rt2 = CockpitRuntime(
            store_path=self.store_path,
            bridge_state_path=self.bridge_path,
            start_workers=False,
        )
        rt2.close()

    def test_f04_adopt_blocked_in_experiment_room_server_flag_and_non_owner_actor(self) -> None:
        """P1-1 / F04: Server-verified Owner token is required for adopt/resume/resolve; experiment & CLI flag unconditionally 403."""
        rt = self._make_runtime(disable_adopt=False, start_workers=False)
        exp_room = rt.create_room(name="実験部屋1", goal="コア体験検証", experiment_mode=True, room_id="exp-core-1")
        exp_id = exp_room["room_id"]

        d_exp = rt.controller.commit_and_dispatch(exp_id, "neon", "実験問い", is_simulated=True)["dispatch"]["dispatch_id"]
        a_exp = rt.controller.post_lead_response(exp_id, d_exp, "実験回答")["artifact"]["artifact_id"]

        d_norm = rt.controller.commit_and_dispatch("room-a", "neon", "通常問い", is_simulated=True)["dispatch"]["dispatch_id"]
        a_norm = rt.controller.post_lead_response("room-a", d_norm, "通常回答")["artifact"]["artifact_id"]

        # Create stopped + delivery_unknown state on room-b to verify /resume and /resolve-delivery-unknown auth.
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "B確認", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d_b, "ambiguous", delivery_unknown=True)
        rt.stop_room_and_cancel_processes("room-b", reason="owner_stop")

        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        # Round2 P1-1: Independent unauthenticated viewer requesting GET / receives NO Owner token,
        # and /api/state never leaks bootstrap or session secrets.
        viewer_code, viewer_html = self._http_get_text(base_url, "/")
        self.assertEqual(viewer_code, 200)
        self.assertEqual(_extract_owner_token_from_html(viewer_html), "")
        st_code, st_body = self._http_call(base_url, "GET", "/api/state")
        self.assertEqual(st_code, 200)
        self.assertFalse(st_body["owner_authenticated"])
        self.assertNotIn(rt.owner_bootstrap_token, json.dumps(st_body))

        # Redeem one-time Owner bootstrap URL -> HttpOnly Cookie + paired CSRF token.
        owner_cookie, owner_token, owner_hdrs = self._bootstrap_owner_session(base_url, rt.owner_bootstrap_token)
        self.assertNotIn(owner_token, json.dumps(st_body))

        # Second redemption of the same one-time bootstrap secret MUST fail with 403.
        reuse_code, reuse_body = self._http_call(
            base_url, "GET", f"/?owner_bootstrap={urllib.parse.quote(rt.owner_bootstrap_token)}"
        )
        self.assertEqual(reuse_code, 403)
        self.assertEqual(reuse_body["reason"], "invalid_or_used_owner_bootstrap")

        # 1. Experiment room blocks adopt EVEN WITH valid Owner Cookie + CSRF token
        code, body = self._http_call(
            base_url, "POST", f"/api/rooms/{exp_id}/adopt",
            {"artifact_id": a_exp, "title": "禁止"}, headers=owner_hdrs,
        )
        self.assertEqual(code, 403)
        self.assertEqual(body["reason"], "adopt_disabled_in_experiment_room")
        self.assertEqual(rt.controller.get_room_state(exp_id)["board"]["items"], [])

        # 2. Normal room blocks independent viewer (no cookie/token), self-asserted actor header,
        #    cookie-only (missing CSRF), CSRF-only (missing cookie), forged cookie, and non-owner actor.
        for bad_headers in (
            None,
            {"X-Cockpit-Actor": "owner"},
            {"Cookie": owner_cookie},
            {"X-Cockpit-Owner-Token": owner_token},
            {"Cookie": f"{OWNER_SESSION_COOKIE}=forged-sid", "X-Cockpit-Owner-Token": owner_token},
            {"Cookie": owner_cookie, "X-Cockpit-Owner-Token": "forged-token"},
            {"X-Cockpit-Actor": "agent"},
            {"Cookie": owner_cookie, "X-Cockpit-Actor": "agent", "X-Cockpit-Owner-Token": owner_token},
        ):
            code, body = self._http_call(
                base_url, "POST", "/api/rooms/room-a/adopt",
                {"artifact_id": a_norm, "title": "未認証採択"}, headers=bad_headers,
            )
            self.assertEqual(code, 403, f"Expected 403 for headers={bad_headers}")
            self.assertEqual(body["reason"], "owner_only")
        self.assertEqual(rt.controller.get_room_state("room-a")["board"]["items"], [])

        # 3. /resume and /resolve-delivery-unknown also reject independent viewers / partial credentials with 403.
        for endpoint, payload in (
            ("/api/rooms/room-b/resume", {}),
            ("/api/rooms/room-b/resolve-delivery-unknown", {"target": "neon"}),
        ):
            for bad_hdr in (None, {"Cookie": owner_cookie}, {"X-Cockpit-Owner-Token": owner_token}):
                c_bad, b_bad = self._http_call(base_url, "POST", endpoint, payload, headers=bad_hdr)
                self.assertEqual(c_bad, 403)
                self.assertEqual(b_bad["reason"], "owner_only")
        self.assertTrue(rt.controller.get_room_state("room-b")["room"]["stopped"])
        self.assertTrue(rt.controller.has_delivery_unknown("room-b", "neon"))

        # 4. Normal room allows verified Owner session (Cookie + CSRF) for /adopt, /resume, /resolve-delivery-unknown.
        code, body = self._http_call(
            base_url, "POST", "/api/rooms/room-a/adopt",
            {"artifact_id": a_norm, "title": "Owner決定"}, headers=owner_hdrs,
        )
        self.assertEqual(code, 200)
        self.assertTrue(body["ok"])
        a_state = rt.controller.get_room_state("room-a")
        self.assertEqual(len(a_state["board"]["items"]), 1)
        self.assertEqual(a_state["board"]["adoption_records"][0]["actor_verification"], "owner_session_cookie_and_token")
        adopted_ev = [e for e in a_state["audit_events"] if e["event_type"] == "artifact_adopted"][-1]
        self.assertEqual(adopted_ev["payload"]["actor_verification"], "owner_session_cookie_and_token")

        c_res, b_res = self._http_call(base_url, "POST", "/api/rooms/room-b/resume", {}, headers=owner_hdrs)
        self.assertEqual(c_res, 200)
        self.assertFalse(b_res["stopped"])
        c_du, b_du = self._http_call(
            base_url, "POST", "/api/rooms/room-b/resolve-delivery-unknown",
            {"target": "neon", "resolution": "owner_verified"}, headers=owner_hdrs,
        )
        self.assertEqual(c_du, 200)
        self.assertTrue(b_du["ok"])
        b_events = rt.controller.get_room_state("room-b")["audit_events"]
        self.assertEqual(
            [e for e in b_events if e["event_type"] == "room_resumed"][-1]["payload"]["actor_verification"],
            "owner_session_cookie_and_token",
        )
        self.assertEqual(
            [e for e in b_events if e["event_type"] == "delivery_unknown_resolved"][-1]["payload"]["actor_verification"],
            "owner_session_cookie_and_token",
        )

        # 5. Real CLI argument parsing for `--experiment-no-adopt` blocks even verified Owner on normal rooms.
        cli_store = self.tmp_dir / "cli_no_adopt.json"
        cli_bridge = self.tmp_dir / "cli_no_adopt_bridge.json"
        cli_args = parse_args([
            "--store", str(cli_store),
            "--bridge-state", str(cli_bridge),
            "--experiment-no-adopt",
        ])
        self.assertTrue(cli_args.experiment_no_adopt)
        rt_cli = build_runtime_from_args(cli_args, start_workers=False)
        self.addCleanup(rt_cli.close)
        d_cli = rt_cli.controller.commit_and_dispatch("room-a", "neon", "CLIテスト", is_simulated=True)["dispatch"]["dispatch_id"]
        a_cli = rt_cli.controller.post_lead_response("room-a", d_cli, "回答")["artifact"]["artifact_id"]
        srv_cli = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt_cli))
        p_cli = srv_cli.server_address[1]
        threading.Thread(target=srv_cli.serve_forever, daemon=True).start()
        self.addCleanup(srv_cli.server_close)
        self.addCleanup(srv_cli.shutdown)
        cli_url = f"http://127.0.0.1:{p_cli}"
        _, _, cli_owner_hdrs = self._bootstrap_owner_session(cli_url, rt_cli.owner_bootstrap_token)
        c_blk, b_blk = self._http_call(
            cli_url, "POST", "/api/rooms/room-a/adopt",
            {"artifact_id": a_cli, "title": "CLI禁止"},
            headers=cli_owner_hdrs,
        )
        self.assertEqual(c_blk, 403)
        self.assertEqual(b_blk["reason"], "adopt_disabled_on_server")

    def test_f05_codex_env_strips_all_api_keys_and_command_enforces_memory_and_auth_isolation(self) -> None:
        """P2-4 / F05: Independent hard-coded contract verifies Codex AND NEON Sidecar strip all API keys and pass required flags."""
        captured_codex: list[tuple[list[str], dict[str, str]]] = []

        def fake_popen(cmd, **kwargs):
            captured_codex.append((list(cmd), dict(kwargs["env"])))
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        captured_sidecar_envs: list[dict[str, str]] = []

        def fake_sidecar_run(cmd, **kwargs):
            captured_sidecar_envs.append(dict(kwargs.get("env") or {}))
            return subprocess.CompletedProcess(cmd, 0, stdout='{"conversationId":"11111111-1111-1111-1111-111111111111"}', stderr="")

        injected_env = {k: f"secret-{k}" for k in CONTRACT_FORBIDDEN_API_ENV_VARS}
        with patch.dict(os.environ, injected_env, clear=False):
            adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
            res1 = adapter.run_auto_review(
                request_id="req-1", room_id="room-a", room_name="案件A", goal="g",
                constraints=[], board_items=[], snapshot_text="q", lead_answer="a",
                context_revision=1, board_revision=0, thread_id=None, is_simulated=False,
            )
            res2 = adapter.run_auto_review(
                request_id="req-2", room_id="room-a", room_name="案件A", goal="g",
                constraints=[], board_items=[], snapshot_text="q2", lead_answer="a2",
                context_revision=2, board_revision=0, thread_id="thread-abc", is_simulated=False,
            )
            res3 = adapter.run_direct_turn(
                dispatch_id="disp-1", room_id="room-a", room_name="案件A", goal="g",
                constraints=[], board_items=[], snapshot_text="direct",
                context_revision=3, board_revision=0, is_simulated=False,
            )
            with (
                patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["fake-agentapi.exe"]),
                patch.object(neon_bridge.subprocess, "run", side_effect=fake_sidecar_run),
            ):
                rc_new, _, _ = neon_bridge._run_agentapi(["new-conversation", "hello"])
                rc_send, _, _ = neon_bridge._run_agentapi(["send-message", "11111111-1111-1111-1111-111111111111", "hi"])

        self.assertEqual(res1["status"], "reviewed_no_objection")
        self.assertEqual(res2["status"], "reviewed_no_objection")
        self.assertTrue(res3["ok"])
        self.assertEqual((rc_new, rc_send), (0, 0))
        self.assertEqual(len(captured_codex), 3)
        self.assertEqual(len(captured_sidecar_envs), 2)

        for cmd, env in captured_codex:
            for forbidden_var in CONTRACT_FORBIDDEN_API_ENV_VARS:
                self.assertNotIn(forbidden_var, env, f"{forbidden_var} leaked into Codex subprocess env")
            for flag, value in CONTRACT_REQUIRED_CODEX_FLAG_PAIRS:
                _assert_flag_pair_present(self, cmd, flag, value)

        for sc_env in captured_sidecar_envs:
            self.assertTrue(len(sc_env) > 0, "Sidecar subprocess did not pass an explicit isolated env")
            for forbidden_var in CONTRACT_FORBIDDEN_API_ENV_VARS:
                self.assertNotIn(forbidden_var, sc_env, f"{forbidden_var} leaked into NEON Sidecar subprocess env")

    def test_f06_room_scoped_neon_sessions_and_lazy_creation_never_leak_across_rooms(self) -> None:
        """Each room must keep its own NEON conversation ID and lazily create one without inheriting room-a."""
        self.bridge_path.write_text(
            json.dumps({"neon_conversation_id": "11111111-1111-1111-1111-111111111111"}),
            encoding="utf-8",
        )
        rt = self._make_runtime(start_workers=False)
        exp = rt.create_room(name="独立実験部屋", goal="隔離確認", experiment_mode=True, room_id="exp-iso")
        # P1-8: Experiment rooms wait for initial UI connection before dispatching.
        rt.touch_ui_heartbeat()

        # Dispatch in exp-iso must NOT receive room-a's legacy conversation ID.
        sent = rt.controller.commit_and_dispatch(exp["room_id"], "neon", "実験初回入力", is_simulated=False)
        rt.register_session_dispatch(sent["dispatch"])
        work = rt.claim_next_for_sidecar()
        task = work["dispatch"]
        self.assertIsNotNone(task)
        self.assertEqual(task["room_id"], "exp-iso")
        self.assertIsNone(task["conversation_id"])
        # P1-5: Outbound intent is already persisted on disk as `dispatching` before Sidecar invokes agentapi.
        self.assertEqual(rt.controller.get_dispatch(task["dispatch_id"])["status"], "dispatching")

        # Drive sidecar handle_dispatch against a live local HTTP server with mocked agentapi.
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        agentapi_calls: list[list[str]] = []

        def fake_agentapi(args: list[str], timeout: int = 30) -> tuple[int, str, str]:
            agentapi_calls.append(list(args))
            return 0, json.dumps({"conversationId": "22222222-2222-2222-2222-222222222222"}), ""

        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_run_agentapi", side_effect=fake_agentapi),
        ):
            neon_bridge.handle_dispatch(task)

        self.assertEqual(len(agentapi_calls), 1)
        self.assertEqual(agentapi_calls[0][0], "new-conversation")
        # Round4 single-store: legacy bridge_state ID was absorbed as unverified/retired for room-a,
        # while exp-iso registered its own verified active conversation inside cockpit_state.json.
        self.assertEqual(
            rt.controller.get_external_session_meta("room-a", "neon")["session_id"],
            "11111111-1111-1111-1111-111111111111",
        )
        self.assertEqual(
            rt.controller.get_active_external_session("exp-iso", "neon"),
            "22222222-2222-2222-2222-222222222222",
        )
        self.assertEqual(rt.controller.get_dispatch(task["dispatch_id"])["status"], "running")

    def test_f07_sidecar_ambiguous_failure_defaults_to_delivery_unknown_and_blocks_auto_retry(self) -> None:
        """Ambiguous non-zero send-message failure must record delivery_unknown and hold lane automation."""
        self.bridge_path.write_text(
            json.dumps({"neon_conversations": {"room-a": "11111111-1111-1111-1111-111111111111"}}),
            encoding="utf-8",
        )
        rt = self._make_runtime(start_workers=False)
        sent1 = rt.controller.commit_and_dispatch("room-a", "neon", "曖昧失敗1", is_simulated=False)
        rt.register_session_dispatch(sent1["dispatch"])
        task1 = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task1)

        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_run_agentapi", return_value=(1, "", "connection reset after send")),
        ):
            neon_bridge.handle_dispatch(task1)

        job1 = rt.controller.get_dispatch(task1["dispatch_id"])
        self.assertEqual(job1["status"], "delivery_unknown")
        self.assertEqual(job1["execution_state"], "delivery_unknown")

        # Lane must hold automated Sidecar dispatches while delivery_unknown is unresolved.
        sent2 = rt.controller.commit_and_dispatch("room-a", "neon", "後続送信", is_simulated=False)
        rt.register_session_dispatch(sent2["dispatch"])
        self.assertIsNone(rt.claim_next_for_sidecar()["dispatch"])

        # A late answer for a delivery_unknown dispatch must NOT auto-trigger dependent Codex review.
        late = rt.controller.post_lead_response("room-a", task1["dispatch_id"], "実は届いていた回答")
        self.assertFalse(late["artifact"]["accepted_into_current_view"])
        self.assertIn("delivery_unknown_origin", late["artifact"]["isolation_reasons"])
        self.assertIsNone(late["auto_review_request"])

    def test_f08_write_once_snapshot_failure_is_audited_not_swallowed(self) -> None:
        """Snapshot write failures must be recorded in audit_events rather than silently swallowed."""
        def fake_popen(cmd, **kwargs):
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json("watch_silent", "様子見"))

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        sent = rt.controller.commit_and_dispatch("room-a", "neon", "スナップショット失敗監査", is_simulated=False)
        rt.controller.post_lead_response("room-a", sent["dispatch"]["dispatch_id"], "回答", is_simulated=False)

        real_open = os.open

        def selective_open(path, *args, **kwargs):
            if "snapshots" in str(path):
                raise PermissionError("disk readonly")
            return real_open(path, *args, **kwargs)

        with patch("app.server.os.open", side_effect=selective_open):
            self.assertTrue(rt.process_one_review_step())

        events = [e["event_type"] for e in rt.controller.get_room_state("room-a")["audit_events"]]
        self.assertIn("snapshot_write_failed", events)

    def test_f10_stop_then_resume_isolates_old_epoch_late_reply_and_prevents_auto_review(self) -> None:
        """Even after resume_room clears stopped=False, old-epoch late NEON answers must be isolated with 0 auto-reviews."""
        rt = self._make_runtime(start_workers=False)
        d0 = rt.controller.commit_and_dispatch("room-a", "neon", "旧世代の問い", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_running(d0)

        # Stop (bumps room_epoch 0 -> 1) and immediately resume (stopped=False, epoch stays 1).
        rt.stop_room_and_cancel_processes("room-a", reason="owner_stop")
        rt.controller.resume_room("room-a")
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["stopped"])
        self.assertEqual(rt.controller.get_room_epoch("room-a"), 1)

        # Late reply from epoch 0 arrives after resume!
        late = rt.controller.post_lead_response("room-a", d0, "停止前のNEON遅着回答", is_simulated=False)
        self.assertFalse(late["artifact"]["accepted_into_current_view"])
        self.assertTrue(late["artifact"]["arrived_after_stop"])
        self.assertIn("epoch_mismatch", late["artifact"]["isolation_reasons"])
        self.assertIsNone(late["auto_review_request"])
        self.assertIsNone(rt.controller.claim_next_review())

    def test_f10_single_acceptance_gate_isolates_late_epoch_stale_and_cancelled_thread_updates(self) -> None:
        """Stale or old-epoch late completions must never overwrite codex_threads and must taint resumed external threads."""
        self._write_valid_bridge_state(codex_threads={"room-a": "thread-good-v1"})
        started_evt = threading.Event()
        release_evt = threading.Event()

        def fake_popen(cmd, **kwargs):
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt,
                release_event=release_evt,
                thread_id="thread-stale-must-not-overwrite",
                output_payload=_valid_review_json("objection_raised", "旧版の指摘"),
            )

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "r1 質問", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "r1 回答", is_simulated=False)["auto_review_request"]["request_id"]

        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))

        # Advance room revision to r2 while r1 review is still running (making r1 stale).
        rt.controller.commit_and_dispatch("room-a", "neon", "r2 新前提", is_simulated=False)
        release_evt.set()
        worker_th.join(timeout=5.0)

        rev = rt.controller.get_review(r1)
        self.assertTrue(rev["is_stale"])
        self.assertFalse(rev["accepted_into_current_view"])
        self.assertIn("stale_revision", rev["isolation_reasons"])
        # Single acceptance gate blocked stale thread overwrite AND tainted the resumed thread (Round2 P1-4)!
        self.assertEqual(rt._bridge_meta["codex_threads"]["room-a"], "thread-good-v1")
        self.assertIsNone(rt.get_active_codex_thread("room-a", 0))
        events = [e["event_type"] for e in rt.controller.get_room_state("room-a")["audit_events"]]
        self.assertIn("late_thread_update_blocked", events)
        self.assertIn("late_result_isolated", events)

        # Old-epoch NEON session registration must also be rejected cleanly.
        rt.stop_room_and_cancel_processes("room-a")
        rt.controller.resume_room("room-a")
        reg = rt.register_room_neon_session(
            room_id="room-a",
            conversation_id="33333333-3333-3333-3333-333333333333",
            expected_epoch=0,
        )
        self.assertFalse(reg["ok"])
        self.assertTrue(reg["isolated"])
        self.assertNotIn("room-a", rt._bridge_meta.get("neon_conversations", {}))

    def test_f03_f07_delivery_unknown_persists_across_restart_until_explicit_resolve(self) -> None:
        """Restart and epoch bump must NEVER clear delivery_unknown lane holds; only explicit reconciliation does."""
        self.bridge_path.write_text(
            json.dumps({"neon_conversations": {"room-a": "11111111-1111-1111-1111-111111111111"}}),
            encoding="utf-8",
        )
        rt1 = self._make_runtime(start_workers=False)
        d1 = rt1.controller.commit_and_dispatch("room-a", "neon", "送信不明になる入力", is_simulated=False)["dispatch"]["dispatch_id"]
        rt1.controller.mark_dispatch_failed(d1, "host timeout after send", delivery_unknown=True)
        self.assertTrue(rt1.controller.has_delivery_unknown("room-a", "neon"))
        rt1.close()

        # Restart into a brand-new CockpitRuntime (quarantine bumps room_epoch 0 -> 1).
        rt2 = self._make_runtime(start_workers=False)
        self.assertEqual(rt2.controller.get_room_epoch("room-a"), 1)
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "neon"))

        # Even after restart, Sidecar must NOT automatically dispatch on room-a's neon lane.
        d2 = rt2.controller.commit_and_dispatch("room-a", "neon", "再起動後の送信", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d2)
        self.assertIsNone(rt2.claim_next_for_sidecar()["dispatch"])

        # Non-owner actor cannot clear the lane hold.
        denied = rt2.controller.resolve_delivery_unknown("room-a", "neon", actor="agent")
        self.assertFalse(denied["ok"])
        self.assertEqual(denied["reason"], "owner_only")
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "neon"))

        # Explicit Owner reconciliation clears the hold and allows new dispatches,
        # while switching away from the tainted pre-restart NEON session (P1-4).
        cleared = rt2.controller.resolve_delivery_unknown("room-a", "neon", resolution="verified_unsent", actor="owner")
        self.assertTrue(cleared["ok"])
        self.assertFalse(rt2.controller.has_delivery_unknown("room-a", "neon"))
        claimed = rt2.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed["dispatch_id"], d2["dispatch_id"])
        self.assertIsNone(claimed["conversation_id"])

    def test_budget_pre_reservation_enforces_limits_and_persists_across_stop_resume_and_restart(self) -> None:
        """Consumed room_budget must block excess calls and NEVER reset across stop/resume/restart."""
        spawn_calls = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_calls
            spawn_calls += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter1 = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt1 = self._make_runtime(codex_adapter=adapter1, start_workers=False)
        rt1.controller.configure_room_budget("room-a", max_total_auto_calls=2, max_auto_steps_per_turn=4)

        for idx in range(2):
            d = rt1.controller.commit_and_dispatch("room-a", "neon", f"問い{idx}", is_simulated=False)["dispatch"]["dispatch_id"]
            rt1.controller.post_lead_response("room-a", d, f"回答{idx}", is_simulated=False)
            self.assertTrue(rt1.process_one_review_step())
        self.assertEqual(spawn_calls, 2)

        # Stop, resume, and full server restart must NOT restore consumed total_auto_calls.
        rt1.stop_room_and_cancel_processes("room-a")
        rt1.controller.resume_room("room-a")
        rt1.close()

        adapter2 = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt2 = self._make_runtime(codex_adapter=adapter2, start_workers=False)
        d3 = rt2.controller.commit_and_dispatch("room-a", "neon", "予算超過後の問い", is_simulated=False)["dispatch"]["dispatch_id"]
        r3 = rt2.controller.post_lead_response("room-a", d3, "予算超過後の回答", is_simulated=False)["auto_review_request"]["request_id"]
        self.assertTrue(rt2.process_one_review_step())

        # Subprocess was NEVER spawned for the 3rd review; blocked by pre-dispatch budget gate!
        self.assertEqual(spawn_calls, 2)
        rev3 = rt2.controller.get_review(r3)
        self.assertEqual(rev3["status"], "cancelled")
        self.assertIn("budget_total_exhausted", rev3["isolation_reasons"])
        events = [e["event_type"] for e in rt2.controller.get_room_state("room-a")["audit_events"]]
        self.assertIn("budget_exhausted", events)

    def test_ui_disconnect_holds_next_auto_dispatch_and_reconnect_alone_does_not_auto_resume(self) -> None:
        """Expired UI lease must hold next auto-dispatches; reconnect heartbeat alone must NOT resume them."""
        spawn_calls = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_calls
            spawn_calls += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False, ui_lease_sec=5.0)
        import time as _time
        t0 = _time.monotonic() - 10.0
        rt.touch_ui_heartbeat(now_mono=t0)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "UI切断前", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "回答", is_simulated=False)["auto_review_request"]["request_id"]

        # Lease expired (10s > 5s) -> ui_disconnected_hold engages on room-a.
        held = rt.check_ui_connection_health()
        self.assertIn("room-a", held)
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

        # Queued review must NOT be claimed or executed while UI is disconnected.
        self.assertFalse(rt.process_one_review_step())
        self.assertEqual(spawn_calls, 0)

        # Reconnect heartbeat alone (fresh timestamp) must NOT clear ui_disconnected_hold or auto-resume dispatches!
        rt.touch_ui_heartbeat()
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])
        self.assertFalse(rt.process_one_review_step())
        self.assertEqual(spawn_calls, 0)

        # Explicit Owner resume clears the hold and allows normal execution while UI is live.
        rt.controller.resume_room("room-a")
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(spawn_calls, 1)
        self.assertEqual(rt.controller.get_review(r1)["status"], "reviewed_no_objection")

    def test_f10_same_epoch_old_board_revision_never_pollutes_current_state(self) -> None:
        """Within the same epoch, a review from an older board_revision must not overwrite codex_threads and taints resumed thread."""
        self._write_valid_bridge_state(codex_threads={"room-a": "thread-b0-good"})
        started_evt = threading.Event()
        release_evt = threading.Event()

        def fake_popen(cmd, **kwargs):
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt,
                release_event=release_evt,
                thread_id="thread-stale-board-overwrite",
                output_payload=_valid_review_json("objection_raised", "旧決定版 b0 の指摘"),
            )

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "b0 質問", is_simulated=False)["dispatch"]["dispatch_id"]
        posted = rt.controller.post_lead_response("room-a", d1, "b0 回答", is_simulated=False)
        a1 = posted["artifact"]["artifact_id"]
        r1 = posted["auto_review_request"]["request_id"]

        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))

        # Owner adopts -> board_revision moves 0 -> 1 while room_epoch stays 0!
        adopted = rt.controller.adopt_artifact("room-a", a1, "Owner決定")
        self.assertTrue(adopted["ok"])
        self.assertEqual(rt.controller.get_room_epoch("room-a"), 0)

        release_evt.set()
        worker_th.join(timeout=5.0)

        rev = rt.controller.get_review(r1)
        self.assertTrue(rev["is_stale"])
        self.assertFalse(rev["accepted_into_current_view"])
        self.assertIn("stale_revision", rev["isolation_reasons"])
        self.assertEqual(rt._bridge_meta["codex_threads"]["room-a"], "thread-b0-good")
        self.assertIsNone(rt.get_active_codex_thread("room-a", 0))

    # ------------------------------------------------------------------
    # Stage A Astra Independent Review Regressions (P1-2..P1-9, P2-1..P2-5)
    # ------------------------------------------------------------------

    def test_p1_2_isolated_artifacts_never_reenter_next_neon_brief(self) -> None:
        """P1-2: Isolated, stale, old-epoch, delivery_unknown, and simulated artifacts must never leak into next NEON brief."""
        rt = self._make_runtime(start_workers=False)

        # 1. Old-epoch accepted + late-after-stop isolated artifact (epoch 0 -> 1)
        d_old_ok = rt.controller.commit_and_dispatch("room-a", "neon", "旧世代通常", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d_old_ok, "OLD_EPOCH_SECRET_TEXT", is_simulated=False)
        d_stopped = rt.controller.commit_and_dispatch("room-a", "neon", "停止前実行", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_running(d_stopped)
        rt.stop_room_and_cancel_processes("room-a", reason="owner_stop")
        rt.controller.resume_room("room-a")
        late_stop = rt.controller.post_lead_response("room-a", d_stopped, "STOPPED_ISOLATED_SECRET", is_simulated=False)
        self.assertFalse(late_stop["artifact"]["accepted_into_current_view"])

        # 2. Same-epoch (epoch 1) accepted live artifact -> MUST appear in brief
        d_good = rt.controller.commit_and_dispatch("room-a", "neon", "現行世代の正常入力", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d_good, "CURRENT_ACCEPTED_LIVE_ANSWER", is_simulated=False)

        # 3. Same-epoch simulated artifact -> MUST NOT leak into live brief
        d_sim = rt.controller.commit_and_dispatch("room-a", "neon", "模擬入力", is_simulated=True)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d_sim, "SIMULATED_ONLY_SECRET", is_simulated=True)

        # 4. Same-epoch stale live artifact -> MUST NOT leak into brief
        d_stale = rt.controller.commit_and_dispatch("room-a", "neon", "r_old", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_running(d_stale)
        d_du = rt.controller.commit_and_dispatch("room-a", "neon", "r_du", is_simulated=False)["dispatch"]["dispatch_id"]
        stale_res = rt.controller.post_lead_response("room-a", d_stale, "STALE_REVISION_SECRET", is_simulated=False)
        self.assertFalse(stale_res["artifact"]["accepted_into_current_view"])

        # 5. Same-epoch delivery_unknown-origin artifact (after resolve) -> MUST NOT leak into brief
        rt.controller.mark_dispatch_failed(d_du, "ambiguous", delivery_unknown=True)
        rt.controller.resolve_delivery_unknown("room-a", "neon", resolution="owner_confirmed", actor="owner")
        du_late = rt.controller.post_lead_response("room-a", d_du, "DELIVERY_UNKNOWN_ORIGIN_SECRET", is_simulated=False)
        self.assertFalse(du_late["artifact"]["accepted_into_current_view"])

        # All artifacts remain preserved in UI history (`get_room_state()["artifacts"]`).
        all_history_text = "\n".join(a["content"] for a in rt.controller.get_room_state("room-a")["artifacts"])
        for marker in (
            "OLD_EPOCH_SECRET_TEXT",
            "STOPPED_ISOLATED_SECRET",
            "SIMULATED_ONLY_SECRET",
            "STALE_REVISION_SECRET",
            "DELIVERY_UNKNOWN_ORIGIN_SECRET",
            "CURRENT_ACCEPTED_LIVE_ANSWER",
        ):
            self.assertIn(marker, all_history_text)

        # Claim next live NEON dispatch and write its actual Sidecar brief file.
        d_next = rt.controller.commit_and_dispatch("room-a", "neon", "次の本依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_next)
        task = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task)
        with patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir):
            brief_path = neon_bridge._write_dispatch_brief(task)
        brief_text = brief_path.read_text(encoding="utf-8")

        self.assertIn("CURRENT_ACCEPTED_LIVE_ANSWER", brief_text)
        for forbidden in (
            "OLD_EPOCH_SECRET_TEXT",
            "STOPPED_ISOLATED_SECRET",
            "SIMULATED_ONLY_SECRET",
            "STALE_REVISION_SECRET",
            "DELIVERY_UNKNOWN_ORIGIN_SECRET",
        ):
            self.assertNotIn(forbidden, brief_text, f"Isolated text {forbidden} leaked into NEON brief")

    def test_p1_3_delivery_unknown_origin_remains_isolated_even_after_explicit_resolve(self) -> None:
        """P1-3: Resolving a delivery_unknown lane hold keeps immutable had_delivery_unknown so same-epoch/rev late replies stay isolated."""
        rt = self._make_runtime(start_workers=False)
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "曖昧送信", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d1, "timeout after send", delivery_unknown=True)
        self.assertTrue(rt.controller.get_dispatch(d1)["had_delivery_unknown"])

        # Owner clears the lane hold (status becomes "failed", epoch & revision unchanged).
        cleared = rt.controller.resolve_delivery_unknown("room-a", "neon", resolution="owner_confirmed", actor="owner")
        self.assertTrue(cleared["ok"])
        resolved_job = rt.controller.get_dispatch(d1)
        self.assertEqual(resolved_job["status"], "failed")
        self.assertTrue(resolved_job["had_delivery_unknown"])
        self.assertTrue(resolved_job["cancel_tombstone"])

        # Late reply for d1 arrives on the SAME epoch and SAME context_revision -> MUST STILL be isolated!
        late = rt.controller.post_lead_response("room-a", d1, "解消後に遅着した回答", is_simulated=False)
        self.assertFalse(late["artifact"]["accepted_into_current_view"])
        self.assertIn("delivery_unknown_origin", late["artifact"]["isolation_reasons"])
        self.assertIsNone(late["auto_review_request"])
        self.assertFalse(rt.process_one_review_step())

    def test_p1_4_tainted_sessions_switch_to_fresh_after_stop_and_delivery_unknown_and_reject_cross_room_attach(self) -> None:
        """P1-4 / Round4 Spec §3.0: In-flight stop or delivery_unknown taints sessions (forcing fresh next turn), idle pause preserves warm sessions, and cross-room ID reuse is rejected."""
        started_evt = threading.Event()
        release_evt = threading.Event()
        spawned_cmds: list[list[str]] = []

        def fake_popen(cmd, **kwargs):
            spawned_cmds.append(list(cmd))
            idx = len(spawned_cmds)
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt if idx == 1 else None,
                release_event=release_evt if idx == 1 else None,
                thread_id=f"thread-fresh-{idx}",
                output_payload=_valid_review_json(),
            )

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)
        self.assertTrue(
            rt.controller.register_external_session(
                room_id="room-a",
                lane="neon",
                session_id="11111111-1111-1111-1111-111111111111",
                expected_epoch=0,
                expected_generation=0,
                method="test_setup",
            )["ok"]
        )
        self.assertTrue(
            rt.controller.register_external_session(
                room_id="room-a",
                lane="codex",
                session_id="thread-old-a",
                expected_epoch=0,
                expected_generation=0,
                method="test_setup",
            )["ok"]
        )

        # 1. Cross-room manual NEON attach MUST be rejected (HTTP 409) when ID already belongs to room-a.
        conflict = rt.request_join_neon(room_id="room-b", conversation_id="11111111-1111-1111-1111-111111111111")
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["reason"], "conversation_id_already_bound_to_other_room")
        self.assertIsNone(rt.controller.get_active_external_session("room-b", "neon"))

        # 2. Inner Variable Valve (Spec §3.0): Clean idle pause -> resume preserves warm external sessions!
        rt.stop_room_and_cancel_processes("room-a", reason="clean_idle_pause")
        rt.controller.resume_room("room-a")
        self.assertEqual(rt.get_active_neon_conversation("room-a"), "11111111-1111-1111-1111-111111111111")
        self.assertEqual(rt.get_active_codex_thread("room-a"), "thread-old-a")

        # 3. Hard Lock: Interrupting in-flight NEON + Codex work via Stop taints BOTH sessions and forces fresh sessions next turn!
        d_inflight = rt.controller.commit_and_dispatch("room-a", "neon", "中断されるターン", is_simulated=False)["dispatch"]
        rt.controller.post_lead_response("room-a", d_inflight["dispatch_id"], "回答", is_simulated=False)
        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))

        d_neon_inflight = rt.controller.commit_and_dispatch("room-a", "neon", "送信中NEON", is_simulated=False)["dispatch"]
        rt.controller.mark_dispatch_dispatching(d_neon_inflight["dispatch_id"])

        rt.stop_room_and_cancel_processes("room-a", reason="owner_stop_inflight")
        worker_th.join(timeout=5.0)
        self.assertEqual(len(spawned_cmds), 1)
        self.assertIn("resume", spawned_cmds[0])
        self.assertTrue(rt.controller.has_delivery_unknown("room-a", "codex"))
        self.assertTrue(rt.controller.has_delivery_unknown("room-a", "neon"))
        rt.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        rt.controller.resume_room("room-a")

        d_next = rt.controller.commit_and_dispatch("room-a", "neon", "再開後の新規送信", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_next)
        task = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task)
        # Old tainted NEON conversation is NOT reused!
        self.assertIsNone(task["conversation_id"])

        # Register fresh NEON session for current epoch/generation and finish turn -> Codex review MUST start a fresh exec (NO resume).
        cur_ep = rt.controller.get_room_epoch("room-a")
        cur_neon_gen = rt.controller.get_session_generation("room-a", "neon")
        reg = rt.register_room_neon_session(
            room_id="room-a",
            conversation_id="22222222-2222-2222-2222-222222222222",
            expected_epoch=cur_ep,
            expected_generation=cur_neon_gen,
            dispatch_id=d_next["dispatch_id"],
            expected_context_revision=d_next["context_revision"],
            attempt_id=task["attempt_id"],
            require_generation=True,
        )
        self.assertTrue(reg["ok"])
        rt.controller.post_lead_response("room-a", d_next["dispatch_id"], "新セッションの回答", is_simulated=False)
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(len(spawned_cmds), 2)
        self.assertNotIn("resume", spawned_cmds[1])
        self.assertEqual(rt.get_active_codex_thread("room-a"), "thread-fresh-2")

        # 4. Subsequent normal turn on same untainted generation DOES reuse the fresh thread.
        d_ok2 = rt.controller.commit_and_dispatch("room-a", "neon", "同世代の次ターン", is_simulated=False)["dispatch"]
        rt.controller.post_lead_response("room-a", d_ok2["dispatch_id"], "回答2", is_simulated=False)
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(len(spawned_cmds), 3)
        self.assertIn("resume", spawned_cmds[2])
        self.assertIn("thread-fresh-2", spawned_cmds[2])

        # 5. Same-epoch delivery_unknown (even directly via controller) bumps session_generation and forces fresh session!
        d_du = rt.controller.commit_and_dispatch("room-a", "neon", "同世代送達不明", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d_du, "ambiguous transport reset", delivery_unknown=True)
        rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        d_after_du = rt.controller.commit_and_dispatch("room-a", "neon", "解消後の新規ターン", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_after_du)
        task_after_du = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task_after_du)
        self.assertIsNone(task_after_du["conversation_id"])

    def test_p1_5_neon_dispatch_intent_persisted_before_send_and_spawn_vs_rc127_separated(self) -> None:
        """P1-5: Disk records `dispatching` before Sidecar sends; crash before /running holds lane; FileNotFoundError != rc==127."""
        self.bridge_path.write_text(
            json.dumps({"neon_conversations": {"room-a": "11111111-1111-1111-1111-111111111111"}}),
            encoding="utf-8",
        )
        rt1 = self._make_runtime(start_workers=False)
        d1 = rt1.controller.commit_and_dispatch("room-a", "neon", "クラッシュ前送信", is_simulated=False)["dispatch"]
        rt1.register_session_dispatch(d1)
        task1 = rt1.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task1)
        self.assertTrue(task1.get("attempt_id"))

        # Even BEFORE Sidecar sends /running, disk already persists `dispatching`.
        persisted = rt1.controller.get_dispatch(d1["dispatch_id"])
        self.assertEqual(persisted["status"], "dispatching")
        self.assertEqual(persisted["execution_state"], "dispatching")
        rt1.close()

        # Simulate crash & restart before /running ever arrived -> lane MUST be held as delivery_unknown!
        rt2 = self._make_runtime(start_workers=False)
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "neon"))
        d_blocked = rt2.controller.commit_and_dispatch("room-a", "neon", "再起動後の後続", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d_blocked)
        self.assertIsNone(rt2.claim_next_for_sidecar()["dispatch"])

        # Clear hold to test FileNotFoundError (spawn failed -> unsent) vs child exit code 127 (delivery_unknown).
        rt2.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt2))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        task_spawn = rt2.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task_spawn)
        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["nonexistent-agentapi.exe"]),
            patch.object(neon_bridge.subprocess, "run", side_effect=FileNotFoundError("no such binary")),
        ):
            neon_bridge.handle_dispatch(task_spawn)

        # Launch failure itself is definitively unsent: failed, NOT delivery_unknown, lane NOT held.
        job_spawn = rt2.controller.get_dispatch(task_spawn["dispatch_id"])
        self.assertEqual(job_spawn["status"], "failed")
        self.assertFalse(job_spawn["had_delivery_unknown"])
        self.assertFalse(rt2.controller.has_delivery_unknown("room-a", "neon"))

        # Now child process DOES launch and exits with code 127 -> MUST be delivery_unknown=True!
        d_rc127 = rt2.controller.commit_and_dispatch("room-a", "neon", "子プロセスrc127", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d_rc127)
        task_rc127 = rt2.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task_rc127)
        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["fake-agentapi.exe"]),
            patch.object(
                neon_bridge.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["fake-agentapi.exe"], 127, stdout="", stderr="child exited 127"),
            ),
        ):
            neon_bridge.handle_dispatch(task_rc127)

        job_127 = rt2.controller.get_dispatch(d_rc127["dispatch_id"])
        self.assertEqual(job_127["status"], "delivery_unknown")
        self.assertTrue(job_127["had_delivery_unknown"])
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "neon"))

    def test_p1_6_codex_no_auto_fallback_timeout_and_restart_enter_delivery_unknown_with_attempt_id(self) -> None:
        """P1-6: Resume failure never auto-falls back (1:1 budget/attempt); timeout & in-flight restart enter delivery_unknown."""
        spawned: list[_FakePopen] = []

        def fake_popen_rc1(cmd, **kwargs):
            proc = _FakePopen(cmd=cmd, env=kwargs["env"], normal_rc=1, stderr_text="resume transport dropped")
            spawned.append(proc)
            return proc

        adapter1 = CodexAdapter(popen_factory=fake_popen_rc1, executable_finder=lambda: "fake-codex.exe")
        rt1 = self._make_runtime(codex_adapter=adapter1, start_workers=False)
        self.assertTrue(
            rt1.controller.register_external_session(
                room_id="room-a",
                lane="codex",
                session_id="thread-existing-a",
                expected_epoch=0,
                expected_generation=0,
                method="test_setup",
            )["ok"]
        )

        d1 = rt1.controller.commit_and_dispatch("room-a", "neon", "resume失敗", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt1.controller.post_lead_response("room-a", d1, "回答1", is_simulated=False)["auto_review_request"]["request_id"]
        self.assertTrue(rt1.process_one_review_step())

        # Strictly 1 spawn (NO fresh exec fallback), 1 budget call, 1 attempt_id, lane held as delivery_unknown!
        self.assertEqual(len(spawned), 1)
        self.assertIn("resume", spawned[0].cmd)
        rev1 = rt1.controller.get_review(r1)
        self.assertEqual(rev1["execution_state"], "delivery_unknown")
        self.assertTrue(rev1["had_delivery_unknown"])
        self.assertTrue(rev1.get("attempt_id"))
        self.assertTrue(rt1.controller.has_delivery_unknown("room-a", "codex"))
        self.assertEqual(rt1.controller.get_room_state("room-a")["room"]["room_budget_usage"]["total_auto_calls"], 1)

        # Timeout on auto-review & direct Codex both enter delivery_unknown lane hold.
        rt1.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        rt1.close()

        def fake_popen_timeout(cmd, **kwargs):
            return _FakePopen(cmd=cmd, env=kwargs["env"], raise_timeout=True)

        adapter2 = CodexAdapter(popen_factory=fake_popen_timeout, executable_finder=lambda: "fake-codex.exe")
        rt2 = self._make_runtime(codex_adapter=adapter2, start_workers=False)
        d2 = rt2.controller.commit_and_dispatch("room-a", "neon", "レビュータイムアウト", is_simulated=False)["dispatch"]["dispatch_id"]
        r2 = rt2.controller.post_lead_response("room-a", d2, "回答2", is_simulated=False)["auto_review_request"]["request_id"]
        self.assertTrue(rt2.process_one_review_step())
        self.assertEqual(rt2.controller.get_review(r2)["execution_state"], "delivery_unknown")
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "codex"))

        rt2.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        d_dir = rt2.controller.commit_and_dispatch("room-a", "codex", "直接タイムアウト", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d_dir)
        self.assertTrue(rt2.process_one_direct_codex_step())
        self.assertEqual(rt2.controller.get_dispatch(d_dir["dispatch_id"])["status"], "delivery_unknown")
        self.assertTrue(rt2.controller.has_delivery_unknown("room-a", "codex"))

        # Restart with a live `reviewing` review on disk -> persists delivery_unknown lane hold on room-a without blocking room-b!
        rt2.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        d3 = rt2.controller.commit_and_dispatch("room-a", "neon", "再起動クラッシュ時reviewing", is_simulated=False)["dispatch"]["dispatch_id"]
        r3 = rt2.controller.post_lead_response("room-a", d3, "回答3", is_simulated=False)["auto_review_request"]["request_id"]
        claimed = rt2.controller.claim_and_reserve_next_review(reviewer_id="codex")
        self.assertEqual(claimed["review"]["request_id"], r3)
        self.assertEqual(rt2.controller.get_review(r3)["status"], "reviewing")
        rt2.close()

        rt3 = self._make_runtime(
            codex_adapter=CodexAdapter(
                popen_factory=lambda cmd, **kw: _FakePopen(cmd=cmd, env=kw["env"], output_payload=_valid_review_json()),
                executable_finder=lambda: "fake-codex.exe",
            ),
            start_workers=False,
        )
        self.assertTrue(rt3.controller.has_delivery_unknown("room-a", "codex"))
        # room-a auto-review is held, while room-b progresses normally!
        d_a4 = rt3.controller.commit_and_dispatch("room-a", "neon", "A後続", is_simulated=False)["dispatch"]["dispatch_id"]
        r_a4 = rt3.controller.post_lead_response("room-a", d_a4, "A後続回答", is_simulated=False)["auto_review_request"]["request_id"]
        d_b1 = rt3.controller.commit_and_dispatch("room-b", "neon", "B正常", is_simulated=False)["dispatch"]["dispatch_id"]
        r_b1 = rt3.controller.post_lead_response("room-b", d_b1, "B正常回答", is_simulated=False)["auto_review_request"]["request_id"]
        self.assertTrue(rt3.process_one_review_step())
        self.assertEqual(rt3.controller.get_review(r_b1)["status"], "reviewed_no_objection")
        self.assertEqual(rt3.controller.get_review(r_a4)["status"], "queued")

    def test_p1_7_atomic_claim_and_budget_reservation_recovers_from_transient_write_failure(self) -> None:
        """P1-7: Transient disk write failure during claim+budget reservation rolls back cleanly without deadlocking room-a or room-b."""
        rt = self._make_runtime(start_workers=False)
        review_ids: list[str] = []
        for room_id in ("room-a", "room-b"):
            job = rt.controller.commit_and_dispatch(room_id, "neon", f"{room_id} input", is_simulated=True)["dispatch"]
            rev = rt.controller.post_lead_response(room_id, job["dispatch_id"], f"{room_id} output", is_simulated=True)["auto_review_request"]
            review_ids.append(rev["request_id"])

        store = rt.controller._store
        real_write = store._write
        injected: list[str] = []

        def fail_once_on_budget_write(state):
            if not injected and state["rooms"]["room-a"]["room"]["room_budget_usage"]["total_auto_calls"] > 0:
                injected.append("failed_once")
                raise OSError("synthetic write failure")
            return real_write(state)

        with patch.object(store, "_write", side_effect=fail_once_on_budget_write):
            with self.assertRaisesRegex(OSError, "synthetic write failure"):
                rt.process_one_review_step()

        self.assertEqual(len(injected), 1)
        # Fully rolled back: room-a is STILL `queued`, NOT stuck in `reviewing`, usage is 0.
        self.assertEqual([rt.controller.get_review(rid)["status"] for rid in review_ids], ["queued", "queued"])
        self.assertEqual(rt.controller.get_room_state("room-a")["room"]["room_budget_usage"]["total_auto_calls"], 0)

        # Once disk recovers, both room-a and room-b make full progress cleanly!
        self.assertTrue(rt.process_one_review_step())
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(
            [rt.controller.get_review(rid)["status"] for rid in review_ids],
            ["reviewed_no_objection", "reviewed_no_objection"],
        )
        self.assertEqual(rt.controller.get_room_state("room-a")["room"]["room_budget_usage"]["total_auto_calls"], 1)
        self.assertEqual(rt.controller.get_room_state("room-b")["room"]["room_budget_usage"]["total_auto_calls"], 1)

    def test_p1_8_default_launcher_ui_lease_initial_connect_wait_and_owner_resume(self) -> None:
        """P1-8: Default launcher args enforce positive ui_lease_sec; experiment rooms wait for initial UI; reconnect alone never resumes."""
        # 1. Standard launcher CLI args default to positive UI lease (30.0s), NOT None.
        args = parse_args(["--host", "127.0.0.1", "--port", "8765", "--store", str(self.store_path), "--bridge-state", str(self.bridge_path)])
        self.assertEqual(args.ui_lease_sec, DEFAULT_UI_LEASE_SEC)
        self.assertGreater(args.ui_lease_sec, 0)

        rt = build_runtime_from_args(args, start_workers=False)
        self.addCleanup(rt.close)
        exp = rt.create_room(name="実験UI監視", goal="g", experiment_mode=True, room_id="exp-ui")

        # 2. Before initial UI connection, experiment room holds back automated dispatch & review.
        d_exp = rt.controller.commit_and_dispatch(exp["room_id"], "neon", "初回接続前", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_exp)
        self.assertIsNone(rt.claim_next_for_sidecar()["dispatch"])

        # 3. If UI never connects beyond lease, initial-connect timeout engages persistent hold.
        held_initial = rt.check_ui_connection_health(now_mono=rt._started_mono + DEFAULT_UI_LEASE_SEC + 5.0)
        self.assertIn("room-a", held_initial)
        self.assertIn(exp["room_id"], held_initial)
        self.assertTrue(rt.controller.get_room_state(exp["room_id"])["room"]["ui_disconnected_hold"])

        # 4. Round2 P1-9: Unauthenticated polling (/api/state, /api/rooms/<id>) MUST NOT update UI liveness,
        #    and unauthenticated /api/ui/heartbeat is rejected with 403.
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        self.assertIsNone(rt._last_ui_seen_mono)
        c_st, _ = self._http_call(base_url, "GET", "/api/state")
        self.assertEqual(c_st, 200)
        c_rm, _ = self._http_call(base_url, "GET", "/api/rooms/room-a")
        self.assertEqual(c_rm, 200)
        c_hb_unauth, _ = self._http_call(base_url, "POST", "/api/ui/heartbeat", {})
        self.assertEqual(c_hb_unauth, 403)
        self.assertIsNone(rt._last_ui_seen_mono)

        # Authenticated Owner UI session DOES update UI liveness, yet reconnect alone NEVER clears ui_disconnected_hold!
        _, _, owner_hdrs = self._bootstrap_owner_session(base_url, rt.owner_bootstrap_token)
        c_st_auth, st_auth = self._http_call(base_url, "GET", "/api/state", headers=owner_hdrs)
        self.assertEqual(c_st_auth, 200)
        self.assertTrue(st_auth["owner_authenticated"])
        self.assertIsNotNone(rt._last_ui_seen_mono)
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

        # Unauthenticated /resume rejected with 403.
        c_unauth, _ = self._http_call(base_url, "POST", f"/api/rooms/{exp['room_id']}/resume", {})
        self.assertEqual(c_unauth, 403)
        self.assertTrue(rt.controller.get_room_state(exp["room_id"])["room"]["ui_disconnected_hold"])

        # Verified Owner session (Cookie + CSRF) resumes cleanly.
        c_ok, _ = self._http_call(
            base_url, "POST", f"/api/rooms/{exp['room_id']}/resume", {},
            headers=owner_hdrs,
        )
        self.assertEqual(c_ok, 200)
        self.assertFalse(rt.controller.get_room_state(exp["room_id"])["room"]["ui_disconnected_hold"])

        # 5. After UI connects at t=10 and goes silent until t=1000, default runtime holds all rooms.
        rt.touch_ui_heartbeat(now_mono=10.0)
        held_later = rt.check_ui_connection_health(now_mono=1000.0)
        self.assertIn(exp["room_id"], held_later)

    def test_p1_9_shared_commit_point_serializes_stop_persistence_and_codex_spawn(self) -> None:
        """P1-9: Stop persistence and Codex spawn share one serialized gate; zero spawns can occur after stop persists."""
        stop_entered_store = threading.Event()
        release_stop_store = threading.Event()
        spawn_observed_stopped: list[bool] = []
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            # Observe store state at exact moment of Popen!
            spawn_observed_stopped.append(rt.controller.get_room_state("room-a")["room"]["stopped"])
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "共通確定点テスト", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d1, "回答", is_simulated=False)
        review = rt.controller.claim_next_review()
        self.assertIsNotNone(review)

        real_stop = rt.controller.stop_room

        def slow_stop(room_id: str, reason: str = "owner_stop"):
            stop_entered_store.set()
            release_stop_store.wait(timeout=3.0)
            return real_stop(room_id, reason=reason)

        stop_result_box: list[dict] = []
        with patch.object(rt.controller, "stop_room", side_effect=slow_stop):
            stop_th = threading.Thread(
                target=lambda: stop_result_box.append(rt.stop_room_and_cancel_processes("room-a", reason="race_stop"))
            )
            stop_th.start()
            self.assertTrue(stop_entered_store.wait(timeout=3.0))

            # Launch attempt arrives while stop is inside the shared commit point persisting to store.
            outcome_box: list[dict] = []
            spawn_th = threading.Thread(
                target=lambda: outcome_box.append(
                    adapter.run_auto_review(
                        request_id=review["request_id"],
                        room_id="room-a",
                        room_name="案件A",
                        goal="g",
                        constraints=[],
                        board_items=[],
                        snapshot_text="q",
                        lead_answer="a",
                        context_revision=review["context_revision"],
                        board_revision=review["board_revision"],
                        room_epoch=review["room_epoch"],
                        is_simulated=False,
                        can_start=lambda: rt.controller.can_execute_review(review["request_id"], review["room_epoch"]),
                    )
                )
            )
            spawn_th.start()
            time.sleep(0.05)
            # Release stop persistence; spawn thread MUST now see committed stop and spawn 0 times!
            release_stop_store.set()
            stop_th.join(timeout=5.0)
            spawn_th.join(timeout=5.0)

        self.assertEqual(spawn_count, 0)
        self.assertEqual(spawn_observed_stopped, [])
        self.assertTrue(outcome_box[0]["aborted_by_stop"])

    def test_p2_1_legacy_budget_migration_inherits_limit_and_usage(self) -> None:
        """P2-1: Legacy store without room_budget/room_budget_usage inherits max_auto_reviews and auto_review_count."""
        legacy = initial_state(3)
        legacy_room = legacy["rooms"]["room-a"]["room"]
        del legacy_room["room_budget"]
        del legacy_room["room_budget_usage"]
        legacy_room["auto_review_count"] = 2
        self.store_path.write_text(json.dumps(legacy, ensure_ascii=False), encoding="utf-8")

        migrated = ensure_state_defaults(json.loads(self.store_path.read_text(encoding="utf-8")))["rooms"]["room-a"]["room"]
        self.assertEqual(migrated["room_budget"]["max_total_auto_calls"], 3)
        self.assertEqual(migrated["room_budget_usage"]["total_auto_calls"], 2)

        rt = self._make_runtime(start_workers=False)
        # Exactly 1 call remains (2 -> 3); next call is blocked by budget_total_exhausted.
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "残り1枠", is_simulated=True)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "回答1", is_simulated=True)["auto_review_request"]["request_id"]
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(rt.controller.get_review(r1)["status"], "reviewed_no_objection")
        self.assertEqual(rt.controller.get_room_state("room-a")["room"]["room_budget_usage"]["total_auto_calls"], 3)

        # Even if max_auto_reviews were raised manually, room_budget cap of 3 is already reached.
        res = rt.controller.reserve_auto_budget("room-a", "codex_auto_review", target="codex")
        self.assertFalse(res["ok"])
        self.assertEqual(res["reason"], "budget_total_exhausted")

    def test_p2_2_close_retains_store_lock_while_worker_alive(self) -> None:
        """P2-2: CockpitRuntime.close()/stop_workers() must NOT release the store lock while any worker thread is still alive."""
        worker_started = threading.Event()
        release_worker = threading.Event()

        def stuck_worker() -> None:
            worker_started.set()
            release_worker.wait(timeout=5.0)

        rt = self._make_runtime(start_workers=False)
        th = threading.Thread(target=stuck_worker, name="stuck-worker", daemon=True)
        rt._threads.append(th)
        th.start()
        self.assertTrue(worker_started.wait(timeout=2.0))

        # Worker is still alive after short timeout -> close() returns False and KEEPS store lock!
        self.assertFalse(rt.close(timeout=0.05))
        self.assertTrue(rt._instance_lock.acquired)
        with self.assertRaises(SingleInstanceLockError):
            CockpitRuntime(store_path=self.store_path, bridge_state_path=self.bridge_path, start_workers=False)

        # Release worker, wait for clean exit -> close() returns True and releases lock.
        release_worker.set()
        self.assertTrue(rt.close(timeout=2.0))
        self.assertFalse(rt._instance_lock.acquired)

        rt2 = CockpitRuntime(store_path=self.store_path, bridge_state_path=self.bridge_path, start_workers=False)
        rt2.close()

    def test_p2_3_join_requests_are_room_scoped_id_checked_and_expirable(self) -> None:
        """P2-3: Pending join requests are per-room, verified by join_request_id, expire on TTL, and never block other rooms."""
        rt = self._make_runtime(start_workers=False, ui_lease_sec=None, join_request_ttl_sec=10.0)

        # 1. Room-a requests join and Sidecar claims it (in-flight).
        req_a = rt.request_join_neon(room_id="room-a", room_name="案件A", now_mono=100.0)
        self.assertTrue(req_a["ok"])
        work1 = rt.claim_next_for_sidecar(now_mono=101.0)
        self.assertEqual(work1["join_request"]["join_request_id"], req_a["join_request_id"])

        # 2. While room-a join is still in-flight, room-b normal dispatch MUST NOT be starved!
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "Bの通常仕事", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_b)
        work2 = rt.claim_next_for_sidecar(now_mono=102.0)
        self.assertIsNone(work2["join_request"])
        self.assertIsNotNone(work2["dispatch"])
        self.assertEqual(work2["dispatch"]["dispatch_id"], d_b["dispatch_id"])

        # 3. Mismatched join_request_id completion is rejected and does NOT clear room-a's active request.
        bad = rt.complete_join_request(
            {"join_request_id": "join-wrong-id", "room_id": "room-a", "ok": True, "conversation_id": "99999999-9999-9999-9999-999999999999"},
            now_mono=103.0,
        )
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["reason"], "join_request_mismatch")
        self.assertEqual(len(rt.controller.list_pending_join_requests(room_id="room-a")), 1)

        # 4. After TTL expires (100 + 10 = 110 < 120), stale join request is pruned and completion is rejected.
        late_ok = rt.complete_join_request(
            {"join_request_id": req_a["join_request_id"], "room_id": "room-a", "ok": True, "conversation_id": "88888888-8888-8888-8888-888888888888"},
            now_mono=120.0,
        )
        self.assertFalse(late_ok["ok"])
        self.assertEqual(rt.controller.list_pending_join_requests(room_id="room-a"), [])
        events = [e["event_type"] for e in rt.controller.get_room_state("room-a")["audit_events"]]
        self.assertIn("join_request_expired", events)

    def test_p2_5_reserved_reasoning_effort_snapshot_matches_actual_codex_invocation(self) -> None:
        """P2-5: Changing Codex reasoning_effort after budget reservation must not alter the reserved review's CLI effort."""
        captured_cmds: list[list[str]] = []

        def fake_popen(cmd, **kwargs):
            captured_cmds.append(list(cmd))
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(
            reasoning_effort="low",
            popen_factory=fake_popen,
            executable_finder=lambda: "fake-codex.exe",
        )
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "effort一致テスト", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d1, "回答", is_simulated=False)

        real_claim_reserve = rt.controller.claim_and_reserve_next_review

        def mutate_effort_after_reserve(*args, **kwargs):
            res = real_claim_reserve(*args, **kwargs)
            # Mutate live adapter config right after reservation (simulating concurrent UI settings change).
            adapter.configure(reasoning_effort="ultra")
            return res

        with patch.object(rt.controller, "claim_and_reserve_next_review", side_effect=mutate_effort_after_reserve):
            self.assertTrue(rt.process_one_review_step())

        self.assertEqual(len(captured_cmds), 1)
        _assert_flag_pair_present(self, captured_cmds[0], "-c", 'model_reasoning_effort="low"')
        usage = rt.controller.get_room_state("room-a")["room"]["room_budget_usage"]
        self.assertEqual(usage["total_auto_calls"], 1)
        self.assertEqual(usage["high_effort_used"], 0)

    # ------------------------------------------------------------------
    # Stage A Round 2 Astra Independent Review Regressions (P1-2..P1-8, P2-2..P2-6)
    # ------------------------------------------------------------------

    def test_round2_p1_2_legacy_misaccepted_artifact_reconciled_and_excluded_from_brief(self) -> None:
        """Round2 P1-2: Legacy artifact wrongly marked accepted_into_current_view=True from a delivery_unknown dispatch is reconciled and never enters NEON brief."""
        ctrl = MeetingController(self.store_path)
        d_du = ctrl.commit_and_dispatch("room-a", "neon", "旧送達不明ジョブ", is_simulated=False)["dispatch"]["dispatch_id"]
        ctrl.mark_dispatch_failed(d_du, "timeout", delivery_unknown=True)
        ctrl.resolve_delivery_unknown("room-a", "neon", actor="owner")

        # Synthesize a pre-fix legacy store where a late artifact for d_du was wrongly stored as accepted_into_current_view=True.
        raw = json.loads(self.store_path.read_text(encoding="utf-8"))
        raw["dispatches"][d_du].pop("had_delivery_unknown", None)
        raw["artifacts"]["art-legacy-bad"] = {
            "artifact_id": "art-legacy-bad",
            "room_id": "room-a",
            "dispatch_id": d_du,
            "context_revision": 1,
            "board_revision": 0,
            "room_epoch": 0,
            "input_cutoff_seq": 1,
            "speaker": "neon",
            "content": "LEGACY_MISACCEPTED_DELIVERY_UNKNOWN_SECRET",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "status": "completed",
            "is_simulated": False,
            "arrived_after_stop": False,
            "accepted_into_current_view": True,
            "isolation_reasons": [],
        }
        self.store_path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")

        rt = self._make_runtime(start_workers=False)
        reconciled_art = next(a for a in rt.controller.get_room_state("room-a")["artifacts"] if a["artifact_id"] == "art-legacy-bad")
        self.assertFalse(reconciled_art["accepted_into_current_view"])
        self.assertIn("delivery_unknown_origin", reconciled_art["isolation_reasons"])

        d_ok = rt.controller.commit_and_dispatch("room-a", "neon", "現行正常ターン", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d_ok, "CLEAN_CURRENT_ANSWER", is_simulated=False)

        d_next = rt.controller.commit_and_dispatch("room-a", "neon", "次の依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_next)
        task = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task)
        with patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir):
            brief_path = neon_bridge._write_dispatch_brief(task)
        brief_text = brief_path.read_text(encoding="utf-8")
        self.assertIn("CLEAN_CURRENT_ANSWER", brief_text)
        self.assertNotIn("LEGACY_MISACCEPTED_DELIVERY_UNKNOWN_SECRET", brief_text)

    def test_round2_p1_3_legacy_bridge_state_tainted_same_room_reattach_and_stale_generation_rejected(self) -> None:
        """Round2 P1-3: Legacy bridge_state without session_meta is tainted on startup; same-room retired ID reattach and stale session_generation are rejected."""
        # 1. Legacy bridge_state lacking session_meta has unverified origin -> tainted on startup even with 0 startup quarantine!
        self.bridge_path.write_text(
            json.dumps({
                "neon_conversations": {"room-a": "11111111-1111-1111-1111-111111111111"},
                "codex_threads": {"room-a": "thread-legacy-unverified"},
            }),
            encoding="utf-8",
        )
        rt = self._make_runtime(start_workers=False)
        self.assertIsNone(rt.get_active_neon_conversation("room-a", 0))
        self.assertIsNone(rt.get_active_codex_thread("room-a", 0))

        # 2. Same-room manual re-attach of the tainted/retired ID MUST be rejected.
        reattach_legacy = rt.request_join_neon(room_id="room-a", conversation_id="11111111-1111-1111-1111-111111111111")
        self.assertFalse(reattach_legacy["ok"])
        self.assertEqual(reattach_legacy["reason"], "tainted_or_retired_conversation_id")

        # 3. Register a fresh NEON ID on generation 0, then trigger same-epoch delivery_unknown (generation 0 -> 1).
        reg_fresh = rt.register_room_neon_session(
            room_id="room-a",
            conversation_id="22222222-2222-2222-2222-222222222222",
            expected_epoch=0,
            expected_generation=0,
        )
        self.assertTrue(reg_fresh["ok"])

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "送達不明", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d1, "dropped", delivery_unknown=True)
        rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        self.assertEqual(rt.controller.get_session_generation("room-a", "neon"), 1)

        # Same-room re-attach of old generation 0 ID MUST be rejected!
        reattach_old = rt.request_join_neon(room_id="room-a", conversation_id="22222222-2222-2222-2222-222222222222")
        self.assertFalse(reattach_old["ok"])
        self.assertEqual(reattach_old["reason"], "tainted_or_retired_conversation_id")

        # Late Sidecar session registration carrying stale session_generation=0 on same epoch 0 MUST be rejected!
        stale_gen_reg = rt.register_room_neon_session(
            room_id="room-a",
            conversation_id="33333333-3333-3333-3333-333333333333",
            expected_epoch=0,
            expected_generation=0,
        )
        self.assertFalse(stale_gen_reg["ok"])
        self.assertEqual(stale_gen_reg["reason"], "session_generation_mismatch")
        self.assertIsNone(rt.get_active_neon_conversation("room-a", 0))

    def test_round2_p1_4_isolated_late_review_on_resumed_thread_forces_fresh_codex_exec(self) -> None:
        """Round2 P1-4 / Round4 Spec §3.0: Clean stale_revision preserves warm thread + recallable fragment, while uncertain stop/delivery_unknown isolation atomically taints thread and forces fresh exec."""
        started_evt = threading.Event()
        release_evt = threading.Event()
        spawned_cmds: list[list[str]] = []

        def fake_popen(cmd, **kwargs):
            spawned_cmds.append(list(cmd))
            idx = len(spawned_cmds)
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt if idx == 1 else None,
                release_event=release_evt if idx == 1 else None,
                thread_id="thread-resumed-orig" if idx in (1, 2) else "thread-brand-new-3",
                output_payload=_valid_review_json(),
            )

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)
        self.assertTrue(
            rt.controller.register_external_session(
                room_id="room-a",
                lane="codex",
                session_id="thread-resumed-orig",
                expected_epoch=0,
                expected_generation=0,
                method="test_setup",
            )["ok"]
        )

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "r1 質問", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "r1 回答", is_simulated=False)["auto_review_request"]["request_id"]

        th = threading.Thread(target=rt.process_one_review_step)
        th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))

        # (A) Inner Variable Valve: Pure stale_revision (r1 -> r2 with clean transport) isolates r1 from current view
        #     and keeps it as a recallable fragment WITHOUT wiping the warm Codex thread!
        d2 = rt.controller.commit_and_dispatch("room-a", "neon", "r2 新質問", is_simulated=False)["dispatch"]["dispatch_id"]
        release_evt.set()
        th.join(timeout=5.0)

        self.assertIn("resume", spawned_cmds[0])
        self.assertIn("thread-resumed-orig", spawned_cmds[0])
        self.assertFalse(rt.controller.get_review(r1)["accepted_into_current_view"])
        self.assertEqual(rt.get_active_codex_thread("room-a", 0), "thread-resumed-orig")
        recallable = rt.controller.get_recallable_fragments("room-a")
        self.assertTrue(any(f["kind"] == "review" and f["fragment_id"] == r1 for f in recallable))

        # Next normal review on r2 still enjoys warm continuity on thread-resumed-orig.
        rt.controller.post_lead_response("room-a", d2, "r2 正常回答", is_simulated=False)
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(len(spawned_cmds), 2)
        self.assertIn("resume", spawned_cmds[1])
        self.assertIn("thread-resumed-orig", spawned_cmds[1])

        # (B) Hard Lock: When a resumed review is isolated due to real stop/epoch uncertainty (HARD_SESSION_TAINT_REASONS),
        #     record_review_result atomically taints the thread in the same transaction so the next review launches a fresh `codex exec`!
        d3 = rt.controller.commit_and_dispatch("room-a", "neon", "r3 質問", is_simulated=False)["dispatch"]["dispatch_id"]
        r3 = rt.controller.post_lead_response("room-a", d3, "r3 回答", is_simulated=False)["auto_review_request"]["request_id"]
        rt.controller.claim_and_reserve_next_review(reviewer_id="codex")
        # Stop crosses epoch while review is in flight; simulate late completion arriving after epoch bump.
        rt.controller.stop_room("room-a", reason="owner_stop")
        if rt.controller.has_delivery_unknown("room-a", "codex"):
            rt.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        rt.controller.resume_room("room-a")
        rt.controller.record_review_result(
            request_id=r3,
            status="reviewed_no_objection",
            summary="停止跨ぎ遅着",
            rationale="old epoch",
            candidate_thread_id="thread-resumed-orig",
            started_session_generation=0,
        )
        self.assertIsNone(rt.get_active_codex_thread("room-a"))

        d4 = rt.controller.commit_and_dispatch("room-a", "neon", "r4 回復後質問", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d4, "r4 回答", is_simulated=False)
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(len(spawned_cmds), 3)
        self.assertNotIn("resume", spawned_cmds[2])
        self.assertNotIn("thread-resumed-orig", spawned_cmds[2])
        self.assertEqual(rt.get_active_codex_thread("room-a"), "thread-brand-new-3")

    def test_round2_p1_5_unconfirmed_dispatching_blocks_next_send_and_reaps_to_delivery_unknown(self) -> None:
        """Round2 P1-5: If Sidecar drops without reporting /running or /failed, unconfirmed `dispatching` blocks next send and times out into delivery_unknown."""
        self._write_valid_bridge_state(neon_conversations={"room-a": "11111111-1111-1111-1111-111111111111"})
        rt = self._make_runtime(start_workers=False, dispatch_ack_timeout_sec=30.0)

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "第1依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d1)
        task1 = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task1)
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "dispatching")

        # Sidecar silently dies without ever sending /running or /failed; second dispatch is queued on room-a.
        d2 = rt.controller.commit_and_dispatch("room-a", "neon", "第2依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d2)

        # While d1 is still unconfirmed `dispatching`, room-a MUST NOT hand out d2!
        self.assertIsNone(rt.claim_next_for_sidecar()["dispatch"])
        self.assertEqual(rt.controller.get_dispatch(d2["dispatch_id"])["status"], "queued")

        # Other room (room-b) is NOT blocked by room-a's unconfirmed dispatch.
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "B依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_b)
        task_b = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task_b)
        self.assertEqual(task_b["room_id"], "room-b")

        # After dispatch_ack_timeout_sec elapses, d1 is automatically reaped to delivery_unknown and lane is held!
        future_utc = (datetime.now(timezone.utc) + timedelta(seconds=120)).isoformat()
        self.assertIsNone(rt.claim_next_for_sidecar(now_utc=future_utc)["dispatch"])
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "delivery_unknown")
        self.assertTrue(rt.controller.has_delivery_unknown("room-a", "neon"))
        self.assertIsNone(rt.get_active_neon_conversation("room-a", 0))

    def test_round2_p1_6_stop_cancels_pending_join_and_sidecar_authorize_launch_blocks_after_stop(self) -> None:
        """Round2 P1-6: Room stop cancels pending join requests and blocks Sidecar pre-launch authorization (0 agentapi launches)."""
        rt = self._make_runtime(start_workers=False)

        # 1. Pending join request queued BEFORE stop must be cancelled by stop and NEVER claimed afterwards.
        req = rt.request_join_neon(room_id="room-a", room_name="案件A")
        self.assertTrue(req["ok"])
        rt.stop_room_and_cancel_processes("room-a", reason="owner_stop")
        self.assertEqual(rt.controller.list_pending_join_requests(room_id="room-a"), [])
        self.assertEqual(rt.controller.get_join_request(req["join_request_id"])["status"], "cancelled")
        work_after_stop = rt.claim_next_for_sidecar()
        self.assertIsNone(work_after_stop["join_request"])

        # 2. Even if Sidecar already claimed a join request OR dispatch BEFORE stop, authorize-launch rejects it with 0 agentapi calls!
        rt.controller.resume_room("room-a")
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        agentapi_calls: list[list[str]] = []

        def fake_agentapi(args: list[str], timeout: int = 30) -> tuple[int, str, str]:
            agentapi_calls.append(list(args))
            return 0, json.dumps({"conversationId": "44444444-4444-4444-4444-444444444444"}), ""

        # Claim join request before stop -> stop room -> Sidecar attempts handle_join_request -> 0 calls.
        req2 = rt.request_join_neon(room_id="room-a", room_name="案件A")
        claimed_join = rt.claim_next_for_sidecar()["join_request"]
        self.assertEqual(claimed_join["join_request_id"], req2["join_request_id"])
        rt.stop_room_and_cancel_processes("room-a", reason="stop_before_join_launch")
        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_run_agentapi", side_effect=fake_agentapi),
        ):
            neon_bridge.handle_join_request(claimed_join)
        self.assertEqual(len(agentapi_calls), 0)

        # Claim normal dispatch before stop -> stop room -> Sidecar attempts handle_dispatch -> 0 calls.
        if rt.controller.has_delivery_unknown("room-a", "neon"):
            rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        rt.controller.resume_room("room-a")
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "停止直前依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d1)
        claimed_disp = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(claimed_disp)
        rt.stop_room_and_cancel_processes("room-a", reason="stop_before_dispatch_launch")
        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_run_agentapi", side_effect=fake_agentapi),
        ):
            neon_bridge.handle_dispatch(claimed_disp)
        self.assertEqual(len(agentapi_calls), 0)

    def test_round2_p1_7_local_kill_and_post_spawn_communicate_error_hold_delivery_unknown_lane(self) -> None:
        """Round2 P1-7: Local termination of a spawned Codex process AND post-spawn communicate errors hold codex lane as delivery_unknown."""
        # 1. Spawned auto-review killed by Owner stop -> delivery_unknown_lanes["codex"] persists across resume_room!
        started_evt = threading.Event()
        release_evt = threading.Event()
        spawn_count = 0

        def fake_popen_kill(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt if spawn_count == 1 else None,
                release_event=release_evt if spawn_count == 1 else None,
                output_payload=_valid_review_json(),
            )

        adapter1 = CodexAdapter(popen_factory=fake_popen_kill, executable_finder=lambda: "fake-codex.exe")
        rt1 = self._make_runtime(codex_adapter=adapter1, start_workers=False)
        d1 = rt1.controller.commit_and_dispatch("room-a", "neon", "ローカル終了テスト", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt1.controller.post_lead_response("room-a", d1, "回答1", is_simulated=False)["auto_review_request"]["request_id"]

        th = threading.Thread(target=rt1.process_one_review_step)
        th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))
        rt1.stop_room_and_cancel_processes("room-a", reason="owner_stop")
        th.join(timeout=5.0)

        self.assertTrue(rt1.controller.get_review(r1)["had_delivery_unknown"])
        self.assertTrue(rt1.controller.has_delivery_unknown("room-a", "codex"))
        # Plain resume_room does NOT clear delivery_unknown lane hold; next review on room-a stays queued!
        rt1.controller.resume_room("room-a")
        d2 = rt1.controller.commit_and_dispatch("room-a", "neon", "再開後の次依頼", is_simulated=False)["dispatch"]["dispatch_id"]
        r2 = rt1.controller.post_lead_response("room-a", d2, "回答2", is_simulated=False)["auto_review_request"]["request_id"]
        self.assertFalse(rt1.process_one_review_step())
        self.assertEqual(spawn_count, 1)
        self.assertEqual(rt1.controller.get_review(r2)["status"], "queued")
        rt1.close()

        # 2. Non-timeout exception inside communicate() AFTER Popen succeeded -> spawn_count=1 and delivery_unknown=True!
        def fake_popen_comm_err(cmd, **kwargs):
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                raise_communicate_exc=RuntimeError("broken pipe after spawn"),
            )

        adapter2 = CodexAdapter(popen_factory=fake_popen_comm_err, executable_finder=lambda: "fake-codex.exe")
        outcome = adapter2.run_auto_review(
            request_id="req-comm-err",
            room_id="room-b",
            room_name="案件B",
            goal="g",
            constraints=[],
            board_items=[],
            snapshot_text="q",
            lead_answer="a",
            context_revision=1,
            board_revision=0,
            is_simulated=False,
        )
        self.assertEqual(outcome["spawn_count"], 1)
        self.assertTrue(outcome["delivery_unknown"])

        # 3. Direct Codex locally killed after spawn -> delivery_unknown lane held.
        rt2 = self._make_runtime(
            codex_adapter=CodexAdapter(popen_factory=fake_popen_comm_err, executable_finder=lambda: "fake-codex.exe"),
            start_workers=False,
        )
        d_dir = rt2.controller.commit_and_dispatch("room-b", "codex", "直接通信例外", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d_dir)
        self.assertTrue(rt2.process_one_direct_codex_step())
        self.assertEqual(rt2.controller.get_dispatch(d_dir["dispatch_id"])["status"], "delivery_unknown")
        self.assertTrue(rt2.controller.has_delivery_unknown("room-b", "codex"))

    def test_round2_p1_8_failed_result_save_retries_commit_without_respawn_and_unblocks_room_b(self) -> None:
        """Round2 P1-8: Transient write failure during record_review_result retries persistence WITHOUT re-spawning Codex and unblocks room-b."""
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        review_ids: list[str] = []
        for rid in ("room-a", "room-b"):
            job = rt.controller.commit_and_dispatch(rid, "neon", f"{rid} 入力", is_simulated=False)["dispatch"]
            rev = rt.controller.post_lead_response(rid, job["dispatch_id"], f"{rid} 回答", is_simulated=False)["auto_review_request"]
            review_ids.append(rev["request_id"])

        store = rt.controller._store
        real_write = store._write
        failed_once: list[str] = []

        def fail_once_on_result_save(state):
            rev_a = state["reviews"][review_ids[0]]
            if not failed_once and rev_a.get("status") == "reviewed_no_objection":
                failed_once.append("failed_result_save")
                raise OSError("synthetic result save failure")
            return real_write(state)

        with patch.object(store, "_write", side_effect=fail_once_on_result_save):
            with self.assertRaisesRegex(OSError, "synthetic result save failure"):
                rt.process_one_review_step()

        self.assertEqual(len(failed_once), 1)
        self.assertEqual(spawn_count, 1)
        self.assertEqual(rt.controller.get_review(review_ids[0])["status"], "reviewing")

        # After disk recovers: step 1 flushes room-a's saved outcome (0 extra spawns, 0 extra budget); step 2 runs room-b!
        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(spawn_count, 1)
        self.assertEqual(rt.controller.get_review(review_ids[0])["status"], "reviewed_no_objection")
        self.assertEqual(rt.controller.get_room_state("room-a")["room"]["room_budget_usage"]["total_auto_calls"], 1)

        self.assertTrue(rt.process_one_review_step())
        self.assertEqual(spawn_count, 2)
        self.assertEqual(rt.controller.get_review(review_ids[1])["status"], "reviewed_no_objection")
        self.assertEqual(rt.controller.get_room_state("room-b")["room"]["room_budget_usage"]["total_auto_calls"], 1)

    def test_round2_p2_2_direct_codex_recovers_after_ui_hold_resume(self) -> None:
        """Round2 P2-2: A direct Codex dispatch queued before ui_disconnected_hold MUST execute cleanly after Owner resumes."""
        rt = self._make_runtime(start_workers=False, ui_lease_sec=5.0)
        d1 = rt.controller.commit_and_dispatch("room-a", "codex", "直接質問", is_simulated=True)["dispatch"]
        rt.register_session_dispatch(d1)

        rt.controller.hold_for_ui_disconnect("room-a", reason="ui_heartbeat_expired")
        # While held, worker returns False and does NOT poison _claimed_direct_codex.
        self.assertFalse(rt.process_one_direct_codex_step())
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "queued")

        rt.touch_ui_heartbeat()
        rt.controller.resume_room("room-a", actor="owner")
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

        # After resume, direct Codex executes and completes!
        self.assertTrue(rt.process_one_direct_codex_step())
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "completed")

    def test_round2_p2_3_bridge_quota_failure_uses_shared_stop_commit_gate(self) -> None:
        """Round2 P2-3: /api/bridge/dispatch/<id>/failed with is_quota_error=True serializes via ProcessRegistry and kills running Codex."""
        started_evt = threading.Event()
        release_evt = threading.Event()
        spawned: list[_FakePopen] = []

        def fake_popen(cmd, **kwargs):
            p = _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                on_start=started_evt,
                release_event=release_evt,
                output_payload=_valid_review_json(),
            )
            spawned.append(p)
            return p

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        # Start an in-flight Codex review on room-a AND have a live NEON dispatch + pending join.
        d_prev = rt.controller.commit_and_dispatch("room-a", "neon", "前ターン", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.post_lead_response("room-a", d_prev, "前回答", is_simulated=False)
        worker_th = threading.Thread(target=rt.process_one_review_step)
        worker_th.start()
        self.assertTrue(started_evt.wait(timeout=3.0))

        d_neon = rt.controller.commit_and_dispatch("room-a", "neon", "枠切れになる依頼", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_dispatching(d_neon)

        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        code, body = self._http_call(
            base_url,
            "POST",
            f"/api/bridge/dispatch/{d_neon}/failed",
            {"error": "429 quota exceeded", "is_quota_error": True},
        )
        self.assertEqual(code, 200)
        worker_th.join(timeout=5.0)
        self.assertTrue(spawned[0].terminated_called)
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["quota_halted"])

    def test_round2_p2_4_shutdown_closes_spawn_gate_and_main_returns_nonzero_if_worker_stuck(self) -> None:
        """Round2 P2-4: After runtime shutdown starts, pre-spawn attempts are rejected (0 spawns), and server main() returns 1 if workers fail to stop."""
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "終了直前", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "回答", is_simulated=False)["auto_review_request"]["request_id"]
        rt.controller.claim_and_reserve_next_review(reviewer_id="codex")

        # Begin shutdown (closes ProcessRegistry spawn gate).
        rt.stop_workers()
        outcome = adapter.run_auto_review(
            request_id=r1,
            room_id="room-a",
            room_name="案件A",
            goal="g",
            constraints=[],
            board_items=[],
            snapshot_text="q",
            lead_answer="a",
            context_revision=1,
            board_revision=0,
            is_simulated=False,
        )
        self.assertEqual(spawn_count, 0)
        self.assertTrue(outcome["aborted_by_stop"])
        self.assertEqual(outcome["abort_reason"], "runtime_shutting_down")

        # Verify server main() propagates stop_workers() == False into exit code 1.
        class _DummyServer:
            def __init__(self, *args, **kwargs):
                pass
            def serve_forever(self):
                raise KeyboardInterrupt()
            def server_close(self):
                pass

        class _StuckRuntime:
            owner_bootstrap_token = "dummy-boot"
            def stop_workers(self):
                return False

        with (
            patch("app.server.build_runtime_from_args", return_value=_StuckRuntime()),
            patch("app.server.ThreadingHTTPServer", _DummyServer),
        ):
            rc = server_main(["--host", "127.0.0.1", "--port", "0"])
        self.assertEqual(rc, 1)

    def test_round2_p2_6_v1_buggy_20_0_budget_reconciled_without_clobbering_explicit_config(self) -> None:
        """Round2 P2-6: Rooms stored with buggy v1 default budget (20/0) are reconciled to legacy counts (3/2), while explicit configs are preserved."""
        # Case 1: Pre-v2 store where buggy v1 wrote max_total_auto_calls=20, total_auto_calls=0 despite legacy 3/2.
        st = initial_state(3)
        room_a = st["rooms"]["room-a"]["room"]
        room_a["max_auto_reviews"] = 3
        room_a["auto_review_count"] = 2
        room_a["room_budget"] = {
            "max_auto_steps_per_turn": 4,
            "max_total_auto_calls": 20,
            "max_high_effort_per_turn": 2,
        }
        room_a["room_budget_usage"] = {
            "auto_steps_used": 0,
            "total_auto_calls": 0,
            "high_effort_used": 0,
        }
        migrated = ensure_state_defaults(st)["rooms"]["room-a"]["room"]
        self.assertEqual(migrated["room_budget"]["max_total_auto_calls"], 3)
        self.assertEqual(migrated["room_budget_usage"]["total_auto_calls"], 2)
        self.assertEqual(migrated["room_budget"]["budget_migration_version"], 2)
        self.assertEqual(migrated["room_budget"].get("budget_migration_note"), "reconciled_from_legacy_counts")

        # Case 2: Explicitly configured budget via configure_room_budget is NOT overwritten on reload.
        rt = self._make_runtime(start_workers=False)
        rt.controller.configure_room_budget("room-b", max_total_auto_calls=20)
        raw = json.loads(self.store_path.read_text(encoding="utf-8"))
        raw["rooms"]["room-b"]["room"]["max_auto_reviews"] = 3
        raw["rooms"]["room-b"]["room"]["auto_review_count"] = 2
        reloaded = ensure_state_defaults(raw)["rooms"]["room-b"]["room"]
        self.assertTrue(reloaded["room_budget"]["explicitly_configured"])
        self.assertEqual(reloaded["room_budget"]["max_total_auto_calls"], 20)

    # ------------------------------------------------------------------
    # Stage A Round 4 Regressions (Group A Hard-Lock Bugs, Single-Store & Inner Variable Valve, P2-1..P2-6)
    # ------------------------------------------------------------------

    def test_round4_p1_1_bootstrap_token_popped_from_env_and_stripped_from_subprocesses(self) -> None:
        """Round4 P1-1: Server pops COCKPIT_OWNER_BOOTSTRAP_TOKEN from os.environ on startup, never leaks it to child processes, and launcher mints fresh per run."""
        prev_val = os.environ.get("COCKPIT_OWNER_BOOTSTRAP_TOKEN")
        try:
            os.environ["COCKPIT_OWNER_BOOTSTRAP_TOKEN"] = "boot-secret-r4-initial"
            rt = CockpitRuntime(
                store_path=self.store_path,
                bridge_state_path=self.bridge_path,
                start_workers=False,
                ui_lease_sec=None,
            )
            self.addCleanup(rt.close)
            self.assertEqual(rt.owner_bootstrap_token, "boot-secret-r4-initial")
            # Must already be removed from process env so children and restarts never inherit/reuse it!
            self.assertNotIn("COCKPIT_OWNER_BOOTSTRAP_TOKEN", os.environ)

            # Even if re-set in os.environ, BOTH Codex and Sidecar subprocesses strip it explicitly.
            os.environ["COCKPIT_OWNER_BOOTSTRAP_TOKEN"] = "boot-secret-r4-reinjected"
            captured_codex_envs: list[dict[str, str]] = []

            def fake_popen(cmd, **kwargs):
                captured_codex_envs.append(dict(kwargs.get("env") or {}))
                return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

            adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
            adapter.run_auto_review(
                request_id="req-boot-strip",
                room_id="room-a",
                room_name="案件A",
                goal="g",
                constraints=[],
                board_items=[],
                snapshot_text="q",
                lead_answer="a",
                context_revision=1,
                board_revision=0,
                is_simulated=False,
            )
            self.assertEqual(len(captured_codex_envs), 1)
            self.assertNotIn("COCKPIT_OWNER_BOOTSTRAP_TOKEN", captured_codex_envs[0])

            captured_sidecar_envs: list[dict[str, str]] = []

            def fake_subproc_run(cmd, **kwargs):
                captured_sidecar_envs.append(dict(kwargs.get("env") or {}))
                return subprocess.CompletedProcess(cmd, 0, stdout='{"conversationId":"ok"}', stderr="")

            with (
                patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["fake-agentapi.exe"]),
                patch.object(neon_bridge.subprocess, "run", side_effect=fake_subproc_run),
            ):
                neon_bridge._run_agentapi(["new-conversation", "--model", "m"], timeout=5)
            self.assertEqual(len(captured_sidecar_envs), 1)
            self.assertNotIn("COCKPIT_OWNER_BOOTSTRAP_TOKEN", captured_sidecar_envs[0])

            # Verify run_cockpit.ps1 always mints fresh token, clears env in finally, and checks port/health before opening browser.
            ps1_text = (Path(__file__).resolve().parents[1] / "run_cockpit.ps1").read_text(encoding="utf-8")
            self.assertNotIn("if (-not $env:COCKPIT_OWNER_BOOTSTRAP_TOKEN)", ps1_text)
            self.assertIn("Remove-Item Env:COCKPIT_OWNER_BOOTSTRAP_TOKEN", ps1_text)
            self.assertIn("/api/health", ps1_text)
        finally:
            if prev_val is None:
                os.environ.pop("COCKPIT_OWNER_BOOTSTRAP_TOKEN", None)
            else:
                os.environ["COCKPIT_OWNER_BOOTSTRAP_TOKEN"] = prev_val

    def test_round4_p1_3_single_store_session_origin_context_rev_and_missing_gen_rejected(self) -> None:
        """Round4 P1-3: Legacy bridge_state (even with old session_meta) is treated as unverified/retired on single-store migration, and /api/bridge/room-session requires generation + matching current dispatch revision/attempt."""
        # 1. Pre-Round4 bridge_state carrying self-declared 'healthy' session_meta MUST NOT bypass single-store verification.
        self._write_valid_bridge_state(
            neon_conversations={"room-a": "11111111-1111-1111-1111-111111111111"},
            codex_threads={"room-a": "thread-legacy-meta-a"},
        )
        rt = self._make_runtime(start_workers=False)
        self.assertIsNone(rt.get_active_neon_conversation("room-a"))
        self.assertIsNone(rt.get_active_codex_thread("room-a"))
        self.assertFalse(rt.controller.get_external_session_meta("room-a", "neon")["origin_verified"])
        self.assertFalse(rt.controller.get_external_session_meta("room-a", "codex")["origin_verified"])

        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "r1 依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d1)
        task1 = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task1)

        # 2. Missing session_generation from legacy Sidecar MUST be rejected (HTTP 409).
        code_nogen, body_nogen = self._http_call(
            base_url,
            "POST",
            "/api/bridge/room-session",
            {
                "room_id": "room-a",
                "conversation_id": "22222222-2222-2222-2222-222222222222",
                "room_epoch": 0,
                "dispatch_id": d1["dispatch_id"],
                "context_revision": d1["context_revision"],
                "attempt_id": task1["attempt_id"],
            },
        )
        self.assertEqual(code_nogen, 409)
        self.assertEqual(body_nogen.get("reason"), "missing_session_generation")

        # 3. Mismatched attempt_id MUST be rejected (HTTP 409).
        code_att, body_att = self._http_call(
            base_url,
            "POST",
            "/api/bridge/room-session",
            {
                "room_id": "room-a",
                "conversation_id": "22222222-2222-2222-2222-222222222222",
                "room_epoch": 0,
                "session_generation": 0,
                "dispatch_id": d1["dispatch_id"],
                "context_revision": d1["context_revision"],
                "attempt_id": "wrong-attempt-id",
            },
        )
        self.assertEqual(code_att, 409)
        self.assertEqual(body_att.get("reason"), "dispatch_attempt_mismatch")

        # 4. Advance context_revision r1 -> r2 while d1 is still returning a conversation_id -> rejected as stale!
        d2 = rt.controller.commit_and_dispatch("room-a", "neon", "r2 新依頼", is_simulated=False)["dispatch"]
        code_stale, body_stale = self._http_call(
            base_url,
            "POST",
            "/api/bridge/room-session",
            {
                "room_id": "room-a",
                "conversation_id": "22222222-2222-2222-2222-222222222222",
                "room_epoch": 0,
                "session_generation": 0,
                "dispatch_id": d1["dispatch_id"],
                "context_revision": d1["context_revision"],
                "attempt_id": task1["attempt_id"],
            },
        )
        self.assertEqual(code_stale, 409)
        self.assertEqual(body_stale.get("reason"), "stale_context_revision")
        self.assertIsNone(rt.get_active_neon_conversation("room-a"))

        # 5. Current dispatch (r2) with matching epoch, generation, context_revision, attempt_id succeeds and persists in single store.
        rt.controller.mark_dispatch_failed(d1["dispatch_id"], "cancelled_before_d2", delivery_unknown=False)
        rt.register_session_dispatch(d2)
        task2 = rt.claim_next_for_sidecar()["dispatch"]
        self.assertIsNotNone(task2)
        code_ok, body_ok = self._http_call(
            base_url,
            "POST",
            "/api/bridge/room-session",
            {
                "room_id": "room-a",
                "conversation_id": "33333333-3333-3333-3333-333333333333",
                "room_epoch": task2["room_epoch"],
                "session_generation": task2["session_generation"],
                "dispatch_id": d2["dispatch_id"],
                "context_revision": d2["context_revision"],
                "attempt_id": task2["attempt_id"],
            },
        )
        self.assertEqual(code_ok, 200)
        self.assertTrue(body_ok["ok"])
        self.assertEqual(rt.get_active_neon_conversation("room-a"), "33333333-3333-3333-3333-333333333333")

    def test_round4_p1_4_atomic_review_commit_and_concurrent_direct_codex_generation_race(self) -> None:
        """Round4 P1-4: If concurrent direct Codex advances session_generation via delivery_unknown, an earlier review completing atomically blocks stale thread registration inside the single store."""
        rt = self._make_runtime(start_workers=False)
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "r1 依頼", is_simulated=False)["dispatch"]["dispatch_id"]
        r1 = rt.controller.post_lead_response("room-a", d1, "r1 回答", is_simulated=False)["auto_review_request"]["request_id"]
        claimed = rt.controller.claim_and_reserve_next_review(reviewer_id="codex")
        self.assertEqual(claimed["review"]["request_id"], r1)
        started_gen = rt.controller.get_session_generation("room-a", "codex")
        self.assertEqual(started_gen, 0)

        # Concurrent direct Codex experiences delivery_unknown -> advances codex session_generation 0 -> 1.
        d_dir = rt.controller.commit_and_dispatch("room-a", "codex", "並行直接依頼", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d_dir, "direct codex timeout", delivery_unknown=True)
        rt.controller.resolve_delivery_unknown("room-a", "codex", actor="owner")
        self.assertEqual(rt.controller.get_session_generation("room-a", "codex"), 1)

        # Earlier review completes and tries to record candidate_thread_id from started_gen=0.
        # Even if accepted_into_current_view were checked on same rev, started_session_generation != current_gen blocks thread registration atomically!
        rt.controller.record_review_result(
            request_id=r1,
            status="reviewed_no_objection",
            summary="完了",
            rationale="ok",
            candidate_thread_id="thread-from-gen0",
            started_session_generation=started_gen,
        )
        self.assertIsNone(rt.get_active_codex_thread("room-a"))
        rt.close()

        # Reopen store after restart: single store preserves the exact consistent state with zero split-brain!
        rt2 = self._make_runtime(start_workers=False)
        self.assertIsNone(rt2.get_active_codex_thread("room-a"))
        self.assertEqual(rt2.controller.get_session_generation("room-a", "codex"), 1)

    def test_round4_p1_6_neon_join_persistent_attempt_delivery_unknown_and_dispatch_mutual_exclusion(self) -> None:
        """Round4 P1-6: NEON join persists dispatching attempt, mutually excludes normal NEON dispatches on same room, holds delivery_unknown on ambiguous failure/timeout/restart, and separates spawn_failed."""
        rt = self._make_runtime(start_workers=False, dispatch_ack_timeout_sec=30.0)

        # 1. Claimed join enters persistent `dispatching` and blocks normal NEON dispatch on room-a (while room-b proceeds).
        j1 = rt.request_join_neon(room_id="room-a", room_name="案件A")
        self.assertTrue(j1["ok"])
        work_j1 = rt.claim_next_for_sidecar()
        self.assertIsNotNone(work_j1["join_request"])
        self.assertEqual(rt.controller.get_join_request(j1["join_request_id"])["status"], "dispatching")

        d_a = rt.controller.commit_and_dispatch("room-a", "neon", "参加中A依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_a)
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "他室B依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d_b)
        work_b = rt.claim_next_for_sidecar()
        self.assertIsNone(work_b["join_request"])
        self.assertEqual(work_b["dispatch"]["dispatch_id"], d_b["dispatch_id"])
        self.assertEqual(rt.controller.get_dispatch(d_a["dispatch_id"])["status"], "queued")

        # 2. Sidecar handle_join_request: FileNotFoundError -> spawn_failed (NOT delivery_unknown, no lane hold).
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["missing-agentapi.exe"]),
            patch.object(neon_bridge.subprocess, "run", side_effect=FileNotFoundError("not found")),
        ):
            neon_bridge.handle_join_request(work_j1["join_request"])

        self.assertEqual(rt.controller.get_join_request(j1["join_request_id"])["status"], "failed")
        self.assertFalse(rt.controller.has_delivery_unknown("room-a", "neon"))

        # 3. Sidecar handle_join_request: rc!=0 (or missing conversationId) -> delivery_unknown lane hold!
        j2 = rt.request_join_neon(room_id="room-a", room_name="案件A")
        work_j2 = rt.claim_next_for_sidecar()["join_request"]
        self.assertEqual(work_j2["join_request_id"], j2["join_request_id"])
        with (
            patch.object(neon_bridge, "SERVER_URL", f"http://127.0.0.1:{port}"),
            patch.object(neon_bridge, "REPO_ROOT", self.tmp_dir),
            patch.object(neon_bridge, "_resolve_agentapi_cmd", return_value=["fake-agentapi.exe"]),
            patch.object(
                neon_bridge.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(["fake-agentapi.exe"], 1, stdout="", stderr="rpc timeout"),
            ),
        ):
            neon_bridge.handle_join_request(work_j2)

        self.assertEqual(rt.controller.get_join_request(j2["join_request_id"])["status"], "delivery_unknown")
        self.assertTrue(rt.controller.has_delivery_unknown("room-a", "neon"))
        # Another join request on held room-a MUST NOT be handed out until Owner resolves delivery_unknown!
        j3_blocked = rt.request_join_neon(room_id="room-a", room_name="案件A")
        self.assertFalse(j3_blocked["ok"])
        self.assertEqual(j3_blocked["reason"], "delivery_unknown_lane")

        # 4. Resolve -> reverse direction mutual exclusion: normal NEON dispatching blocks join creation/claim!
        rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        work_d_a = rt.claim_next_for_sidecar()["dispatch"]
        self.assertEqual(work_d_a["dispatch_id"], d_a["dispatch_id"])
        j4_blocked = rt.request_join_neon(room_id="room-a", room_name="案件A")
        self.assertFalse(j4_blocked["ok"])
        self.assertEqual(j4_blocked["reason"], "unconfirmed_neon_dispatch_in_flight")

        # Complete d_a -> create & claim j4 -> simulate crash/restart while j4 is `dispatching` -> startup quarantine holds neon lane!
        rt.controller.post_lead_response("room-a", d_a["dispatch_id"], "完了", is_simulated=False)
        j4 = rt.request_join_neon(room_id="room-a", room_name="案件A")
        self.assertTrue(j4["ok"])
        work_j4 = rt.claim_next_for_sidecar()["join_request"]
        self.assertEqual(work_j4["join_request_id"], j4["join_request_id"])
        rt.close()

        rt_after = self._make_runtime(start_workers=False)
        j4_after = rt_after.controller.get_join_request(j4["join_request_id"])
        self.assertEqual(j4_after["status"], "quarantined_after_restart")
        self.assertTrue(j4_after["had_delivery_unknown"])
        self.assertTrue(rt_after.controller.has_delivery_unknown("room-a", "neon"))

    def test_round4_p1_7_duplicate_quota_failure_does_not_rehalt_resumed_room(self) -> None:
        """Round4 P1-7 (Astra queue_order.log): Duplicate quota failure for an already-settled dispatch MUST NOT re-halt a resumed room or cancel newer dispatches."""
        rt = self._make_runtime(start_workers=False)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "1回目依頼", is_simulated=False)["dispatch"]
        rt.controller.mark_dispatch_dispatching(d1["dispatch_id"])

        # 1st quota failure halts room-a (epoch 0 -> 1).
        code1, _ = self._http_call(
            base_url,
            "POST",
            f"/api/bridge/dispatch/{d1['dispatch_id']}/failed",
            {"error": "429 quota exceeded", "is_quota_error": True},
        )
        self.assertEqual(code1, 200)
        r_after_1 = rt.controller.get_room_state("room-a")["room"]
        self.assertTrue(r_after_1["quota_halted"])
        self.assertEqual(r_after_1["room_epoch"], 1)

        # Owner resumes room-a and queues a brand new dispatch d2 on epoch 1.
        rt.controller.resume_room("room-a", actor="owner")
        d2 = rt.controller.commit_and_dispatch("room-a", "neon", "再開後の新依頼", is_simulated=False)["dispatch"]
        self.assertEqual(rt.controller.get_dispatch(d2["dispatch_id"])["status"], "queued")

        # Duplicate 2nd quota failure for already-terminal d1 arrives -> MUST be ignored as audit-only!
        code2, _ = self._http_call(
            base_url,
            "POST",
            f"/api/bridge/dispatch/{d1['dispatch_id']}/failed",
            {"error": "429 quota exceeded (duplicate)", "is_quota_error": True},
        )
        self.assertEqual(code2, 200)
        r_after_2 = rt.controller.get_room_state("room-a")["room"]
        self.assertFalse(r_after_2["quota_halted"])
        self.assertFalse(r_after_2["stopped"])
        self.assertEqual(r_after_2["room_epoch"], 1)
        self.assertEqual(rt.controller.get_dispatch(d2["dispatch_id"])["status"], "queued")
        events = [e["event_type"] for e in rt.controller.get_room_state("room-a")["audit_events"]]
        self.assertIn("stale_or_duplicate_failure_ignored", events)

    def test_round4_p1_8_ui_reconnect_after_gap_triggers_hold_before_updating_clock(self) -> None:
        """Round4 P1-8 (Astra additional.log): Reconnecting after a lease gap (t=10 -> t=1000 without prior worker check) MUST trigger persistent ui_disconnected_hold BEFORE overwriting the UI clock."""
        rt = self._make_runtime(start_workers=False, ui_lease_sec=30.0)
        rt.touch_ui_heartbeat(now_mono=10.0)
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

        # No check_ui_connection_health() ran during the 990s gap; regular Owner UI reconnects at t=1000.0!
        rt.touch_ui_heartbeat(now_mono=1000.0)
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])
        self.assertTrue(rt.controller.get_room_state("room-b")["room"]["ui_disconnected_hold"])

        # Subsequent check at t=1001.0 still keeps hold active until explicit Owner resume.
        rt.check_ui_connection_health(now_mono=1001.0)
        self.assertTrue(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

        rt.controller.resume_room("room-a", actor="owner")
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["ui_disconnected_hold"])

    def test_round4_p1_9_stale_direct_codex_isolated_without_blocking_current_or_other_room(self) -> None:
        """Round4 P1-9 (Astra queue_order.log): Superseded stale queued direct Codex dispatch is isolated to stale_isolated and NEVER blocks current room-a or room-b dispatches."""
        rt = self._make_runtime(start_workers=False)
        d_a_old = rt.controller.commit_and_dispatch("room-a", "codex", "A旧版", is_simulated=True)["dispatch"]
        rt.register_session_dispatch(d_a_old)
        d_a_cur = rt.controller.commit_and_dispatch("room-a", "codex", "A現行版", is_simulated=True)["dispatch"]
        rt.register_session_dispatch(d_a_cur)
        d_b_cur = rt.controller.commit_and_dispatch("room-b", "codex", "B現行版", is_simulated=True)["dispatch"]
        rt.register_session_dispatch(d_b_cur)

        # Superseded d_a_old is already isolated when d_a_cur committed (and claim also isolates any pre-existing stale queued item).
        self.assertEqual(rt.controller.get_dispatch(d_a_old["dispatch_id"])["status"], "cancelled")
        self.assertEqual(rt.controller.get_dispatch(d_a_old["dispatch_id"])["execution_state"], "stale_isolated")

        # Also synthesize a pre-existing stale queued item directly in store to verify claim_next_direct_dispatch handles it too!
        raw = json.loads(self.store_path.read_text(encoding="utf-8"))
        raw["dispatches"][d_a_old["dispatch_id"]]["status"] = "queued"
        raw["dispatches"][d_a_old["dispatch_id"]]["cancel_tombstone"] = False
        self.store_path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")

        self.assertTrue(rt.process_one_direct_codex_step())
        self.assertTrue(rt.process_one_direct_codex_step())
        self.assertFalse(rt.process_one_direct_codex_step())

        self.assertEqual(rt.controller.get_dispatch(d_a_old["dispatch_id"])["status"], "cancelled")
        self.assertEqual(rt.controller.get_dispatch(d_a_old["dispatch_id"])["execution_state"], "stale_isolated")
        self.assertEqual(rt.controller.get_dispatch(d_a_cur["dispatch_id"])["status"], "completed")
        self.assertEqual(rt.controller.get_dispatch(d_b_cur["dispatch_id"])["status"], "completed")

    def test_round4_p1_10_optional_snapshot_or_bridge_write_failure_never_blocks_other_room(self) -> None:
        """Round4 P1-10 (Astra commit_tail.log): Optional snapshot/bridge write failures after single-store review commit NEVER block room-b or cause re-spawns."""
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(
                cmd=cmd,
                env=kwargs["env"],
                thread_id=f"thread-ok-{spawn_count}",
                output_payload=_valid_review_json(),
            )

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt = self._make_runtime(codex_adapter=adapter, start_workers=False)

        d_a = rt.controller.commit_and_dispatch("room-a", "neon", "A依頼", is_simulated=False)["dispatch"]["dispatch_id"]
        r_a = rt.controller.post_lead_response("room-a", d_a, "A回答", is_simulated=False)["auto_review_request"]["request_id"]
        d_b = rt.controller.commit_and_dispatch("room-b", "neon", "B依頼", is_simulated=True)["dispatch"]["dispatch_id"]
        r_b = rt.controller.post_lead_response("room-b", d_b, "B模擬回答", is_simulated=True)["auto_review_request"]["request_id"]

        with (
            patch("app.server._write_once_snapshot", side_effect=OSError("snapshot disk full")),
            patch.object(rt, "_save_bridge_meta", side_effect=OSError("bridge meta read-only")),
        ):
            self.assertTrue(rt.process_one_review_step())
            # Room-a result AND Codex thread ID are ALREADY atomically committed in cockpit_state.json!
            self.assertEqual(rt.controller.get_review(r_a)["status"], "reviewed_no_objection")
            self.assertEqual(rt.get_active_codex_thread("room-a"), "thread-ok-1")
            self.assertEqual(spawn_count, 1)

            # Room-b progresses immediately on the very next step even while snapshot/bridge writes are still failing!
            self.assertTrue(rt.process_one_review_step())
            self.assertEqual(rt.controller.get_review(r_b)["status"], "reviewed_no_objection")
            self.assertEqual(spawn_count, 1)

    def test_round4_p2_1_direct_codex_write_failure_recovery_and_pre_spawn_cancel_settled(self) -> None:
        """Round4 P2-1 (Astra additional.log): Transient write failure on direct Codex claim recovers cleanly, and pre-spawn gate denial settles status to stopped_before_start."""
        rt = self._make_runtime(start_workers=False)
        d1 = rt.controller.commit_and_dispatch("room-a", "codex", "書込障害回復", is_simulated=True)["dispatch"]
        rt.register_session_dispatch(d1)

        # 1. Inject 1 transient OSError during claim_next_direct_dispatch -> job stays queued and recovers on next step!
        orig_replace = os.replace
        fail_once = {"done": False}

        def flaky_replace(src, dst):
            if not fail_once["done"] and Path(dst).resolve() == self.store_path.resolve():
                fail_once["done"] = True
                raise OSError("transient disk error during direct claim")
            return orig_replace(src, dst)

        with patch("core.store.os.replace", side_effect=flaky_replace):
            with self.assertRaises(OSError):
                rt.process_one_direct_codex_step()
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "queued")

        self.assertTrue(rt.process_one_direct_codex_step())
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "completed")

        # 2. Final pre-spawn gate denial (aborted_by_stop=True, delivery_unknown=False) settles dispatching -> stopped_before_start!
        spawn_count = 0

        def fake_popen(cmd, **kwargs):
            nonlocal spawn_count
            spawn_count += 1
            return _FakePopen(cmd=cmd, env=kwargs["env"], output_payload=_valid_review_json())

        adapter = CodexAdapter(popen_factory=fake_popen, executable_finder=lambda: "fake-codex.exe")
        rt2_dir = self.tmp_dir / "rt2"
        rt2_dir.mkdir(exist_ok=True)
        rt2 = CockpitRuntime(
            store_path=rt2_dir / "store.json",
            bridge_state_path=rt2_dir / "bridge.json",
            codex_adapter=adapter,
            start_workers=False,
            ui_lease_sec=None,
        )
        self.addCleanup(rt2.close)
        d2 = rt2.controller.commit_and_dispatch("room-a", "codex", "起動前ゲート拒否", is_simulated=False)["dispatch"]
        rt2.register_session_dispatch(d2)
        with patch.object(rt2.controller, "can_execute_dispatch", return_value=False):
            self.assertTrue(rt2.process_one_direct_codex_step())
        self.assertEqual(spawn_count, 0)
        settled = rt2.controller.get_dispatch(d2["dispatch_id"])
        self.assertEqual(settled["status"], "stopped_before_start")
        self.assertFalse(rt2.controller.has_delivery_unknown("room-a", "codex"))

    def test_round4_p2_2_sidecar_explicit_launch_denial_settles_dispatching_without_false_unknown(self) -> None:
        """Round4 P2-2: Explicit server launch denial settles `dispatching` (re-queues on UI hold, cancels on stale/stop) so ACK reaper NEVER creates false delivery_unknown."""
        rt = self._make_runtime(start_workers=False, dispatch_ack_timeout_sec=30.0)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        # Case 1: UI hold arrives after Sidecar claims dispatch -> authorize-launch returns 409 AND rolls dispatch back to `queued`.
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "UI保留前の依頼", is_simulated=False)["dispatch"]
        rt.register_session_dispatch(d1)
        task1 = rt.claim_next_for_sidecar()["dispatch"]
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "dispatching")

        rt.controller.hold_for_ui_disconnect("room-a", reason="ui_heartbeat_expired")
        code1, body1 = self._http_call(
            base_url,
            "POST",
            f"/api/bridge/dispatch/{d1['dispatch_id']}/authorize-launch",
            {"room_epoch": task1["room_epoch"], "session_generation": task1["session_generation"]},
        )
        self.assertEqual(code1, 409)
        self.assertEqual(body1.get("reason"), "ui_disconnected_hold")
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "queued")

        # Time passes past ACK timeout -> MUST NOT falsely become delivery_unknown!
        future_utc = (datetime.now(timezone.utc) + timedelta(seconds=120)).isoformat()
        rt.reap_stale_dispatches(now_utc=future_utc)
        self.assertFalse(rt.controller.has_delivery_unknown("room-a", "neon"))
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "queued")

        # Case 2: Stale revision arrives after Sidecar claims -> authorize-launch returns 409 AND terminates to `cancelled/stale_isolated`.
        rt.controller.resume_room("room-a", actor="owner")
        task1_again = rt.claim_next_for_sidecar()["dispatch"]
        self.assertEqual(task1_again["dispatch_id"], d1["dispatch_id"])
        rt.controller.commit_and_dispatch("room-a", "neon", "新版で置き換え", is_simulated=False)
        code2, body2 = self._http_call(
            base_url,
            "POST",
            f"/api/bridge/dispatch/{d1['dispatch_id']}/authorize-launch",
            {"room_epoch": task1_again["room_epoch"], "session_generation": task1_again["session_generation"]},
        )
        self.assertEqual(code2, 409)
        self.assertEqual(rt.controller.get_dispatch(d1["dispatch_id"])["status"], "cancelled")
        rt.reap_stale_dispatches(now_utc=future_utc)
        self.assertFalse(rt.controller.has_delivery_unknown("room-a", "neon"))

    def test_round4_p2_3_shutdown_waits_for_inflight_http_and_rejects_new_requests(self) -> None:
        """Round4 P2-3: stop_workers() waits for BOTH workers and in-flight HTTP handlers before releasing store lock, and rejects new HTTP requests with 503."""
        rt = self._make_runtime(start_workers=False)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        # Simulate an in-flight HTTP handler holding an active slot.
        self.assertTrue(rt.begin_http_request())
        try:
            # Shutdown starts while HTTP handler is still running -> returns False and KEEPS store lock!
            self.assertFalse(rt.stop_workers(timeout=0.25))
            with self.assertRaises(SingleInstanceLockError):
                CockpitRuntime(
                    store_path=self.store_path,
                    bridge_state_path=self.bridge_path,
                    start_workers=False,
                )
            # New HTTP requests after shutdown started are rejected with 503 server_shutting_down!
            code_503, body_503 = self._http_call(base_url, "GET", "/api/state")
            self.assertEqual(code_503, 503)
            self.assertEqual(body_503.get("reason") or body_503.get("error"), "server_shutting_down")
        finally:
            rt.end_http_request()

        # Once the in-flight HTTP handler completes, stop_workers() succeeds and releases the store lock cleanly!
        self.assertTrue(rt.stop_workers(timeout=1.0))
        rt_reopened = CockpitRuntime(
            store_path=self.store_path,
            bridge_state_path=self.bridge_path,
            start_workers=False,
            ui_lease_sec=None,
        )
        self.addCleanup(rt_reopened.close)

    def test_round4_p2_6_legacy_budget_never_auto_expands_lower_cap(self) -> None:
        """Round4 P2-6: Unverified legacy budget migration NEVER expands a lower current cap and flags ambiguous default-20 stores for verification."""
        # Case A: legacy max_auto_reviews=30 > current max_total_auto_calls=10 -> MUST NOT expand 10 to 30!
        st_a = initial_state(3)
        ra = st_a["rooms"]["room-a"]["room"]
        ra["max_auto_reviews"] = 30
        ra["auto_review_count"] = 2
        ra["room_budget"] = {"max_auto_steps_per_turn": 4, "max_total_auto_calls": 10, "max_high_effort_per_turn": 2}
        ra["room_budget_usage"] = {"auto_steps_used": 0, "total_auto_calls": 0, "high_effort_used": 0}
        mig_a = ensure_state_defaults(st_a)["rooms"]["room-a"]["room"]
        self.assertEqual(mig_a["room_budget"]["max_total_auto_calls"], 10)
        self.assertEqual(mig_a["room_budget_usage"]["total_auto_calls"], 2)
        self.assertEqual(mig_a["room_budget"]["budget_migration_note"], "unverified_legacy_cap_not_expanded")

        # Case B: legacy max_auto_reviews=20 == current max_total_auto_calls=20 (ambiguous manual vs old default) -> preserved & flagged!
        st_b = initial_state(3)
        rb = st_b["rooms"]["room-b"]["room"]
        rb["max_auto_reviews"] = 20
        rb["auto_review_count"] = 1
        rb["room_budget"] = {"max_auto_steps_per_turn": 4, "max_total_auto_calls": 20, "max_high_effort_per_turn": 2}
        rb["room_budget_usage"] = {"auto_steps_used": 0, "total_auto_calls": 1, "high_effort_used": 0}
        mig_b = ensure_state_defaults(st_b)["rooms"]["room-b"]["room"]
        self.assertEqual(mig_b["room_budget"]["max_total_auto_calls"], 20)
        self.assertEqual(mig_b["room_budget"]["budget_migration_note"], "unverified_legacy_default_cap_preserved")

    def test_round4_inner_valve_separation_and_recallable_fragments(self) -> None:
        """Round4 Spec §3.0: ContextValve separates automatic current-view injection from recallable stale fragments while tagging delivery_unknown provenance."""
        rt = self._make_runtime(start_workers=False)

        # 1. Produce an accepted current answer (r1), a clean stale_revision late answer (r1 arriving on r2), and a delivery_unknown late answer.
        d1 = rt.controller.commit_and_dispatch("room-a", "neon", "論点1", is_simulated=False)["dispatch"]["dispatch_id"]
        d2 = rt.controller.commit_and_dispatch("room-a", "neon", "論点2", is_simulated=False)["dispatch"]["dispatch_id"]
        late_stale = rt.controller.post_lead_response("room-a", d1, "STALE_BUT_RECALLABLE_IDEA", is_simulated=False)["artifact"]
        curr_ok = rt.controller.post_lead_response("room-a", d2, "CURRENT_VIEW_ANSWER", is_simulated=False)["artifact"]

        d_du = rt.controller.commit_and_dispatch("room-a", "neon", "送達不明ジョブ", is_simulated=False)["dispatch"]["dispatch_id"]
        rt.controller.mark_dispatch_failed(d_du, "dropped", delivery_unknown=True)
        rt.controller.resolve_delivery_unknown("room-a", "neon", actor="owner")
        late_du = rt.controller.post_lead_response("room-a", d_du, "DELIVERY_UNKNOWN_LATE_TEXT", is_simulated=False)["artifact"]

        room_state = rt.controller.get_room_state("room-a")
        # ContextValve automatic selection includes ONLY accepted_into_current_view items!
        auto_turns, _auto_reviews = ContextValve.select_neon_context(room_state, room_epoch=0, is_simulated=False)
        auto_texts = [t["content"] for t in auto_turns]
        self.assertIn("CURRENT_VIEW_ANSWER", auto_texts)
        self.assertNotIn("STALE_BUT_RECALLABLE_IDEA", auto_texts)
        self.assertNotIn("DELIVERY_UNKNOWN_LATE_TEXT", auto_texts)

        # Recallable fragments preserve ALL with provenance labels so Stage B RECALL/diff can inspect without amnesia!
        rec = rt.controller.get_recallable_fragments("room-a")
        by_id = {f["fragment_id"]: f for f in rec if f["kind"] == "artifact"}
        self.assertIn(late_stale["artifact_id"], by_id)
        self.assertFalse(by_id[late_stale["artifact_id"]]["accepted_into_current_view"])
        self.assertFalse(by_id[late_stale["artifact_id"]]["from_delivery_unknown"])
        self.assertIn("stale_revision", by_id[late_stale["artifact_id"]]["isolation_reasons"])
        self.assertIn(late_du["artifact_id"], by_id)
        self.assertFalse(by_id[late_du["artifact_id"]]["accepted_into_current_view"])
        self.assertTrue(by_id[late_du["artifact_id"]]["from_delivery_unknown"])
        self.assertIn(curr_ok["artifact_id"], by_id)
        self.assertTrue(by_id[curr_ok["artifact_id"]]["accepted_into_current_view"])

    def test_round4_p2_4_verify_g0_live_preflights_owner_bootstrap_and_saves_evidence_on_failure(self) -> None:
        """Round4 P2-4: verify_g0_live.py verifies one-time --owner-bootstrap BEFORE stopping/running live steps and always writes failure evidence JSON."""
        rt = CockpitRuntime(
            store_path=self.store_path,
            bridge_state_path=self.bridge_path,
            start_workers=False,
            ui_lease_sec=None,
            owner_bootstrap_token="g0-one-time-secret",
        )
        self.addCleanup(rt.close)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(rt))
        port = server.server_address[1]
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base_url = f"http://127.0.0.1:{port}"

        # Consume the one-time bootstrap secret beforehand (simulating another Owner browser tab).
        self.assertIsNotNone(rt.consume_owner_bootstrap("g0-one-time-secret"))

        script_path = Path(__file__).resolve().parents[1] / "scripts" / "verify_g0_live.py"
        spec = importlib.util.spec_from_file_location("verify_g0_live_mod", script_path)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        ev_path = self.tmp_dir / "g0_failed_evidence.json"
        with patch.object(
            sys,
            "argv",
            [
                "verify_g0_live.py",
                "--url",
                base_url,
                "--owner-bootstrap",
                "g0-one-time-secret",
                "--evidence-out",
                str(ev_path),
            ],
        ):
            with self.assertRaises((RuntimeError, urllib.error.HTTPError)):
                mod.main()

        # Room-a was NEVER stopped or touched, and failure evidence was persisted!
        self.assertFalse(rt.controller.get_room_state("room-a")["room"]["stopped"])
        self.assertTrue(ev_path.is_file())
        ev = json.loads(ev_path.read_text(encoding="utf-8"))
        self.assertEqual(ev["status"], "failed")
        self.assertFalse(ev["owner_session_authenticated"])
        self.assertTrue(ev.get("error"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
