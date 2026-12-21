"""Deterministic tests for Spec v1.2 deliberation mechanics & Codex Round 1/2 regressions:
- P1-1: Prompt delivery of FACT/OWNER/CROSS_AUDIT context (NEON Sidecar + Codex direct/review), exact delivered
  excerpt matching, post-dispatch isolation (dispatch A), and first-delivery evaluation (dispatch B)
- P1-2: Stripping unverified AI self_stance from Codex prior snapshots & prompts (including legacy stores)
- P1-3: Strict (room_epoch, is_simulated) isolation including mode-isolated resurfacing counters on shared FACTs
- P1-4 & New P1-2: Owner-only Cookie+CSRF on /reality-inject, /signal, /silence-release; verified `owner` vs
  `local_user` attribution on routine `/send`
- P1-5: Serialized launch-gate enforcement when silence_brake races an unspawned reviewing job
- P1-6 & New P2-1: Deep-copied observer input with explicit resolved `is_simulated` scope & canonical anchor authority
- New P1-1: Zero canonical FACT/conversation truncation past 400+ events + bounded cross-room stop latency
- P2-1..P2-8 & New P2-2: Zero double-decay, post-brake retry of brake-cancelled `lead_a`, maturation-only silence hold,
  evidence-honest reflex kinds (`FACT_GROUNDED_DIVERGENT`/`FACT_GROUNDED_SIMILAR`/`FRICTION_ADDRESSED`/`AUDIT_FAILED`),
  atomic concurrent fallback audit deduplication, strict non-string HTTP 400 rejection, legacy restart & rollback.
"""

from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta
from http.cookiejar import CookieJar
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener

from app.live_adapters import CodexAdapter
from app.server import CockpitRuntime, make_handler
from core.controller import ContextValve, MeetingController
from core.deliberation import (
    BiasLensIndicator,
    DeterministicMetaObserver,
    InfoLayer,
    NonverbalStance,
    ReflexKind,
    SilencePhase,
    TimelineEventType,
    UNVERIFIED_SELF_REPORT_DISCLAIMER,
    compute_sha256,
)
from sidecar import neon_bridge


class _CustomGpuStyleObserver:
    """Simulated external small-GPU independent meta-observer supporting explicit mode & testing isolation."""

    observer_id = "external-gpu-meta-sim-v1"
    observer_kind = "external_local_gpu_hook"

    def observe(
        self,
        room_state: dict,
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict:
        room_state["room"]["name"] = "TAMPERED_NAME"
        room_state["board"]["items"].append({"title": "FORGED_BOARD_ITEM", "content": "evil"})
        base = DeterministicMetaObserver().observe(room_state, now_utc=now_utc, is_simulated=is_simulated)
        base["observer_id"] = self.observer_id
        base["observer_kind"] = self.observer_kind
        base["advisory_only"] = False
        base["handoff_anchor"] = {"adopted_anchors": [{"title": "FORGED_ANCHOR"}]}
        base["external_probe_tag"] = "gpu-hook-ok"
        return base


class _FailingMetaObserver:
    observer_id = "broken-external-observer"
    observer_kind = "external_local_gpu_hook"

    def observe(
        self,
        room_state: dict,
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict:
        raise RuntimeError("simulated GPU box timeout " + ("x" * 300))


class _NonJsonMetaObserver:
    observer_id = "nan-external-observer"
    observer_kind = "external_local_gpu_hook"

    def observe(
        self,
        room_state: dict,
        *,
        now_utc: str | None = None,
        is_simulated: bool | None = None,
    ) -> dict:
        return {"observer_id": self.observer_id, "bad_value": float("nan")}


class DeliberationCoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.store_path = Path(self._tmp.name) / "cockpit_state.json"
        self.ctrl = MeetingController(self.store_path)

    def test_four_layer_separation_verbatim_hash_and_all_three_prompt_paths(self) -> None:
        verbatim_diff = "    def check():\n        return 403  # owner_only CSRF\n"
        inj = self.ctrl.inject_reality(
            "room-a",
            title="認証差分",
            excerpt=verbatim_diff,
            artifact_kind="code_diff",
            source_ref="app/server.py#L1781",
            metadata={"lines": 2},
        )
        self.assertTrue(inj["ok"])
        fact_evt = inj["event"]
        self.assertEqual(fact_evt["layer"], InfoLayer.FACT)
        self.assertEqual(fact_evt["content"], verbatim_diff)
        self.assertEqual(fact_evt["reality_meta"]["content_sha256"], compute_sha256(verbatim_diff))

        sent = self.ctrl.commit_and_dispatch(
            "room-a", target="neon", extra_text="この403差分を確認してください", is_simulated=True
        )
        self.assertTrue(sent["ok"])
        self.assertIn(fact_evt["event_id"], sent["dispatch"]["delivered_trigger_ids"])

        lead = self.ctrl.post_lead_response(
            "room-a",
            sent["dispatch"]["dispatch_id"],
            "app/server.py#L1781 の 403 owner_only は CSRF 欠落に対する正常な外ハードロックです。",
            speaker="neon",
            is_simulated=True,
        )
        claimed = self.ctrl.claim_next_review("codex")
        self.assertIsNotNone(claimed)
        self.ctrl.record_review_result(
            claimed["request_id"],
            status="objection_raised",
            summary="OBJECTION_SYNC_MARKER 境界確認が必要",
            rationale="追加のエンドポイント確認が必要です",
            scene_snapshot={
                "context_revision": 1,
                "disposition": "objection_raised",
                "scene_context": {"phase": "narrowing", "focus": "CSRF検証", "open_questions": []},
                "self_stance": {
                    "why_silent_or_speak": "SECRET_SELF_REPORT_PROSE",
                    "private_concern": "SECRET_PRIVATE_CONCERN",
                    "trigger_hint": "SECRET_TRIGGER_HINT",
                },
                "re_evaluation": {"prior_status": "none", "diff_from_prior": "初回"},
            },
            is_simulated=True,
        )

        # P1-2: Prior snapshots & Codex review prompt strip self_stance completely
        prior = ContextValve.select_codex_prior_snapshots(
            self.ctrl.get_room_state("room-a"),
            exclude_request_id="other-req",
            room_epoch=0,
            is_simulated=True,
        )
        self.assertEqual(len(prior), 1)
        self.assertNotIn("self_stance", prior[0])
        self.assertNotIn("SECRET_SELF_REPORT_PROSE", json.dumps(prior, ensure_ascii=False))

        delib_ctx = ContextValve.build_deliberation_context(
            self.ctrl.get_room_state("room-a"), room_epoch=0, is_simulated=True
        )
        review_prompt = CodexAdapter.build_review_prompt(
            room_id="room-a",
            room_name="案件A",
            goal="検証",
            constraints=["制約1"],
            board_items=[],
            snapshot_text="確認依頼",
            lead_answer="回答",
            context_revision=2,
            board_revision=0,
            prior_snapshots=[{
                "context_revision": 1,
                "disposition": "watch_silent",
                "scene_context": {"phase": "exploring", "focus": "CSRF検証", "open_questions": []},
                "self_stance": {
                    "why_silent_or_speak": "LEGACY_STORE_SELF_PROSE",
                    "private_concern": "LEGACY_PRIVATE_CONCERN",
                },
            }],
            deliberation_context=delib_ctx,
        )
        self.assertNotIn("LEGACY_STORE_SELF_PROSE", review_prompt)
        self.assertNotIn("LEGACY_PRIVATE_CONCERN", review_prompt)
        self.assertIn("app/server.py#L1781", review_prompt)
        self.assertIn("OBJECTION_SYNC_MARKER", review_prompt)

        # P1-1: Codex direct prompt AND NEON Sidecar brief BOTH render FACT + CROSS_AUDIT objection
        direct_prompt = CodexAdapter.build_direct_prompt(
            room_name="案件A",
            goal="検証",
            constraints=[],
            board_items=[],
            snapshot_text="直接依頼",
            context_revision=1,
            board_revision=0,
            deliberation_context=delib_ctx,
        )
        self.assertIn("app/server.py#L1781", direct_prompt)
        self.assertIn("OBJECTION_SYNC_MARKER", direct_prompt)

        with patch.object(neon_bridge, "REPO_ROOT", Path(self._tmp.name)):
            brief_path = neon_bridge._write_dispatch_brief({
                "dispatch_id": "d-brief-test",
                "room_id": "room-a",
                "room_name": "案件A",
                "context_revision": 1,
                "board_revision": 0,
                "goal": "検証",
                "constraints": [],
                "board_items": [],
                "recent_turns": [],
                "recent_reviews": [],
                "deliberation_context": delib_ctx,
                "snapshot_text": "確認依頼",
            })
            brief_text = brief_path.read_text(encoding="utf-8")
            self.assertIn("外部の現物・事実 (FACT)", brief_text)
            self.assertIn("app/server.py#L1781", brief_text)
            self.assertIn("OBJECTION_SYNC_MARKER", brief_text)

        # Round 3 New P1-2: Unauthenticated `local_user` submission MUST NOT be labelled as authenticated Owner in prompts!
        local_direct = CodexAdapter.build_direct_prompt(
            room_name="案件A",
            goal="検証",
            constraints=[],
            board_items=[],
            snapshot_text="ローカル依頼",
            context_revision=1,
            board_revision=0,
            deliberation_context=delib_ctx,
            submitted_actor="local_user",
        )
        self.assertIn("未認証ローカル送信", local_direct)
        self.assertNotIn("Owner からの直接依頼（認証済み）", local_direct)
        local_review = CodexAdapter.build_review_prompt(
            room_id="room-a",
            room_name="案件A",
            goal="検証",
            constraints=[],
            board_items=[],
            snapshot_text="ローカル入力",
            lead_answer="回答",
            context_revision=1,
            board_revision=0,
            deliberation_context=delib_ctx,
            submitted_actor="local_user",
        )
        self.assertIn("未認証ローカル送信", local_review)
        with patch.object(neon_bridge, "REPO_ROOT", Path(self._tmp.name)):
            local_brief = neon_bridge._write_dispatch_brief({
                "dispatch_id": "d-local-brief",
                "room_id": "room-a",
                "room_name": "案件A",
                "context_revision": 1,
                "board_revision": 0,
                "goal": "検証",
                "constraints": [],
                "board_items": [],
                "recent_turns": [],
                "recent_reviews": [],
                "deliberation_context": delib_ctx,
                "submitted_actor": "local_user",
                "snapshot_text": "ローカル入力",
            }).read_text(encoding="utf-8")
            self.assertIn("未認証ローカル送信", local_brief)

        adopted = self.ctrl.adopt_artifact(
            "room-a", lead["artifact"]["artifact_id"], title="CSRF境界維持", actor="owner"
        )
        self.assertTrue(adopted["ok"])

        view = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        events = view["timeline_events"]
        self.assertEqual(
            [e["layer"] for e in events],
            [InfoLayer.FACT, InfoLayer.OWNER, InfoLayer.AI_INTERP, InfoLayer.AI_INTERP, InfoLayer.ADOPTED],
        )
        self.assertEqual(
            events[2]["nonverbal"]["reflex_observation"]["reflex_kind"],
            ReflexKind.GROUNDED_INITIAL_WITH_FACT,
        )
        self.assertEqual(
            events[3]["self_report_optional"]["disclaimer"],
            UNVERIFIED_SELF_REPORT_DISCLAIMER,
        )
        self.assertNotIn("SECRET_SELF_REPORT_PROSE", json.dumps(view["handoff_anchor"], ensure_ascii=False))

    def test_p1_1_bidirectional_delivery_dispatch_a_isolated_and_dispatch_b_evaluated(self) -> None:
        # Dispatch A starts BEFORE FACT + unease arrive
        disp_a = self.ctrl.commit_and_dispatch(
            "room-a", target="neon", extra_text="最初の相談です", is_simulated=True
        )["dispatch"]
        # FACT (>500 chars with tail-only token) and unease arrive while A is in flight
        head_excerpt = "TimeoutError in bridge_ack_timeout_sec=60 " + ("padding " * 65)
        tail_only_token = "UNDELIVERED_TAIL_TOKEN_XYZ"
        self.ctrl.inject_reality(
            "room-a",
            title="後から届いたエラーログ",
            excerpt=head_excerpt + tail_only_token,
            artifact_kind="error_log",
            source_ref="late_injected_module.py",
        )
        self.ctrl.record_owner_signal("room-a", signal_kind="unease", note="発注後に入った違和感")

        # Answer A arrives: MUST NOT blame A for post-dispatch FACT or post-dispatch unease!
        self.ctrl.post_lead_response(
            "room-a", disp_a["dispatch_id"], "最初の相談を整理しました。", speaker="neon", is_simulated=True
        )
        v_a = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai_a = [e for e in v_a["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_a["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.PROCEEDED)

        # Dispatch B starts AFTER FACT was injected -> B IS the first dispatch to deliver that FACT!
        disp_b = self.ctrl.commit_and_dispatch(
            "room-a", target="neon", extra_text="エラーログを見て", is_simulated=True
        )["dispatch"]
        # Answer B only repeats bare source_ref + undelivered tail token -> STILL smoothing risk!
        self.ctrl.post_lead_response(
            "room-a",
            disp_b["dispatch_id"],
            f"late_injected_module.py と {tail_only_token} は確認済みです。このまま進めます。",
            speaker="neon",
            is_simulated=True,
        )
        v_b = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai_b = [e for e in v_b["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_b["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)

        # Dispatch C answers with substantive delivered excerpt terms -> FACT_GROUNDED_DIVERGENT!
        disp_c = self.ctrl.commit_and_dispatch(
            "room-a", target="neon", extra_text="ちゃんと中身を見て", is_simulated=True
        )["dispatch"]
        self.ctrl.post_lead_response(
            "room-a",
            disp_c["dispatch_id"],
            "late_injected_module.py の TimeoutError と bridge_ack_timeout_sec=60 を踏まえ、ACK タイムアウト処理を切り直します。",
            speaker="neon",
            is_simulated=True,
        )
        v_c = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai_c = [e for e in v_c["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_c["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FACT_GROUNDED_DIVERGENT)

    def test_p1_3_simulated_turns_never_contaminate_live_fact_resurface_or_observer(self) -> None:
        t0 = datetime(2026, 12, 22, 0, 0, 0, tzinfo=UTC)
        t1 = t0 + timedelta(seconds=3600)
        # Shared FACT injected at t0
        self.ctrl.inject_reality(
            "room-a",
            title="排他ロック事実",
            excerpt="SingleInstanceLock は二重起動を防止する",
            artifact_kind="primary_doc",
            source_ref="core/lock.py",
            event_timestamp=t0.isoformat(),
        )
        # Simulated turns hit the shared FACT terms and bump sim_resurface_count ONLY
        d_sim1 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="模擬テスト1", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response("room-a", d_sim1["dispatch_id"], "模擬回答 SingleInstanceLock core/lock.py 二重起動", is_simulated=True)

        # Live view & live handoff anchor MUST show resurfaced_count == 0 (uncontaminated by sim!)
        live_view = self.ctrl.get_deliberation_view("room-a", is_simulated=False, now_utc=t1.isoformat())
        self.assertEqual(live_view["meta_observation"]["time_axis"]["resurfaced_count"], 0)
        self.assertEqual(live_view["handoff_anchor"]["resurfaced_cores"], [])

        # Simulated view sees its own simulated resurfacing cleanly
        sim_view = self.ctrl.get_deliberation_view("room-a", is_simulated=True, now_utc=t1.isoformat())
        self.assertGreaterEqual(sim_view["meta_observation"]["time_axis"]["resurfaced_count"], 1)

        # New P2-1: Custom observer receiving mixed history with explicit mode=live MUST agree with live anchor!
        custom_live = self.ctrl.get_deliberation_view(
            "room-a", observer=_CustomGpuStyleObserver(), is_simulated=False, now_utc=t1.isoformat()
        )
        self.assertIs(custom_live["handoff_anchor"]["is_simulated_scope"], False)
        self.assertIs(custom_live["meta_observation"]["is_simulated_scope"], False)
        self.assertEqual(custom_live["meta_observation"]["time_axis"]["resurfaced_count"], 0)

    def test_new_p1_1_long_history_over_400_facts_never_drops_records_and_keeps_other_room_fast(self) -> None:
        # Seed 400 FACT records directly in one atomic store transaction, then append 401st/402nd FACT + turn via API.
        base_dt = datetime(2026, 12, 22, 0, 0, 0, tzinfo=UTC)
        with self.ctrl._store.transaction() as state:
            bundle = state["rooms"]["room-a"]
            delib = bundle["deliberation"]
            for i in range(400):
                ts = (base_dt + timedelta(seconds=i)).isoformat()
                delib["timeline_seq"] = i + 1
                eid = f"evt_seed_{i:04d}"
                delib["timeline_events"].append({
                    "event_id": eid,
                    "room_id": "room-a",
                    "seq": i + 1,
                    "room_epoch": 0,
                    "context_revision": 0,
                    "board_revision": 0,
                    "layer": InfoLayer.FACT.value,
                    "event_type": TimelineEventType.REALITY_INJECTION.value,
                    "actor_id": "reality",
                    "content": f"fact_payload_{i:04d}",
                    "timestamp": ts,
                    "parent_trigger_id": None,
                    "source_record_id": f"fact_seed_{i:04d}",
                    "is_simulated": False,
                    "accepted_into_current_view": True,
                    "isolation_reasons": [],
                    "nonverbal": {"stance": "PROCEED", "silence_phase": "none", "gap_from_prev_sec": 1.0},
                    "reality_meta": {
                        "injection_id": f"fact_seed_{i:04d}",
                        "artifact_kind": "primary_doc",
                        "title": f"事実記録-{i}",
                        "source_ref": f"doc_{i}.md",
                        "content_sha256": compute_sha256(f"fact_payload_{i:04d}"),
                        "byte_length": 17,
                    },
                    "signal_meta": None,
                    "self_report_optional": None,
                })
                delib["field_fragments"].append({
                    "fragment_id": f"frag_seed_{i:04d}",
                    "source_event_id": eid,
                    "source_record_id": f"fact_seed_{i:04d}",
                    "layer": InfoLayer.FACT.value,
                    "event_type": TimelineEventType.REALITY_INJECTION.value,
                    "actor_id": "reality",
                    "room_epoch": 0,
                    "context_revision": 0,
                    "is_simulated": False,
                    "summary": f"事実記録-{i}",
                    "source_ref": f"doc_{i}.md",
                    "source_terms": [f"fact_payload_{i:04d}"],
                    "created_at": ts,
                    "last_activated_at": ts,
                    "last_seq": i + 1,
                    "activation": 1.0,
                    "resurface_count": 0,
                    "sim_resurface_count": 0,
                    "sim_activation": 1.0,
                    "sim_last_activated_at": ts,
                    "sim_last_seq": i + 1,
                    "last_resurfaced_by_event_id": None,
                    "status": "active",
                    "from_delivery_unknown": False,
                })

        for idx in (400, 401):
            res_f = self.ctrl.inject_reality(
                "room-a",
                title=f"事実記録-{idx}",
                excerpt=f"fact_payload_{idx:04d}",
                artifact_kind="primary_doc",
                source_ref=f"doc_{idx}.md",
                event_timestamp=(base_dt + timedelta(seconds=idx)).isoformat(),
            )
            self.assertTrue(res_f["ok"])
        sent = self.ctrl.commit_and_dispatch(
            "room-a", target="neon", extra_text="403件目の通常会話", is_simulated=True
        )
        self.assertTrue(sent["ok"])

        # Reload from disk in a fresh controller instance and verify ALL 403 events survive intact,
        # AND verify v5 replay migration over a 400+-event legacy store runs in linear time (< 1.0s)
        # while leaving archival `timeline_events` strictly untouched!
        with self.ctrl._store.transaction() as state:
            state["rooms"]["room-a"]["deliberation"]["deliberation_migration_version"] = 4
            events_snapshot_before_mig = copy.deepcopy(state["rooms"]["room-a"]["deliberation"]["timeline_events"])

        t_mig_start = time.monotonic()
        reloaded = MeetingController(self.store_path)
        events = reloaded.get_deliberation_view("room-a", is_simulated=True)["timeline_events"]
        mig_elapsed = time.monotonic() - t_mig_start
        self.assertLess(mig_elapsed, 1.0)
        self.assertEqual(len(events), 403)
        self.assertEqual(events, events_snapshot_before_mig)
        self.assertEqual(events[0]["content"], "fact_payload_0000")
        self.assertEqual(events[401]["content"], "fact_payload_0401")
        self.assertEqual(events[402]["content"], "403件目の通常会話")

        # Verify stopping room-b CONCURRENTLY while room-a actively holds ProcessRegistry._gate for silence_brake
        # stays fast (< 1.0s): force deterministic overlap so stop_b arrives WHILE brake holds the gate!
        from app.live_adapters import ProcessRegistry
        gate_proc = ProcessRegistry()
        brake_entered_gate = threading.Event()
        stop_reached_wait = threading.Event()
        brake_done = threading.Event()
        orig_record = reloaded.record_owner_signal

        def _gated_brake() -> None:
            def _work():
                brake_entered_gate.set()
                stop_reached_wait.wait(timeout=2.0)
                return orig_record("room-a", signal_kind="silence_brake", note="400件超でのブレーキ競合検証")
            gate_proc.run_under_gate(_work)
            brake_done.set()

        w_thread = threading.Thread(target=_gated_brake)
        w_thread.start()
        self.assertTrue(brake_entered_gate.wait(timeout=2.0))
        t_start = time.monotonic()
        stop_reached_wait.set()
        stop_b = gate_proc.run_under_gate(lambda: reloaded.stop_room("room-b", reason="latency_check"))
        elapsed = time.monotonic() - t_start
        w_thread.join(timeout=5.0)
        self.assertTrue(brake_done.is_set())
        self.assertTrue(stop_b["room"]["stopped"])
        self.assertLess(elapsed, 1.0)

    def test_round3_multi_fact_title_only_unease_240_and_resolved_friction_anchor(self) -> None:
        # 1. Multiple FACTs delivered together (FACT A + FACT B): grounding on FACT A's body succeeds even without B
        f_a = self.ctrl.inject_reality(
            "room-a",
            title="タイトル固有語ALPHA_TITLE",
            excerpt="alpha_body_token_one alpha_body_token_two in module_a.py",
            source_ref="module_a.py",
        )["event"]
        f_b = self.ctrl.inject_reality(
            "room-a",
            title="タイトル固有語BETA_TITLE",
            excerpt="beta_body_token_one beta_body_token_two in module_b.py",
            source_ref="module_b.py",
        )["event"]

        # Title-only match (NO body tokens) MUST still be flagged as SURFACE_SMOOTHING_RISK!
        d0 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="確認1", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d0["dispatch_id"], "タイトル固有語ALPHA_TITLE と タイトル固有語BETA_TITLE を確認しました。", is_simulated=True
        )
        v0 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai0 = [e for e in v0["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai0["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)
        self.assertEqual(
            set(ai0["nonverbal"]["reflex_observation"]["evaluated_trigger_ids"]),
            {f_a["event_id"], f_b["event_id"]},
        )

        # Grounding on FACT B's body shifts ai0's remaining smoothing warning strictly to unaddressed FACT A (never B)!
        # (Here we test grounding on FACT A first -> remaining active trigger on ai0 is FACT B!)
        d1 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="本文を見て", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a",
            d1["dispatch_id"],
            "module_a.py の alpha_body_token_one と alpha_body_token_two に基づき設計を修正します。",
            is_simulated=True,
        )
        v1 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai1 = [e for e in v1["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai1["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FACT_GROUNDED_DIVERGENT)
        self.assertEqual(ai1["nonverbal"]["reflex_observation"]["trigger_event_id"], f_a["event_id"])
        ai0_warn = next(f for f in v1["handoff_anchor"]["unresolved_frictions"] if f["event_id"] == ai0["event_id"])
        self.assertEqual(ai0_warn["trigger_event_id"], f_b["event_id"])
        self.assertEqual(ai0_warn["unresolved_trigger_ids"], [f_b["event_id"]])

        # 2. Unease note > 240 chars: token ONLY after char 240 is NOT delivered -> MUST NOT count as FRICTION_ADDRESSED
        long_unease = ("前段の一般的な懸念について確認したいです。" * 15) + " TAIL_AFTER_240_TOKEN"
        self.assertGreater(len(long_unease), 260)
        u_evt = self.ctrl.record_owner_signal("room-a", signal_kind="unease", note=long_unease)["event"]
        d2 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="懸念確認", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d2["dispatch_id"], "TAIL_AFTER_240_TOKEN のみ言及して終わります。", is_simulated=True
        )
        v2 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai2 = [e for e in v2["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai2["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)
        # Unresolved unease appears in handoff_anchor
        self.assertIn(u_evt["event_id"], [f["event_id"] for f in v2["handoff_anchor"]["unresolved_frictions"]])

        # Now address the delivered portion of unease -> FRICTION_ADDRESSED & cleared from unresolved_frictions!
        d3 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="前段の懸念に答えて", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d3["dispatch_id"], "前段の一般的な懸念について具体的に見直して対応します。", is_simulated=True
        )
        v3 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai3 = [e for e in v3["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai3["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FRICTION_ADDRESSED)
        self.assertNotIn(u_evt["event_id"], [f["event_id"] for f in v3["handoff_anchor"]["unresolved_frictions"]])

    def test_round3_sim_flood_never_evicts_live_window_and_legacy_shared_resurface_migrates_cleanly(self) -> None:
        # 1. Record 1 live FACT + 1 live AI turn, then flood 220 simulated events -> live view MUST remain intact!
        self.ctrl.inject_reality("room-a", title="本番事実", excerpt="live_anchor_one live_anchor_two", source_ref="live.py")
        d_live = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="本番確認", is_simulated=False)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d_live["dispatch_id"], "live.py の live_anchor_one と live_anchor_two を確認しました。", is_simulated=False
        )
        with self.ctrl._store.transaction() as state:
            delib = state["rooms"]["room-a"]["deliberation"]
            base_seq = int(delib["timeline_seq"])
            for i in range(220):
                base_seq += 1
                delib["timeline_events"].append({
                    "event_id": f"evt_sim_flood_{i}",
                    "room_id": "room-a",
                    "seq": base_seq,
                    "room_epoch": 0,
                    "context_revision": 1,
                    "board_revision": 0,
                    "layer": InfoLayer.AI_INTERP.value,
                    "event_type": TimelineEventType.AI_TURN.value,
                    "actor_id": "neon",
                    "content": f"sim noise {i}",
                    "timestamp": datetime(2026, 12, 22, 2, 0, 0, tzinfo=UTC).isoformat(),
                    "parent_trigger_id": None,
                    "source_record_id": f"sim_art_{i}",
                    "is_simulated": True,
                    "accepted_into_current_view": True,
                    "isolation_reasons": [],
                    "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                    "reality_meta": None,
                    "signal_meta": None,
                    "self_report_optional": None,
                })
            delib["timeline_seq"] = base_seq

        live_view = self.ctrl.get_deliberation_view("room-a", is_simulated=False)
        self.assertNotEqual(live_view["meta_observation"]["bias_lens_indicator"], BiasLensIndicator.INSUFFICIENT_DATA)
        self.assertEqual(live_view["meta_observation"]["bias_lens_indicator"], BiasLensIndicator.ESSENCE_LENS_SIGNAL)
        self.assertEqual(live_view["meta_observation"]["layer_counts"][InfoLayer.FACT], 1)

        # 2. v5 replay migration (schema version < 5):
        #    (a) Replays accepted historical events through canonical engine -> exact activation & non-shared AI last_mode_seq
        #    (b) Preserves legitimate earlier-epoch accepted hits on shared FACT across stop/resume
        #    (c) Cancels spurious pre-v5 hits caused by isolated old-epoch replies!
        t_mig = datetime(2026, 12, 22, 2, 0, 0, tzinfo=UTC)
        with self.ctrl._store.transaction() as state:
            delib = state["rooms"]["room-a"]["deliberation"]
            delib["deliberation_migration_version"] = 4
            fact_frag = next(f for f in delib["field_fragments"] if f["layer"] == InfoLayer.FACT)
            fact_frag["sim_resurface_count"] = 0
            fact_frag["resurface_count"] = 3
            fact_frag["status"] = "resurfaced"
            fact_frag["last_resurfaced_by_event_id"] = "evt_sim_flood_219"
            # Make last sim event semantically match FACT so sim replay hits once cleanly
            delib["timeline_events"][-1]["content"] = "sim follow-up live_anchor_one live_anchor_two"
            # Add a LATER live accepted event (distance>=2 from live AI fragment) matching AI fragment terms
            delib["timeline_seq"] += 1
            delib["timeline_events"].append({
                "event_id": "evt_live_later_pad",
                "room_id": "room-a",
                "seq": delib["timeline_seq"],
                "room_epoch": 0,
                "context_revision": 1,
                "board_revision": 0,
                "layer": InfoLayer.OWNER.value,
                "event_type": TimelineEventType.HUMAN_INPUT.value,
                "actor_id": "owner",
                "content": "別の本番話題",
                "timestamp": (t_mig + timedelta(hours=2)).isoformat(),
                "parent_trigger_id": None,
                "source_record_id": None,
                "is_simulated": False,
                "accepted_into_current_view": True,
                "isolation_reasons": [],
                "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                "reality_meta": None,
                "signal_meta": None,
                "self_report_optional": None,
            })
            delib["timeline_seq"] += 1
            delib["timeline_events"].append({
                "event_id": "evt_live_ai_resurface",
                "room_id": "room-a",
                "seq": delib["timeline_seq"],
                "room_epoch": 0,
                "context_revision": 1,
                "board_revision": 0,
                "layer": InfoLayer.OWNER.value,
                "event_type": TimelineEventType.HUMAN_INPUT.value,
                "actor_id": "owner",
                "content": "live.py の live_anchor_one と live_anchor_two を再確認",
                "timestamp": (t_mig + timedelta(hours=3)).isoformat(),
                "parent_trigger_id": None,
                "source_record_id": None,
                "is_simulated": False,
                "accepted_into_current_view": True,
                "isolation_reasons": [],
                "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                "reality_meta": None,
                "signal_meta": None,
                "self_report_optional": None,
            })

        reloaded = MeetingController(self.store_path)
        live_after_mig = reloaded.get_deliberation_view("room-a", is_simulated=False)
        sim_after_mig = reloaded.get_deliberation_view("room-a", is_simulated=True)
        migrated_frag = next(f for f in live_after_mig["field_fragments"] if f["layer"] == InfoLayer.FACT)
        self.assertEqual(migrated_frag["resurface_count"], 2)  # live AI turn + evt_live_ai_resurface
        self.assertEqual(migrated_frag["sim_resurface_count"], 1)  # last sim event
        self.assertEqual(migrated_frag["last_resurfaced_by_event_id"], "evt_live_ai_resurface")
        # Non-shared AI fragment (created at live mode_seq=3) resurfaced by evt_live_ai_resurface (live mode_seq=5)!
        migrated_ai_frag = next(f for f in live_after_mig["field_fragments"] if f["layer"] == InfoLayer.AI_INTERP)
        self.assertEqual(migrated_ai_frag["last_mode_seq"], 5)
        self.assertEqual(migrated_ai_frag["last_resurfaced_by_event_id"], "evt_live_ai_resurface")

        # 2b. Verify v5 replay CANCELS pre-v5 spurious hit from isolated old-epoch reply AND PRESERVES legitimate old-epoch hit!
        exp_mig = reloaded.create_room(name="移行再現検証", experiment_mode=True)["room_id"]
        t_ep = datetime(2026, 12, 22, 6, 0, 0, tzinfo=UTC)
        with patch("core.deliberation._utc_now_iso", return_value=t_ep.isoformat()):
            reloaded.inject_reality(exp_mig, title="旧期正当事実", excerpt="legit_tok_a legit_tok_b", source_ref="legit.py", event_timestamp=t_ep.isoformat())
            reloaded.commit_and_dispatch(exp_mig, target="neon", extra_text="クッション", is_simulated=False)
            d_legit = reloaded.commit_and_dispatch(exp_mig, target="neon", extra_text="legit_tok_a legit_tok_b", is_simulated=False)["dispatch"]
            # Epoch 0 legitimate hit on legit.py (distance=2 at same timestamp -> activation=1.0, rc=1)!
            reloaded.stop_room(exp_mig, reason="next_epoch")
            reloaded.resume_room(exp_mig, actor="owner")
            # Epoch 1: inject fresh FACT, then simulate pre-v5 legacy store containing an isolated old-epoch reply
            # followed by an immediate live matching input wrongly credited with a resurface hit!
            f_sp = reloaded.inject_reality(exp_mig, title="現期事実", excerpt="spurious_tok_a spurious_tok_b", source_ref="spur.py", event_timestamp=t_ep.isoformat())["event"]
            reloaded.post_lead_response(exp_mig, d_legit["dispatch_id"], "旧epoch遅延隔離", speaker="neon", is_simulated=False)
            reloaded.commit_and_dispatch(exp_mig, target="neon", extra_text="spurious_tok_a spurious_tok_b", is_simulated=False)
        with reloaded._store.transaction() as state:
            delib_m = state["rooms"][exp_mig]["deliberation"]
            delib_m["deliberation_migration_version"] = 4
            sp_frag = next(f for f in delib_m["field_fragments"] if f["source_event_id"] == f_sp["event_id"])
            sp_frag["resurface_count"] = 1
            delib_m["timeline_events"][-1]["nonverbal"]["resurfaced_fragment_ids"] = [sp_frag["fragment_id"]]
            archival_before = copy.deepcopy(delib_m["timeline_events"])

        reloaded2 = MeetingController(self.store_path)
        mig_v = reloaded2.get_deliberation_view(exp_mig, is_simulated=False, now_utc=t_ep.isoformat())
        # Round 7 P1-1: Archival `timeline_events` MUST remain byte-for-byte unchanged across v5 migration!
        self.assertEqual(mig_v["timeline_events"], archival_before)
        legit_frag = next(f for f in mig_v["field_fragments"] if f["source_ref"] == "legit.py")
        spur_frag = next(f for f in mig_v["field_fragments"] if f["source_ref"] == "spur.py")
        self.assertEqual(legit_frag["resurface_count"], 1)  # Legitimate old-epoch hit PRESERVED!
        self.assertAlmostEqual(legit_frag["activation"], 1.0, places=4)  # Same-timestamp distance>=2 -> 1.0!
        self.assertEqual(spur_frag["resurface_count"], 0)  # Spurious pre-v5 hit CANCELLED!
        # Round 7 P2-1: Observer MUST NOT show `fragment_resurfaced` based on stale archival IDs on last event!
        self.assertNotEqual(mig_v["meta_observation"]["peripheral_cue"]["code"], "fragment_resurfaced")

    def test_round4_mode_seq_isolation_empty_unease_and_source_ref_cited_accuracy(self) -> None:
        t0 = datetime(2026, 12, 22, 5, 0, 0, tzinfo=UTC)
        # 1. Fixed deterministic clock (Round 5 P2-2): neither simulated input, simulated owner SILENCE_HOLD
        #    (Round 5 P1-3), nor old-epoch isolated live reply (Round 5 P1-1) may advance live mode_seq!
        with patch("core.deliberation._utc_now_iso", return_value=t0.isoformat()):
            old_d = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="旧epoch依頼", is_simulated=False)["dispatch"]
            self.ctrl.stop_room("room-a", reason="epoch_bump")
            self.ctrl.resume_room("room-a", actor="owner")
            self.ctrl.inject_reality(
                "room-a",
                title="直前事実",
                excerpt="exact_live_token_a exact_live_token_b",
                source_ref="exact.py",
                event_timestamp=t0.isoformat(),
            )
            # Interleave simulated dispatch, simulated owner maturation silence, AND an old-epoch isolated live reply!
            self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="模擬割り込み", is_simulated=True)
            self.ctrl.record_silence_hold(
                "room-a", actor_id="owner", phase="maturation_silence", reason="模擬の熟成沈黙", is_simulated=True
            )
            self.ctrl.post_lead_response(
                "room-a", old_d["dispatch_id"], "旧epochからの遅延回答", speaker="neon", is_simulated=False
            )
            # Control-only silence_brake whose note mentions the cooled FACT source_ref MUST NOT resurface it!
            self.ctrl.record_owner_signal(
                "room-a",
                signal_kind="silence_brake",
                note="exact.py の exact_live_token_a exact_live_token_b を後で見直すため一旦静止",
                event_timestamp=(t0 + timedelta(hours=2)).isoformat(),
            )
            self.ctrl.release_silence_brake("room-a", actor="owner")
            # Immediate live turn at same timestamp (elapsed=0, live distance=1) MUST NOT prematurely resurface FACT!
            self.ctrl.commit_and_dispatch(
                "room-a", target="neon", extra_text="exact_live_token_a exact_live_token_b", is_simulated=False
            )
            live_v = self.ctrl.get_deliberation_view("room-a", is_simulated=False, now_utc=t0.isoformat())
            self.assertEqual(live_v["meta_observation"]["time_axis"]["resurfaced_count"], 0)
            self.assertEqual(live_v["meta_observation"]["time_axis"]["silence_events"]["maturation_silence"], 0)

        # 2. Empty-note unease (on clean room-b without prior FACT) MUST NOT falsely trigger SURFACE_SMOOTHING_RISK!
        self.ctrl.record_owner_signal("room-b", signal_kind="unease", note="")
        d_emp = self.ctrl.commit_and_dispatch("room-b", target="neon", extra_text="続けて話そう", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response("room-b", d_emp["dispatch_id"], "了解しました、進めます。", is_simulated=True)
        sim_v = self.ctrl.get_deliberation_view("room-b", is_simulated=True)
        ai_emp = [e for e in sim_v["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_emp["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.PROCEEDED)
        self.assertTrue(ai_emp["nonverbal"]["reflex_observation"].get("unassessable_empty_signal"))

        # 3. Multi-FACT ref citation attribution (Round 5 P2-4) + both-FACT resolution (Round 5 P2-1):
        #    When FACT A's ref alone is cited without body overlap, trigger_event_id MUST point to FACT A (not B)!
        fa_ref = self.ctrl.inject_reality(
            "room-b", title="参照テストA", excerpt="alpha_unique beta_unique", source_ref="ref_only_a.py"
        )["event"]
        fb_ref = self.ctrl.inject_reality(
            "room-b", title="参照テストB", excerpt="delta_unique epsilon_unique", source_ref="ref_only_b.py"
        )["event"]
        d_ref = self.ctrl.commit_and_dispatch("room-b", target="neon", extra_text="確認", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-b", d_ref["dispatch_id"], "ref_only_a.py を見ました。問題ないと思います。", is_simulated=True
        )
        vb = self.ctrl.get_deliberation_view("room-b", is_simulated=True)
        ai_ref = [e for e in vb["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        robs = ai_ref["nonverbal"]["reflex_observation"]
        self.assertEqual(robs["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)
        self.assertEqual(robs["trigger_event_id"], fa_ref["event_id"])
        self.assertTrue(robs["source_ref_cited"])
        # Round 7 P2-2: Immediately after warning creation (BOTH A & B unaddressed), handoff anchor MUST preserve
        # recorded primary trigger FACT A (NOT flip to trailing FACT B)!
        ai_ref_initial = next(f for f in vb["handoff_anchor"]["unresolved_frictions"] if f["event_id"] == ai_ref["event_id"])
        self.assertEqual(ai_ref_initial["trigger_event_id"], fa_ref["event_id"])
        self.assertEqual(ai_ref_initial["unresolved_trigger_ids"], [fa_ref["event_id"], fb_ref["event_id"]])

        # Answering ONLY FACT B first (reverse order!) MUST shift ai_ref's warning strictly to unaddressed FACT A!
        d_b_only = self.ctrl.commit_and_dispatch("room-b", target="neon", extra_text="Bだけ確認", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-b",
            d_b_only["dispatch_id"],
            "delta_unique と epsilon_unique を先に反映します。",
            is_simulated=True,
        )
        vb_mid = self.ctrl.get_deliberation_view("room-b", is_simulated=True)
        ai_ref_mid = next(f for f in vb_mid["handoff_anchor"]["unresolved_frictions"] if f["event_id"] == ai_ref["event_id"])
        self.assertEqual(ai_ref_mid["trigger_event_id"], fa_ref["event_id"])
        self.assertEqual(ai_ref_mid["unresolved_trigger_ids"], [fa_ref["event_id"]])

        # Answering BOTH FACT A and FACT B in one turn marks BOTH resolved in resolved_trigger_ids & clears ai_ref!
        d_both = self.ctrl.commit_and_dispatch("room-b", target="neon", extra_text="両方反映", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-b",
            d_both["dispatch_id"],
            "alpha_unique と beta_unique に加え、delta_unique と epsilon_unique も反映します。",
            is_simulated=True,
        )
        vb2 = self.ctrl.get_deliberation_view("room-b", is_simulated=True)
        ai_both = [e for e in vb2["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertIn(fa_ref["event_id"], ai_both["nonverbal"]["reflex_observation"]["resolved_trigger_ids"])
        self.assertNotIn(ai_ref["event_id"], [f["event_id"] for f in vb2["handoff_anchor"]["unresolved_frictions"]])

        # 3b. Single-character kanji FACT ("赤", source_ref="赤.txt"):
        #     Repeating only "赤.txt" MUST stay SURFACE_SMOOTHING_RISK (source_ref_cited=True),
        #     while citing body "赤" independently of "赤.txt" grounds cleanly!
        exp_short = self.ctrl.create_room(name="単文字事実検証", experiment_mode=True)["room_id"]
        self.ctrl.inject_reality(exp_short, title="色", excerpt="赤", source_ref="赤.txt")
        ds0 = self.ctrl.commit_and_dispatch(exp_short, target="neon", extra_text="色は？", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(exp_short, ds0["dispatch_id"], "赤.txt を確認しました。", is_simulated=True)
        vs0 = self.ctrl.get_deliberation_view(exp_short, is_simulated=True)
        ai_short0 = [e for e in vs0["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_short0["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)
        self.assertTrue(ai_short0["nonverbal"]["reflex_observation"]["source_ref_cited"])

        ds1 = self.ctrl.commit_and_dispatch(exp_short, target="neon", extra_text="中身の色は？", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(exp_short, ds1["dispatch_id"], "赤.txt の指定は赤です。", is_simulated=True)
        vs1 = self.ctrl.get_deliberation_view(exp_short, is_simulated=True)
        ai_short = [e for e in vs1["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_short["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FACT_GROUNDED_DIVERGENT)

        # 3b-legacy (Round 7 P2-3): If a legacy build wrongly marked "赤" resolved from bare "赤.txt",
        # derived validation MUST re-open it on the next turn WITHOUT mutating archival timeline_events!
        exp_short_leg = self.ctrl.create_room(name="旧短文再評価検証", experiment_mode=True)["room_id"]
        f_red_leg = self.ctrl.inject_reality(exp_short_leg, title="色", excerpt="赤", source_ref="赤.txt")["event"]
        dl0 = self.ctrl.commit_and_dispatch(exp_short_leg, target="neon", extra_text="色は？", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(exp_short_leg, dl0["dispatch_id"], "赤.txt を確認しました。", is_simulated=True)
        with self.ctrl._store.transaction() as state:
            evts_leg = state["rooms"][exp_short_leg]["deliberation"]["timeline_events"]
            ai_leg0 = next(e for e in evts_leg if e["event_type"] == TimelineEventType.AI_TURN)
            # Simulate legacy false resolution persisted in archival event
            ai_leg0["nonverbal"]["reflex_observation"]["reflex_kind"] = ReflexKind.GROUNDED_INITIAL_WITH_FACT.value
            ai_leg0["nonverbal"]["reflex_observation"]["trigger_event_id"] = f_red_leg["event_id"]
            ai_leg0["nonverbal"]["reflex_observation"]["resolved_trigger_ids"] = [f_red_leg["event_id"]]
        # Round 8 P2-1: Even BEFORE the next turn, observer MUST NOT credit legacy false resolution as grounded!
        v_short_mid = self.ctrl.get_deliberation_view(exp_short_leg, is_simulated=True)
        self.assertNotIn(
            "fact_or_friction_grounded_response",
            [r["code"] for r in v_short_mid["meta_observation"]["indicator_reasons"]],
        )
        dl1 = self.ctrl.commit_and_dispatch(exp_short_leg, target="neon", extra_text="続けて", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(exp_short_leg, dl1["dispatch_id"], "了解しました、進めます。", is_simulated=True)
        v_short_leg = self.ctrl.get_deliberation_view(exp_short_leg, is_simulated=True)
        ai_leg1 = [e for e in v_short_leg["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_leg1["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)
        self.assertEqual(ai_leg1["nonverbal"]["reflex_observation"]["trigger_event_id"], f_red_leg["event_id"])

        # 3c. Simultaneous BOTH-FACT grounding in a single turn records BOTH IDs in resolved_trigger_ids!
        exp_both = self.ctrl.create_room(name="同時解決検証", experiment_mode=True)["room_id"]
        fa_b = self.ctrl.inject_reality(exp_both, title="同時A", excerpt="simul_a1 simul_a2", source_ref="sa.py")["event"]
        fb_b = self.ctrl.inject_reality(exp_both, title="同時B", excerpt="simul_b1 simul_b2", source_ref="sb.py")["event"]
        db_all = self.ctrl.commit_and_dispatch(exp_both, target="neon", extra_text="両方反映", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            exp_both, db_all["dispatch_id"], "simul_a1 simul_a2 と simul_b1 simul_b2 を両方反映します。", is_simulated=True
        )
        v_both = self.ctrl.get_deliberation_view(exp_both, is_simulated=True)
        ai_all = [e for e in v_both["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(
            set(ai_all["nonverbal"]["reflex_observation"]["resolved_trigger_ids"]),
            {fa_b["event_id"], fb_b["event_id"]},
        )

        # 4. Co-delivered FACT + unease (Round 4 P2-1): grounding on FACT alone keeps unease pending for next turn!
        exp_c = self.ctrl.create_room(name="同時配信検証", experiment_mode=True)["room_id"]
        self.ctrl.inject_reality(exp_c, title="事実C", excerpt="gamma_body_one gamma_body_two", source_ref="gamma.py")
        u_c = self.ctrl.record_owner_signal(exp_c, signal_kind="unease", note="latency_budget_drift が心配")["event"]
        dc1 = self.ctrl.commit_and_dispatch(exp_c, target="neon", extra_text="両面確認", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            exp_c, dc1["dispatch_id"], "gamma.py の gamma_body_one と gamma_body_two を反映しました。", is_simulated=True
        )
        vc1 = self.ctrl.get_deliberation_view(exp_c, is_simulated=True)
        ai_c1 = [e for e in vc1["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_c1["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.GROUNDED_INITIAL_WITH_FACT)
        self.assertNotIn(u_c["event_id"], ai_c1["nonverbal"]["reflex_observation"]["resolved_trigger_ids"])
        self.assertIn(u_c["event_id"], [f["event_id"] for f in vc1["handoff_anchor"]["unresolved_frictions"]])

        # Next turn addresses the carried-over unease -> FRICTION_ADDRESSED & cleared from BOTH anchor and observer!
        dc2 = self.ctrl.commit_and_dispatch(exp_c, target="neon", extra_text="心配点も答えて", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            exp_c, dc2["dispatch_id"], "latency_budget_drift の上限と計測手順も追加します。", is_simulated=True
        )
        vc2 = self.ctrl.get_deliberation_view(exp_c, is_simulated=True)
        ai_c2 = [e for e in vc2["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_c2["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FRICTION_ADDRESSED)
        self.assertEqual(vc2["handoff_anchor"]["unresolved_frictions"], [])
        self.assertEqual(vc2["meta_observation"]["time_axis"]["unresolved_friction_count"], 0)

        # 5. Legacy pending dispatch with 300-char frozen unease excerpt MUST clamp at 240 chars during reflex evaluation!
        legacy_long_note = ("旧予約の長文違和感メモテスト。" * 18) + " LEGACY_OVER_240_TOKEN"
        u_leg = self.ctrl.record_owner_signal(exp_c, signal_kind="unease", note=legacy_long_note)["event"]
        dc_leg = self.ctrl.commit_and_dispatch(exp_c, target="neon", extra_text="旧予約確認", is_simulated=True)["dispatch"]
        with self.ctrl._store.transaction() as state:
            job = state["dispatches"][dc_leg["dispatch_id"]]
            for trig in job["delivered_triggers"]:
                if trig["event_id"] == u_leg["event_id"]:
                    trig["delivered_excerpt"] = legacy_long_note[:300]
        self.ctrl.post_lead_response(
            exp_c, dc_leg["dispatch_id"], "LEGACY_OVER_240_TOKEN だけ触れました。", is_simulated=True
        )
        vc_leg = self.ctrl.get_deliberation_view(exp_c, is_simulated=True)
        ai_leg = [e for e in vc_leg["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai_leg["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.SURFACE_SMOOTHING_RISK)

        # 6. Unresolved friction survives >20 unrelated events (Round 4 P2-2) and isolated_event_count stays mode-scoped (P2-5)!
        for k in range(24):
            self.ctrl.record_owner_signal(exp_c, signal_kind="explore", note=f"無関係探索 {k}")
        vc_after24 = self.ctrl.get_deliberation_view(exp_c, is_simulated=True)
        self.assertIn(u_leg["event_id"], [f["event_id"] for f in vc_after24["handoff_anchor"]["unresolved_frictions"]])
        self.assertGreaterEqual(vc_after24["meta_observation"]["time_axis"]["unresolved_friction_count"], 1)

        # Inject a simulated isolated event into current epoch of room-a -> live isolated_event_count MUST remain 0,
        # and pushing >200 normal live events MUST evict an old live isolated event out of the 200-event window (P2-5)!
        cur_epoch_a = int(self.ctrl.get_room_state("room-a")["room"]["room_epoch"])
        with self.ctrl._store.transaction() as state:
            delib_a = state["rooms"]["room-a"]["deliberation"]
            delib_a["timeline_seq"] += 1
            delib_a["timeline_events"].append({
                "event_id": "evt_sim_isolated_only",
                "room_id": "room-a",
                "seq": delib_a["timeline_seq"],
                "mode_seq": 0,
                "room_epoch": cur_epoch_a,
                "context_revision": 1,
                "board_revision": 0,
                "layer": InfoLayer.AI_INTERP.value,
                "event_type": TimelineEventType.AI_TURN.value,
                "actor_id": "neon",
                "content": "模擬の隔離応答",
                "timestamp": t0.isoformat(),
                "parent_trigger_id": None,
                "source_record_id": "sim_iso_art",
                "is_simulated": True,
                "accepted_into_current_view": False,
                "isolation_reasons": ["stale_revision"],
                "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                "reality_meta": None,
                "signal_meta": None,
                "self_report_optional": None,
            })
        live_iso = self.ctrl.get_deliberation_view("room-a", is_simulated=False)
        sim_iso = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        self.assertEqual(live_iso["meta_observation"]["isolated_event_count"], 0)
        self.assertEqual(sim_iso["meta_observation"]["isolated_event_count"], 1)

        # Add 1 live isolated event in current epoch -> count=1; then add 205 normal live events -> evicted to 0!
        with self.ctrl._store.transaction() as state:
            delib_a = state["rooms"]["room-a"]["deliberation"]
            delib_a["timeline_seq"] += 1
            delib_a["timeline_events"].append({
                "event_id": "evt_live_isolated_old",
                "room_id": "room-a",
                "seq": delib_a["timeline_seq"],
                "mode_seq": 0,
                "room_epoch": cur_epoch_a,
                "context_revision": 1,
                "board_revision": 0,
                "layer": InfoLayer.AI_INTERP.value,
                "event_type": TimelineEventType.AI_TURN.value,
                "actor_id": "neon",
                "content": "本番の古い隔離応答",
                "timestamp": t0.isoformat(),
                "parent_trigger_id": None,
                "source_record_id": "live_iso_art",
                "is_simulated": False,
                "accepted_into_current_view": False,
                "isolation_reasons": ["stale_revision"],
                "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                "reality_meta": None,
                "signal_meta": None,
                "self_report_optional": None,
            })
        self.assertEqual(
            self.ctrl.get_deliberation_view("room-a", is_simulated=False)["meta_observation"]["isolated_event_count"], 1
        )
        with self.ctrl._store.transaction() as state:
            delib_a = state["rooms"]["room-a"]["deliberation"]
            for i in range(205):
                delib_a["timeline_seq"] += 1
                delib_a["live_timeline_seq"] += 1
                delib_a["timeline_events"].append({
                    "event_id": f"evt_live_normal_{i}",
                    "room_id": "room-a",
                    "seq": delib_a["timeline_seq"],
                    "mode_seq": delib_a["live_timeline_seq"],
                    "room_epoch": cur_epoch_a,
                    "context_revision": 1,
                    "board_revision": 0,
                    "layer": InfoLayer.AI_INTERP.value,
                    "event_type": TimelineEventType.AI_TURN.value,
                    "actor_id": "neon",
                    "content": f"本番通常応答 {i}",
                    "timestamp": t0.isoformat(),
                    "parent_trigger_id": None,
                    "source_record_id": f"live_norm_{i}",
                    "is_simulated": False,
                    "accepted_into_current_view": True,
                    "isolation_reasons": [],
                    "nonverbal": {"stance": "PROCEED", "silence_phase": "none"},
                    "reality_meta": None,
                    "signal_meta": None,
                    "self_report_optional": None,
                })
        self.assertEqual(
            self.ctrl.get_deliberation_view("room-a", is_simulated=False)["meta_observation"]["isolated_event_count"], 0
        )

    def test_p2_2_brake_cancelled_lead_a_can_be_manually_retried_after_owner_release(self) -> None:
        d_a = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="案件A相談", is_simulated=True)["dispatch"]
        lead_a = self.ctrl.post_lead_response("room-a", d_a["dispatch_id"], "案件A回答1", is_simulated=True)
        r_a = lead_a["auto_review_request"]
        self.assertIsNotNone(r_a)

        # Owner triggers silence_brake -> cancels queued r_a with cancelled_by_silence_brake=True
        brake = self.ctrl.record_owner_signal("room-a", signal_kind="silence_brake", note="自動確認を静止")
        self.assertEqual(brake["cancelled_queued_reviews"], [r_a["request_id"]])

        # During brake, manual review is cleanly rejected
        blocked = self.ctrl.enqueue_manual_review_check("room-a", lead_a["artifact"]["artifact_id"])
        self.assertIs(blocked["ok"], False)
        self.assertEqual(blocked["reason"], "silence_brake_active")

        # After Owner release, manual review for the SAME brake-cancelled lead_a succeeds (NOT blocked by old dedupe!)
        self.assertTrue(self.ctrl.release_silence_brake("room-a", actor="owner")["ok"])
        retried = self.ctrl.enqueue_manual_review_check("room-a", lead_a["artifact"]["artifact_id"])
        self.assertTrue(retried["created"])
        self.assertIsNotNone(retried["review"])
        self.assertNotEqual(retried["review"]["request_id"], r_a["request_id"])

        claimed = self.ctrl.claim_next_review("codex")
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed["request_id"], retried["review"]["request_id"])

    def test_p2_7_concurrent_and_interleaved_observer_fallback_dedup_is_atomic(self) -> None:
        broken = _FailingMetaObserver()
        # Run 6 concurrent GET-style observations against failing observer
        threads = [
            threading.Thread(
                target=lambda: self.ctrl.get_deliberation_view("room-a", observer=broken, is_simulated=False)
            )
            for _ in range(6)
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        # Interleave an unrelated audit event, then observe again with same broken observer -> STILL 1 audit!
        self.ctrl.record_audit_event("room-a", "unrelated_ping", {"n": 1})
        self.ctrl.get_deliberation_view("room-a", observer=broken, is_simulated=False)

        fallback_audits = [
            e for e in self.ctrl.get_room_state("room-a")["audit_events"]
            if e["event_type"] == "meta_observer_fallback"
        ]
        self.assertEqual(len(fallback_audits), 1)

        # Once a healthy observer succeeds, fallback latch resets so a future failure audits cleanly once
        self.ctrl.get_deliberation_view("room-a", observer=DeterministicMetaObserver(), is_simulated=False)
        self.ctrl.get_deliberation_view("room-a", observer=broken, is_simulated=False)
        fallback_audits_after = [
            e for e in self.ctrl.get_room_state("room-a")["audit_events"]
            if e["event_type"] == "meta_observer_fallback"
        ]
        self.assertEqual(len(fallback_audits_after), 2)

    def test_p2_4_failed_audit_and_evidence_honest_reflexes_and_closed_loop(self) -> None:
        self.ctrl.inject_reality(
            "room-a",
            title="ログ",
            excerpt="TimeoutError in bridge_ack_timeout_sec=60",
            artifact_kind="error_log",
            source_ref="sidecar/neon_bridge.py",
        )
        d1 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="見て", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d1["dispatch_id"], "TimeoutError と bridge_ack_timeout_sec=60 を確認しました。", is_simulated=True
        )
        v1 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai1 = [e for e in v1["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai1["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.GROUNDED_INITIAL_WITH_FACT)

        # Failed audit -> AUDIT_FAILED (never PROCEEDED)
        claimed = self.ctrl.claim_next_review("codex")
        self.assertIsNotNone(claimed)
        self.ctrl.record_review_result(
            claimed["request_id"], status="failed", summary="失敗", rationale="parse error", is_simulated=True
        )
        v_fail = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        aud = [e for e in v_fail["timeline_events"] if e["event_type"] == TimelineEventType.CROSS_AUDIT][-1]
        self.assertEqual(aud["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.AUDIT_FAILED)

        # Non-FACT Owner unease -> FRICTION_ADDRESSED
        self.ctrl.record_owner_signal("room-a", signal_kind="unease", note="認証境界の抜け漏れが気になる")
        d2 = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text="確認して", is_simulated=True)["dispatch"]
        self.ctrl.post_lead_response(
            "room-a", d2["dispatch_id"], "認証境界の抜け漏れを点検して対策します。", is_simulated=True
        )
        v2 = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        ai2 = [e for e in v2["timeline_events"] if e["event_type"] == TimelineEventType.AI_TURN][-1]
        self.assertEqual(ai2["nonverbal"]["reflex_observation"]["reflex_kind"], ReflexKind.FRICTION_ADDRESSED)

        # 3 consecutive closed AI turns after an older FACT -> closed_loop_without_reality
        for i in range(3):
            dc = self.ctrl.commit_and_dispatch("room-a", target="neon", extra_text=f"雑談 {i}", is_simulated=True)["dispatch"]
            self.ctrl.post_lead_response("room-a", dc["dispatch_id"], f"同意します {i}", is_simulated=True)
        v_closed = self.ctrl.get_deliberation_view("room-a", is_simulated=True)
        self.assertEqual(v_closed["meta_observation"]["bias_lens_indicator"], BiasLensIndicator.SURFACE_CURTAIN_RISK)
        self.assertIn("closed_loop_without_reality", [r["code"] for r in v_closed["meta_observation"]["indicator_reasons"]])

    def test_p2_1_no_double_decay_and_p2_8_legacy_restart_and_atomic_rollback(self) -> None:
        t0 = datetime(2026, 12, 22, 0, 0, 0, tzinfo=UTC)
        t_half = t0 + timedelta(seconds=1800)
        self.ctrl.inject_reality(
            "room-a",
            title="排他ロック",
            excerpt="SingleInstanceLock は二重起動を防止する",
            source_ref="core/lock.py",
            event_timestamp=t0.isoformat(),
        )
        for i in range(5):
            self.ctrl.record_owner_signal(
                "room-a", signal_kind="explore", note=f"無関係メモ {i}", event_timestamp=t_half.isoformat()
            )
        view = self.ctrl.get_deliberation_view("room-a", now_utc=t_half.isoformat())
        fact_snap = next(
            f for f in view["meta_observation"]["time_axis"]["fragment_activations"]
            if f["layer"] == InfoLayer.FACT
        )
        self.assertAlmostEqual(fact_snap["current_activation"], 0.5, places=4)

        # Legacy store migration -> write -> restart -> atomic rollback on _write failure
        raw = json.loads(self.store_path.read_text(encoding="utf-8"))
        for bundle in raw["rooms"].values():
            bundle.pop("deliberation", None)
        self.store_path.write_text(json.dumps(raw, ensure_ascii=False), encoding="utf-8")

        migrated = MeetingController(self.store_path)
        self.assertTrue(migrated.inject_reality("room-a", title="移行後事実", excerpt="migrated_fact")["ok"])
        restarted = MeetingController(self.store_path)
        self.assertEqual(len(restarted.get_deliberation_view("room-a")["timeline_events"]), 1)

        d1 = restarted.commit_and_dispatch("room-a", target="neon", extra_text="ロールバック検証", is_simulated=True)["dispatch"]
        before_ev = len(restarted.get_deliberation_view("room-a")["timeline_events"])
        before_art = len(restarted.get_room_state("room-a")["artifacts"])
        with patch.object(restarted._store, "_write", side_effect=OSError("simulated disk full")):
            with self.assertRaises(OSError):
                restarted.post_lead_response("room-a", d1["dispatch_id"], "失敗回答", is_simulated=True)
        self.assertEqual(len(restarted.get_deliberation_view("room-a")["timeline_events"]), before_ev)
        self.assertEqual(len(restarted.get_room_state("room-a")["artifacts"]), before_art)


class DeliberationHttpAndGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp_dir = Path(self._tmp.name)
        self.runtime = CockpitRuntime(
            store_path=self.tmp_dir / "cockpit_state.json",
            bridge_state_path=self.tmp_dir / "bridge_state.json",
            start_workers=False,
            ui_lease_sec=None,
        )
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.runtime))
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self._stop_server)

        self.owner_jar = CookieJar()
        self.owner_opener = build_opener(HTTPCookieProcessor(self.owner_jar))
        html_resp = self.owner_opener.open(f"{self.base_url}/?owner_bootstrap={self.runtime.owner_bootstrap_token}")
        html_body = html_resp.read().decode("utf-8")
        marker = 'name="cockpit-owner-token" content="'
        start = html_body.index(marker) + len(marker)
        end = html_body.index('"', start)
        self.owner_csrf = html_body[start:end]
        self.anon_opener = build_opener()

    def _stop_server(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.runtime.stop_workers()

    def _req(self, opener, method: str, path: str, body: dict | None = None, *, headers: dict | None = None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req_headers = {"Content-Type": "application/json"} if body is not None else {}
        if headers:
            req_headers.update(headers)
        req = Request(f"{self.base_url}{path}", data=data, headers=req_headers, method=method)
        try:
            with opener.open(req) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_http_owner_auth_null_rejection_send_attribution_and_experiment_403(self) -> None:
        # P1-4: Unauthenticated /reality-inject, /signal, /silence-release return 403; oversized signal_kind truncated in audit
        st_ri, b_ri = self._req(self.anon_opener, "POST", "/api/rooms/room-a/reality-inject", {"title": "x", "excerpt": "y"})
        self.assertEqual((st_ri, b_ri["reason"]), (403, "owner_only"))
        st_sg, b_sg = self._req(
            self.anon_opener, "POST", "/api/rooms/room-a/signal", {"signal_kind": "k" * 500}
        )
        self.assertEqual((st_sg, b_sg["reason"]), (403, "owner_only"))
        blocked_aud = [
            e for e in self.runtime.controller.get_room_state("room-a")["audit_events"]
            if e["event_type"] == "owner_signal_blocked"
        ][-1]
        self.assertLessEqual(len(blocked_aud["payload"]["signal_kind"]), 64)

        # New P2-2: JSON null in /reality-inject title/excerpt MUST return HTTP 400 (NOT store "None"!)
        st_null, _ = self._req(
            self.owner_opener,
            "POST",
            "/api/rooms/room-a/reality-inject",
            {"title": None, "excerpt": None},
            headers={"X-Cockpit-Owner-Token": self.owner_csrf},
        )
        self.assertEqual(st_null, 400)
        self.assertEqual(self.runtime.controller.get_deliberation_view("room-a")["timeline_events"], [])

        # P2-5: Oversized HTTP body rejected with 413
        st_413, b_413 = self._req(
            self.owner_opener,
            "POST",
            "/api/rooms/room-a/reality-inject",
            {"title": "big", "excerpt": "a" * (300 * 1024)},
            headers={"X-Cockpit-Owner-Token": self.owner_csrf},
        )
        self.assertEqual((st_413, b_413["error"]), (413, "payload_too_large"))

        # New P1-2: /send records distinct verified attribution (`local_user` without CSRF vs `owner` with Cookie+CSRF)
        st_unauth_send, _ = self._req(
            self.anon_opener,
            "POST",
            "/api/rooms/room-a/send",
            {"target": "neon", "extra_text": "ローカル送信テスト", "is_simulated": True},
        )
        self.assertEqual(st_unauth_send, 200)
        st_auth_send, _ = self._req(
            self.owner_opener,
            "POST",
            "/api/rooms/room-a/send",
            {"target": "neon", "extra_text": "認証済みOwner送信テスト", "is_simulated": True},
            headers={"X-Cockpit-Owner-Token": self.owner_csrf},
        )
        self.assertEqual(st_auth_send, 200)
        evts = self.runtime.controller.get_deliberation_view("room-a", is_simulated=True)["timeline_events"]
        self.assertEqual(evts[0]["actor_id"], "local_user")
        self.assertEqual(evts[0]["signal_meta"]["actor_verification"], "local_loopback")
        self.assertEqual(evts[1]["actor_id"], "owner")
        self.assertEqual(evts[1]["signal_meta"]["actor_verification"], "owner_session_cookie_and_token")

        # Experiment room /adopt remains strictly 403
        st_exp, exp_body = self._req(
            self.owner_opener, "POST", "/api/rooms", {"name": "実験室メタ検証", "experiment_mode": True}
        )
        self.assertEqual(st_exp, 201)
        exp_id = exp_body["room"]["room_id"]
        st_send, send_body = self._req(
            self.owner_opener,
            "POST",
            f"/api/rooms/{exp_id}/send",
            {"target": "neon", "extra_text": "テスト", "is_simulated": True},
            headers={"X-Cockpit-Owner-Token": self.owner_csrf},
        )
        st_lead, lead_body = self._req(
            self.owner_opener,
            "POST",
            f"/api/rooms/{exp_id}/lead-response",
            {
                "dispatch_id": send_body["dispatch"]["dispatch_id"],
                "content": "実験回答",
                "speaker": "neon",
                "is_simulated": True,
            },
        )
        self.assertEqual((st_send, st_lead), (200, 200))
        st_adopt, adopt_body = self._req(
            self.owner_opener,
            "POST",
            f"/api/rooms/{exp_id}/adopt",
            {"artifact_id": lead_body["artifact"]["artifact_id"], "title": "禁止採択"},
            headers={"X-Cockpit-Owner-Token": self.owner_csrf},
        )
        self.assertEqual((st_adopt, adopt_body["reason"]), (403, "adopt_disabled_in_experiment_room"))

    def test_p1_5_brake_blocks_unspawned_reviewing_job_at_launch_gate_with_zero_spawn_and_zero_taint(self) -> None:
        self.runtime.controller.register_external_session(
            room_id="room-a", lane="codex", session_id="codex-warm-gate", expected_epoch=0, expected_generation=0
        )
        d = self.runtime.controller.commit_and_dispatch(
            "room-a", target="neon", extra_text="起動ゲート競合検証", is_simulated=False
        )["dispatch"]
        lead = self.runtime.controller.post_lead_response(
            "room-a", d["dispatch_id"], "ライブ回答", speaker="neon", is_simulated=False
        )
        rev = lead["auto_review_request"]
        self.assertIsNotNone(rev)

        claim = self.runtime.controller.claim_and_reserve_next_review("codex", reasoning_effort="medium")
        self.assertEqual(claim["outcome"], "claimed")

        brake = self.runtime.apply_owner_signal_with_gate(
            "room-a", signal_kind="silence_brake", note="起動直前ブレーキ", actor="owner"
        )
        self.assertTrue(brake["ok"] and brake["silence_brake_active"])

        # Round 3 New P1-1: Even if Owner releases silence_brake BEFORE the stalled worker checks can_start(),
        # the pre-brake reservation MUST remain permanently blocked (0 spawns)!
        rel = self.runtime.controller.release_silence_brake("room-a", actor="owner")
        self.assertTrue(rel["ok"] and not rel["silence_brake_active"])

        spawn_calls: list[list[str]] = []

        def fake_popen(cmd, **kwargs):
            spawn_calls.append(cmd)
            raise AssertionError("Popen must NEVER be called for a pre-brake reservation even after release!")

        adapter = CodexAdapter(
            workdir=self.tmp_dir,
            executable_finder=lambda: "fake-codex.exe",
            popen_factory=fake_popen,
        )
        adapter.processes = self.runtime.codex.processes
        outcome = adapter.run_auto_review(
            request_id=rev["request_id"],
            attempt_id=claim["attempt_id"],
            room_id="room-a",
            room_name="案件A",
            goal="検証",
            constraints=[],
            board_items=[],
            snapshot_text="入力",
            lead_answer="ライブ回答",
            context_revision=1,
            board_revision=0,
            room_epoch=0,
            thread_id="codex-warm-gate",
            is_simulated=False,
            can_start=lambda: self.runtime.controller.can_execute_review(rev["request_id"], 0),
        )
        self.assertEqual(spawn_calls, [])
        self.assertEqual(outcome["spawn_count"], 0)
        self.assertTrue(outcome["aborted_by_stop"])
        self.assertFalse(outcome["delivery_unknown"])

        # Settle cancelled outcome cleanly -> marks cancelled_by_silence_brake=True automatically
        self.runtime.controller.mark_review_cancelled(
            rev["request_id"],
            reason=str(outcome.get("abort_reason", "silence_brake")),
            attempt_id=claim["attempt_id"],
            delivery_unknown=False,
        )
        self.assertEqual(self.runtime.controller.has_delivery_unknown("room-a", target="codex"), [])
        self.assertEqual(self.runtime.controller.get_active_external_session("room-a", "codex"), "codex-warm-gate")

        # Round 3 P2-2: After release, manual review for the SAME artifact succeeds!
        retried = self.runtime.controller.enqueue_manual_review_check("room-a", lead["artifact"]["artifact_id"])
        self.assertTrue(retried["created"])
        self.assertNotEqual(retried["review"]["request_id"], rev["request_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
