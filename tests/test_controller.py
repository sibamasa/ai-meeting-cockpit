from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from shutil import rmtree
from tempfile import gettempdir
from threading import Barrier
import unittest
from unittest.mock import patch
from uuid import uuid4

from core import MeetingController


A, B = "room-a", "room-b"


class MeetingControllerTests(unittest.TestCase):
    def setUp(self):
        # Inherit the temp parent's Windows ACL so restricted process tokens retain access.
        directory = Path(gettempdir()) / f"meeting-test-{uuid4().hex}"
        directory.mkdir()
        self.addCleanup(rmtree, directory)
        self.path = directory / "state.json"
        self.controller = MeetingController(self.path)

    def send(self, room=A, target="neon", text="確認してください"):
        result = self.controller.commit_and_dispatch(room, target, text, is_simulated=True)
        self.assertTrue(result["ok"])
        return result["dispatch"]["dispatch_id"]

    def post(self, dispatch_id, room=A, content="回答原文"):
        return self.controller.post_lead_response(room, dispatch_id, content)

    def test_memos_wait_for_explicit_dispatch(self):
        memos = [self.controller.add_memo(A, text) for text in ("最初", "  二つ目  ", "@Codex")]
        state = self.controller.get_room_state(A)
        self.assertEqual(state["room"]["active_context_revision"], 0)
        self.assertEqual(state["dispatches"], [])
        self.assertEqual(state["reviews"], [])
        self.assertEqual(state["uncommitted_memos"], memos)
        self.assertEqual(self.controller.list_rooms()[0]["uncommitted_memo_count"], 3)
        self.assertEqual([m["draft_seq"] for m in memos], [1, 2, 3])
        self.assertTrue(all(m["committed_in_revision"] is None for m in memos))
        result = self.controller.commit_and_dispatch(A)
        snapshot = result["snapshot"]
        self.assertEqual(snapshot["memo_ids"], [m["memo_id"] for m in memos])
        self.assertEqual(snapshot["combined_text"], "最初\n  二つ目  \n@Codex")
        self.assertEqual((snapshot["room_id"], snapshot["target"], snapshot["up_to_draft_seq"]), (A, "neon", 3))
        state = self.controller.get_room_state(A)
        self.assertEqual(state["uncommitted_memos"], [])
        self.assertTrue(all(m["committed_in_revision"] == 1 for m in state["memos"]))
        self.assertEqual(state["room"]["last_delivered_draft_seq"], 3)
        self.assertEqual(snapshot["goal"], state["room"]["goal"])
        self.assertEqual(snapshot["constraints"], state["room"]["constraints"])

    def test_invalid_input_leaves_state_intact(self):
        before = self.controller.get_room_state(A)
        with self.assertRaises(KeyError):
            self.controller.get_room_state("missing")
        with self.assertRaises(ValueError):
            self.controller.add_memo(A, " \t\n ")
        with self.assertRaises(ValueError):
            self.controller.commit_and_dispatch(A, "unknown", "do not save")
        with self.assertRaisesRegex(ValueError, "^no uncommitted memos$"):
            self.controller.commit_and_dispatch(A)
        with self.assertRaises(ValueError):
            self.controller.set_connection_state(A, "neon", "reviewing")
        self.assertEqual(self.controller.get_room_state(A), before)

    def test_direct_codex_never_dispatches_neon_or_enqueues_review(self):
        job = self.send(target="codex")
        self.assertEqual(self.controller.get_dispatch(job)["kind"], "direct_codex")
        self.assertEqual(self.controller.list_pending_dispatches("neon"), [])
        result = self.post(job)
        self.assertEqual(result["artifact"]["speaker"], "codex")
        self.assertIsNone(result["auto_review_request"])
        state = self.controller.get_room_state(A)
        self.assertEqual([d["target"] for d in state["dispatches"]], ["codex"])
        self.assertEqual(state["reviews"], [])
        self.assertEqual(state["room"]["auto_review_count"], 0)

    def test_completed_answer_and_duplicate_events(self):
        job = self.send()
        answer = "  Exact\r\n本文\n"
        result = self.post(job, content=answer)
        artifact, review = result["artifact"], result["auto_review_request"]
        self.assertFalse(result["deduped"])
        self.assertEqual(artifact["content"], answer)
        self.assertEqual(review["status"], "queued")
        self.assertEqual(review["dedupe_key"], f"{A}:1:0:{artifact['artifact_id']}:codex:v1")
        duplicate = self.post(job, content="later replay")
        self.assertEqual(duplicate, {"artifact": artifact, "auto_review_request": None, "deduped": True})
        manual = self.controller.enqueue_manual_review_check(A, artifact["artifact_id"])
        self.assertEqual(manual, {"review": review, "created": False, "deduped": True})
        state = self.controller.get_room_state(A)
        self.assertEqual(state["artifacts"], [artifact])
        self.assertEqual(state["reviews"], [review])
        self.assertEqual(state["room"]["auto_review_count"], 1)
        self.assertEqual([e["event_type"] for e in state["audit_events"]],
                         ["event_received", "result_posted", "review_queued", "review_deduped"])

    def test_two_rounds_end_at_review_without_board_change_or_rebuttal(self):
        board = self.controller.get_room_state(A)["board"]
        for revision, status in enumerate(("reviewed_no_objection", "objection_raised"), start=1):
            with self.subTest(status=status):
                job = self.send(text=f"round {revision}")
                self.controller.mark_dispatch_running(job)
                self.post(job)
                review = self.controller.claim_next_review()
                self.assertEqual(review["context_revision"], revision)
                self.assertEqual(self.controller.get_room_state(A)["room"]["connection_state"]["codex"], "running")
                finished = self.controller.record_review_result(
                    review["request_id"], status, "要旨", "根拠", ["観測"], ["仮定"], "対象",
                    usage_observable={"tokens": 10},
                )
                self.assertEqual((finished["status"], finished["summary"], finished["rationale"]),
                                 (status, "要旨", "根拠"))
                self.assertEqual((finished["evidence"], finished["assumptions"], finished["target_claim"]),
                                 (["観測"], ["仮定"], "対象"))
                self.assertTrue(finished["is_simulated"])
                self.assertEqual(finished["usage_observable"], {"tokens": 10})
                state = self.controller.get_room_state(A)
                self.assertEqual(state["board"], board)
                self.assertEqual(state["room"]["board_revision"], 0)
                self.assertEqual(state["room"]["connection_state"]["codex"], "idle")
                self.assertEqual(len(state["dispatches"]), revision)
                self.assertEqual(self.controller.list_pending_dispatches(), [])
                self.assertIsNone(self.controller.claim_next_review())
        self.assertEqual(self.controller.list_rooms()[0]["pending_objections_count"], 1)

    def test_fifo_and_single_concurrent_review_across_rooms(self):
        first = self.post(self.send(B), B)["auto_review_request"]
        second = self.post(self.send(A))["auto_review_request"]
        claimed = self.controller.claim_next_review()
        self.assertEqual(claimed["request_id"], first["request_id"])
        self.assertEqual(claimed["status"], "reviewing")
        self.assertIsNone(self.controller.claim_next_review())
        self.assertEqual(self.controller.get_review(second["request_id"])["status"], "queued")
        with self.assertRaises(ValueError):
            self.controller.record_review_result(first["request_id"], "idle", "", "")
        self.controller.record_review_result(first["request_id"], "insufficient_evidence", "不明", "観測なし")
        self.assertEqual(self.controller.claim_next_review()["request_id"], second["request_id"])

    def test_context_revision_identifies_late_answer_and_objection(self):
        job = self.send()
        self.controller.mark_dispatch_running(job)
        draft = self.controller.add_memo(A, "r2用")
        self.assertIsNone(draft["committed_in_revision"])
        self.assertEqual(self.controller.get_room_state(A)["room"]["active_context_revision"], 1)
        self.controller.commit_and_dispatch(A)
        result = self.post(job)
        artifact = result["artifact"]
        self.assertTrue(artifact["is_stale"])
        self.assertFalse(artifact["accepted_into_current_view"])
        self.assertIn("stale_revision", artifact["isolation_reasons"])
        self.assertEqual(artifact["context_revision"], 1)
        # Stage A F10 / P1-3: Late stale answers are preserved in history but never enqueue new auto-reviews.
        self.assertIsNone(result["auto_review_request"])
        self.assertIsNone(self.controller.claim_next_review())
        rejected = self.controller.adopt_artifact(A, artifact["artifact_id"], "旧版")
        self.assertEqual(rejected, {"ok": False, "reason": "stale_artifact",
                                    "artifact_context_revision": 1, "current_context_revision": 2})
        state = self.controller.get_room_state(A)
        self.assertEqual(state["artifacts"], [artifact])
        self.assertEqual(state["reviews"], [])
        self.assertEqual(state["board"]["items"], [])

    def test_review_in_flight_across_new_context_and_queued_cancellation(self):
        first = self.post(self.send())["auto_review_request"]
        self.controller.claim_next_review()
        self.controller.add_memo(A, "追記")
        self.assertFalse(self.controller.get_review(first["request_id"])["is_stale"])
        second_job = self.controller.commit_and_dispatch(A)["dispatch"]["dispatch_id"]
        self.assertEqual(self.controller.get_review(first["request_id"])["status"], "reviewing")
        second = self.post(second_job)["auto_review_request"]
        late = self.controller.record_review_result(first["request_id"], "objection_raised", "r1", "r1根拠")
        self.assertTrue(late["is_stale"])
        self.send()
        self.assertEqual(self.controller.get_review(second["request_id"])["status"], "cancelled")
        self.assertIsNone(self.controller.claim_next_review())

    def test_board_revision_cancels_queued_and_marks_started_review_stale(self):
        result = self.post(self.send())
        artifact_id = result["artifact"]["artifact_id"]
        running = self.controller.claim_next_review()
        queued = self.controller.enqueue_manual_review_check(A, artifact_id, "other")["review"]
        mismatch = self.controller.adopt_artifact(A, artifact_id, "案", expected_board_revision=5)
        self.assertEqual(mismatch, {"ok": False, "reason": "board_revision_mismatch"})
        adopted = self.controller.adopt_artifact(A, artifact_id, "採択範囲", "一部分", 0)
        self.assertTrue(adopted["ok"])
        self.assertEqual(adopted["board"]["board_revision"], 1)
        record = adopted["board"]["adoption_records"][0]
        self.assertEqual(record["artifact_id"], artifact_id)
        self.assertEqual(adopted["item"]["adoption_id"], record["adoption_id"])
        self.assertEqual(adopted["item"]["content"], "一部分")
        self.assertEqual(self.controller.get_review(queued["request_id"])["status"], "cancelled")
        self.assertTrue(self.controller.get_review(running["request_id"])["is_stale"])
        late = self.controller.record_review_result(running["request_id"], "objection_raised", "旧ボード", "理由")
        self.assertTrue(late["is_stale"])
        self.assertEqual(self.controller.get_room_state(A)["board"], adopted["board"])
        self.assertEqual(self.controller.adopt_artifact(A, artifact_id, "再試行")["reason"], "stale_artifact")
        explicit = self.controller.adopt_artifact(A, artifact_id, "明示採択", allow_stale=True)
        self.assertEqual(explicit["board"]["board_revision"], 2)

    def test_rooms_keep_drafts_targets_results_and_positions(self):
        job_a = self.send(text="案件Aの入力")
        self.controller.mark_dispatch_running(job_a)
        self.controller.add_memo(A, "Aの次の下書き")
        job_b = self.send(B, "codex", "案件Bの入力")
        with self.assertRaises(ValueError):
            self.post(job_a, B)
        self.post(job_b, B)
        artifact_a = self.post(job_a)["artifact"]
        with self.assertRaises(ValueError):
            self.controller.adopt_artifact(B, artifact_a["artifact_id"], "Aの案")
        with self.assertRaises(ValueError):
            self.controller.enqueue_manual_review_check(B, artifact_a["artifact_id"])
        a, b = (self.controller.get_room_state(room) for room in (A, B))
        self.assertEqual([r["name"] for r in self.controller.list_rooms()], ["案件A", "案件B"])
        self.assertEqual([m["text"] for m in a["uncommitted_memos"]], ["Aの次の下書き"])
        self.assertEqual(b["uncommitted_memos"], [])
        for state, room, target in ((a, A, "neon"), (b, B, "codex")):
            for collection in ("artifacts", "dispatches", "memos", "snapshots", "reviews", "audit_events"):
                self.assertTrue(all(item["room_id"] == room for item in state[collection]))
            self.assertEqual(state["dispatches"][0]["target"], target)
            self.assertEqual(state["snapshots"][0]["target"], target)
            self.assertEqual(state["snapshots"][0]["combined_text"], f"{state['room']['name']}の入力")
            self.assertEqual(state["artifacts"][0]["speaker"], target)
        self.assertEqual(len(a["reviews"]), 1)
        self.assertEqual(b["reviews"], [])

    def test_stop_preserves_late_results_and_resume_never_resends(self):
        in_review = self.post(self.send())["auto_review_request"]["request_id"]
        self.controller.claim_next_review()
        running = self.send()
        self.controller.mark_dispatch_running(running)
        queued = self.send()
        review_job = self.send()
        queued_review = self.post(review_job)["auto_review_request"]["request_id"]
        stopped = self.controller.stop_room(A)
        self.assertEqual(stopped["in_flight_dispatch_ids"], [running])
        self.assertEqual(stopped["in_flight_review_ids"], [in_review])
        self.assertTrue(self.controller.get_review(in_review)["stop_requested"])
        self.assertTrue(self.controller.get_dispatch(running)["stop_requested"])
        self.assertEqual(self.controller.get_dispatch(queued)["status"], "stopped_before_start")
        self.assertEqual(self.controller.get_review(queued_review)["status"], "cancelled")
        rejected = self.controller.commit_and_dispatch(A, extra_text="停止中のメモ")
        self.assertEqual(rejected, {"ok": False, "reason": "owner_stop", "dispatch": None, "snapshot": None})
        with self.assertRaises(ValueError):
            self.controller.mark_dispatch_running(queued)
        result = self.post(running)
        self.assertTrue(result["artifact"]["arrived_after_stop"])
        self.assertIsNone(result["auto_review_request"])
        self.assertFalse(self.controller.enqueue_manual_review_check(A, result["artifact"]["artifact_id"])["created"])
        self.assertEqual(self.controller.list_pending_dispatches(), [])
        self.controller.resume_room(A)
        late = self.controller.record_review_result(in_review, "objection_raised", "遅着", "根拠")
        self.assertTrue(late["arrived_after_stop"])
        self.assertIsNone(self.controller.claim_next_review())
        self.assertEqual(self.controller.list_pending_dispatches(), [])
        state = self.controller.get_room_state(A)
        self.assertEqual(len(state["dispatches"]), 4)
        self.assertEqual(len(state["reviews"]), 2)
        self.assertEqual([m["text"] for m in state["uncommitted_memos"]], ["停止中のメモ"])
        self.assertTrue(self.controller.commit_and_dispatch(A)["ok"])

    def test_quota_errors_stop_only_affected_room_without_fallback(self):
        for source in ("explicit", "dispatch", "review"):
            with self.subTest(source=source):
                self.controller = MeetingController(self.path.with_name(source + ".json"))
                review = self.post(self.send())["auto_review_request"]
                self.controller.claim_next_review()
                job = self.send()
                self.controller.mark_dispatch_running(job)
                queued = self.send(target="codex")
                other = self.send(B)
                if source == "explicit":
                    self.controller.handle_quota_error(A, "simulator", "limit")
                elif source == "dispatch":
                    failure = self.controller.mark_dispatch_failed(job, "limit", is_quota_error=True)
                    self.assertEqual(failure["status"], "failed")
                else:
                    failed = self.controller.record_review_result(review["request_id"], "failed", "", "limit",
                                                                  is_quota_error=True)
                    self.assertEqual(failed["status"], "failed")
                state = self.controller.get_room_state(A)
                self.assertTrue(state["room"]["stopped"])
                self.assertTrue(state["room"]["quota_halted"])
                self.assertEqual(state["room"]["halt_reason"], "quota_exceeded:limit")
                self.assertEqual(self.controller.get_dispatch(queued)["status"], "stopped_before_start")
                self.assertEqual([d["dispatch_id"] for d in self.controller.list_pending_dispatches()], [other])
                self.assertEqual(len(state["dispatches"]), 3)
                self.assertEqual(len(state["reviews"]), 1)
                self.assertEqual(state["audit_events"][-1]["event_type"], "quota_halted")
                self.assertFalse(self.controller.commit_and_dispatch(A, extra_text="下書き")["ok"])

    def test_budget_is_persistent_and_room_local(self):
        path = self.path.with_name("limit.json")
        self.controller = MeetingController(path, max_auto_reviews_per_room=1)
        first = self.post(self.send())
        self.controller = MeetingController(path)
        second = self.post(self.send())
        self.assertIsNone(second["auto_review_request"])
        self.assertFalse(self.controller.enqueue_manual_review_check(A, second["artifact"]["artifact_id"])["created"])
        self.assertTrue(self.controller.enqueue_manual_review_check(A, first["artifact"]["artifact_id"])["deduped"])
        self.assertEqual(self.controller.get_room_state(A)["room"]["auto_review_count"], 1)
        self.assertIsNotNone(self.post(self.send(B), B)["auto_review_request"])

    def test_restart_restores_board_versions_history_and_pending_work(self):
        result = self.post(self.send())
        self.controller.adopt_artifact(A, result["artifact"]["artifact_id"], "決定")
        unknown = self.send()
        self.controller.mark_dispatch_failed(unknown, "no receipt", delivery_unknown=True)
        pending = self.send()
        self.controller.add_memo(A, "次の入力")
        self.post(self.send(B), B)
        active = self.controller.claim_next_review()
        snapshots = [self.controller.get_room_state(room) for room in (A, B)]
        reopened = MeetingController(self.path)
        self.assertEqual([reopened.get_room_state(room) for room in (A, B)], snapshots)
        self.assertEqual([d["dispatch_id"] for d in reopened.list_pending_dispatches()], [pending])
        self.assertEqual(reopened.get_dispatch(unknown)["status"], "delivery_unknown")
        self.assertEqual(reopened.get_review(active["request_id"])["status"], "reviewing")
        self.assertIsNone(reopened.claim_next_review())

    def test_concurrent_callbacks_and_workers_share_one_transaction_per_transition(self):
        controllers = [self.controller, MeetingController(self.path)]
        job = self.send()
        barrier = Barrier(2, timeout=10)

        def post(controller):
            barrier.wait()
            return controller.post_lead_response(A, job, "simultaneous")

        def claim(controller):
            barrier.wait()
            return controller.claim_next_review()

        with ThreadPoolExecutor(max_workers=2) as pool:
            answers = list(pool.map(post, controllers))
            self.assertCountEqual([answer["deduped"] for answer in answers], [True, False])
            self.post(self.send(B), B)
            claims = list(pool.map(claim, controllers))
        self.assertEqual(sum(review is not None for review in claims), 1)
        state = self.controller.get_room_state(A)
        self.assertEqual(len(state["artifacts"]), 1)
        self.assertEqual(len(state["reviews"]), 1)
        self.assertEqual(state["room"]["auto_review_count"], 1)

    def test_atomic_write_failure_rolls_back_answer_and_review_together(self):
        job = self.send()
        before = self.path.read_bytes()
        with patch("core.store.os.replace", side_effect=OSError("replace failed")):
            with self.assertRaises(OSError):
                self.post(job)
        self.assertEqual(self.path.read_bytes(), before)
        self.assertEqual(list(self.path.parent.glob("*.tmp")), [])
        self.assertEqual(self.controller.get_dispatch(job)["status"], "queued")
        self.assertIsNotNone(self.post(job)["auto_review_request"])

    def test_denied_temp_file_creation_preserves_draft_for_retry(self):
        draft = self.controller.add_memo(A, "未送信")
        with patch("core.store.os.open", side_effect=PermissionError("access denied")) as create:
            with self.assertRaises(PermissionError):
                self.controller.commit_and_dispatch(A)
        create.assert_called_once()
        state = self.controller.get_room_state(A)
        self.assertEqual(state["uncommitted_memos"], [draft])
        self.assertEqual(state["dispatches"], [])
        self.assertEqual(state["snapshots"], [])
        self.assertEqual(self.controller.commit_and_dispatch(A)["snapshot"]["context_revision"], 1)

    def test_connection_state_observations_and_audit_window(self):
        self.controller.set_connection_state(A, "neon", "idle", "connected")
        job = self.send()
        marked = self.controller.mark_dispatch_running(job, "host-time", metadata={"transport": "mock"})
        self.assertEqual(marked["metadata"], {"transport": "mock"})
        self.assertIsNone(marked["model_started_at"])
        state = self.controller.get_room_state(A)
        self.assertEqual(state["room"]["connection_state"]["neon"], "running")
        events = {event["event_type"]: event["payload"] for event in state["audit_events"]}
        self.assertEqual(events["host_accepted"]["observed_at"], "host-time")
        self.assertFalse(events["model_started"]["observed"])
        for index in range(101):
            self.controller.record_audit_event(B, "manual_actions", {"index": index})
        audit = self.controller.get_room_state(B)["audit_events"]
        self.assertEqual([event["payload"]["index"] for event in audit], list(range(1, 101)))

    def test_watch_silent_records_frozen_scene_snapshot_without_objection_count(self):
        job = self.send(text="初手構成案を相談したい")
        self.post(job, content="初手案です。次ターンで拡張案を検討します。")
        review = self.controller.claim_next_review()
        snap = {
            "frozen_at": "2026-11-29T00:00:00+00:00",
            "room_id": A,
            "context_revision": 1,
            "board_revision": 0,
            "disposition": "watch_silent",
            "scene_context": {"phase": "exploring", "focus": "初手構成案", "open_questions": ["拡張方式"]},
            "self_stance": {"why_silent_or_speak": "探索中なので黙る", "private_concern": "課金懸念", "trigger_hint": "具体化時"},
            "re_evaluation": {"prior_status": "none", "diff_from_prior": "初回"},
        }
        finished = self.controller.record_review_result(
            review["request_id"], "watch_silent", "様子見", "今は発言不要", ["観測"], ["仮定"], "対象",
            scene_snapshot=snap,
        )
        self.assertEqual(finished["status"], "watch_silent")
        self.assertEqual(finished["scene_snapshot"], snap)
        self.assertEqual(self.controller.list_rooms()[0]["pending_objections_count"], 0)


if __name__ == "__main__":
    unittest.main()
