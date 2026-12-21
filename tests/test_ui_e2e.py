"""Browser integration tests against the running, persistent local cockpit (Gate 2 v4 UI)."""

import base64
import os
import re
import time
import unittest
from pathlib import Path
from urllib.parse import quote, urlsplit
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright


BASE_URL = "http://127.0.0.1:8765"
CHROME = Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe")
EDGE = Path(r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe")
MEETING = "会議（NEON＋Codex確認）"
CODEX_ONLY = "Codexのみ（NEONは起動しません）"
# A 40 x 640 PNG.
PNG_BASE64 = (
    "iVBORw0KGgoAAAANSUhEUgAAACgAAAKACAAAAADLRWUbAAAAaElEQVR42u3KIQEAAAwCMPqnIhoVLi82"
    "vfQooiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiKoiiK"
    "oiiKoiiKoiiKoiiKoiiKoiiK4qc4q+8EZtjEf3oAAAAASUVORK5CYII="
)


class CockpitBrowserTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        browser_path = CHROME if CHROME.is_file() else EDGE
        if not browser_path.is_file():
            raise FileNotFoundError("Chrome and Edge executables are missing")
        playwright = sync_playwright().start()
        cls.addClassCleanup(playwright.stop)
        cls.browser = playwright.chromium.launch(executable_path=str(browser_path))
        cls.addClassCleanup(cls.browser.close)
        # Round2 P1-1: Redeem the one-time Owner bootstrap URL once for the test suite's Owner browser session.
        bootstrap_token = os.environ.get("COCKPIT_OWNER_BOOTSTRAP_TOKEN", "").strip()
        if not bootstrap_token:
            raise RuntimeError("COCKPIT_OWNER_BOOTSTRAP_TOKEN must be set to authenticate the Owner E2E browser session")
        boot_ctx = cls.browser.new_context(base_url=BASE_URL, service_workers="block")
        try:
            boot_page = boot_ctx.new_page()
            boot_page.goto(f"/?owner_bootstrap={quote(bootstrap_token)}")
            cls.owner_storage_state = boot_ctx.storage_state()
        finally:
            boot_ctx.close()

    def setUp(self):
        context = self.browser.new_context(
            base_url=BASE_URL, viewport={"width": 1280, "height": 800},
            color_scheme="dark", service_workers="block",
            storage_state=self.owner_storage_state,
        )
        self.addCleanup(context.close)
        self.api = context.request
        self.page = context.new_page()
        self.ui = self.page.get_by_test_id
        self.tag = f"E2E-{uuid4().hex[:10]}"
        self.posts = []
        self.blocked = []
        self.page_errors = []
        self.mock_room = None
        self.page.on("pageerror", lambda err: self.page_errors.append(str(err)))
        context.route("**/*", self.guard_browser_request)
        self.addCleanup(self.assertEqual, self.blocked, [])
        self.addCleanup(self.assertEqual, self.page_errors, [])
        self.assertTrue(self.api.get("/api/health").json()["ok"])
        self.page.goto("/")
        expect(self.ui("dest-label")).to_contain_text("案件A")
        self.owner_token = self.page.locator('meta[name="cockpit-owner-token"]').get_attribute("content") or ""
        self.assertTrue(self.owner_token and self.owner_token != "__COCKPIT_OWNER_TOKEN__")

    def guard_browser_request(self, route):
        request = route.request
        url = urlsplit(request.url)
        allowed = request.url.startswith(BASE_URL + "/") and request.method == "GET"
        if request.method == "POST":
            self.posts.append(url.path)
            if request.url.startswith(BASE_URL + "/") and url.path == "/api/settings/models":
                allowed = True
            elif self.mock_room and request.url.startswith(BASE_URL + "/") and re.fullmatch(
                rf"/api/rooms/{self.mock_room}/(send|memos|stop|resume)", url.path
            ):
                allowed = not url.path.endswith("/send") or request.post_data_json.get("is_simulated") is True
        if allowed:
            route.continue_()
        else:
            self.blocked.append((request.method, request.url))
            route.abort()

    def room(self, rid="room-a"):
        response = self.api.get(f"/api/rooms/{rid}")
        self.assertTrue(response.ok, response.text())
        return response.json()

    def post(self, rid, action, **data):
        if action in ("send", "lead-response"):
            data["is_simulated"] = True
        headers = {}
        if action in ("adopt", "resume", "resolve-delivery-unknown"):
            headers["X-Cockpit-Owner-Token"] = self.owner_token
        response = self.api.post(f"/api/rooms/{rid}/{action}", data=data, headers=headers)
        self.assertTrue(response.ok, response.text())
        return response.json()

    def send(self, text, rid="room-a"):
        result = self.post(rid, "send", target="neon", extra_text=text)
        self.assertTrue(result["ok"], result)
        self.assertIs(result["dispatch"]["is_simulated"], True)
        return result["dispatch"]

    def lead(self, job, content):
        return self.post(job["room_id"], "lead-response", dispatch_id=job["dispatch_id"],
                         speaker="neon", content=content)

    def open_audit_panel_in_settings(self):
        self.ui("open-settings-btn").click()
        expect(self.ui("settings-modal")).to_be_visible()
        details = self.page.locator("#auditDetails")
        if not details.evaluate("e => e.open"):
            details.locator("summary").click()

    def mock_mode(self, rid="room-a"):
        data = self.room(rid)
        active_live = [d["dispatch_id"] for d in data["dispatches"] if not d["is_simulated"]
                       and d["status"] in ("queued", "running", "delivery_unknown")]
        active_live += [r["request_id"] for r in data["reviews"] if not r["is_simulated"]
                        and r["status"] in ("queued", "reviewing")]
        self.assertFalse(active_live, f"{rid} has active live jobs: {active_live}")
        self.ui("open-settings-btn").click()
        expect(self.ui("settings-modal")).to_be_visible()
        self.ui("mode-mock-btn").click()
        expect(self.ui("mode-mock-btn")).to_have_class(re.compile(r"\bactive\b"))
        expect(self.ui("join-neon-btn")).to_be_visible()
        self.ui("close-settings-btn").click()
        expect(self.ui("settings-modal")).to_be_hidden()
        self.mock_room = rid

    def switch(self, rid, name):
        self.ui(f"room-btn-{rid}").click()
        expect(self.ui("header-room-name")).to_have_text(name)
        expect(self.ui("dest-label").locator(".dest-room")).to_have_text(name)

    def room_order(self):
        expect(self.ui("sidebar").locator("[data-room] .room-btn-left")).to_have_text(["案件A", "案件B"])

    def card(self, artifact):
        adopt = self.page.locator(f'[data-adopt-artifact="{artifact["artifact_id"]}"]')
        return self.ui("timeline").get_by_test_id("artifact-card").filter(has=adopt)

    def answer(self, job):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            for artifact in self.room(job["room_id"])["artifacts"]:
                if artifact["dispatch_id"] == job["dispatch_id"]:
                    self.assertIs(artifact["is_simulated"], True)
                    return artifact
            time.sleep(0.1)
        self.fail(f"No simulated answer for {job['dispatch_id']}")

    def check_destination(self, room, target):
        expect(self.ui("dest-label")).to_have_text(
            re.compile(rf"^{room}\s*›\s*{re.escape(target)}$")
        )

    def test_01_room_switch_queue_ime_and_clean_copy(self):
        self.room_order()
        source = self.api.get("/")
        self.assertTrue(source.ok)
        html_src = source.text()
        # Verify retired/jargon/awkward Japanese terms are completely absent from UI HTML & chrome
        for forbidden in ("追伸", "正本", "退役", "不変スナップショット"):
            self.assertNotIn(forbidden, html_src)
        for chrome_sel in ('[data-testid="sidebar"]', ".topbar", ".composer-wrap"):
            loc = self.page.locator(chrome_sel)
            for forbidden in ("追伸", "正本", "退役"):
                expect(loc).not_to_contain_text(forbidden, use_inner_text=True)

        # Right panel & settings modal start closed; top presence strip does not exist
        for name in ("board-drawer", "settings-modal"):
            expect(self.ui(name)).to_have_attribute("aria-hidden", "true")
            expect(self.ui(name)).to_be_hidden()
        self.assertEqual(self.page.locator("#presenceStrip").count(), 0)
        expect(self.ui("header-model-pill")).to_be_visible()

        self.mock_mode()
        expect(self.ui("target-neon-btn")).to_have_text(MEETING)
        expect(self.ui("target-codex-btn")).to_have_text("Codexのみ")
        self.check_destination("案件A", MEETING)
        self.ui("target-codex-btn").click()
        self.check_destination("案件A", CODEX_ONLY)
        self.ui("target-neon-btn").click()
        self.check_destination("案件A", MEETING)
        expect(self.ui("send-btn")).to_have_text("送信")
        start = self.room()
        start_b = self.room("room-b")
        message = f"{self.tag} 案件Aの質問"
        followup = f"{self.tag} 次の質問"
        draft = f"{self.tag} 案件Bの下書き"
        chat = self.ui("chat-input")
        chat.fill(message)
        chat.dispatch_event("compositionstart")
        chat.press("Enter")
        chat.dispatch_event("compositionend")
        self.assertEqual(chat.input_value().strip(), message)
        self.assertEqual(self.posts, [], "Enter during IME composition submitted a request")
        after_ime = self.room()
        for key in ("memos", "dispatches"):
            self.assertEqual(after_ime[key], start[key], key)

        chat.fill(message)
        with self.page.expect_response(BASE_URL + "/api/rooms/room-a/send") as sent:
            chat.press("Enter")
        job = sent.value.json()["dispatch"]
        self.assertEqual((job["target"], job["is_simulated"]), ("neon", True))
        switch_status = []

        def observe_room_switch(route):
            switch_status.extend(d["status"] for d in self.room()["dispatches"]
                                 if d["dispatch_id"] == job["dispatch_id"])
            route.continue_()

        self.page.route(BASE_URL + "/api/rooms/room-b", observe_room_switch, times=1)
        expect(self.ui("inflight-row")).to_contain_text("NEONが応答中…（続けて入力できます）")
        expect(self.ui("send-btn")).to_have_text("次に送る")
        chat.fill(followup)
        chat.press("Enter")
        queue = self.ui("followup-box")
        expect(queue).to_contain_text("送信待ち（1件）")
        expect(queue).to_contain_text(followup)
        self.switch("room-b", "案件B")
        self.assertIn(switch_status, (["queued"], ["running"]),
                      "Room switch did not overlap the simulated NEON dispatch")
        self.ui("target-codex-btn").click()
        self.check_destination("案件B", CODEX_ONLY)
        expect(chat).to_have_value("")
        expect(self.ui("timeline")).not_to_contain_text(self.tag)
        chat.fill(draft)
        artifact = self.answer(job)
        self.assertEqual(artifact["room_id"], "room-a")
        expect(self.card(artifact)).to_have_count(0)
        self.switch("room-a", "案件A")
        self.check_destination("案件A", MEETING)
        expect(chat).to_have_value("")
        expect(self.ui("owner-turn").filter(has_text=message)).to_have_count(1)
        expect(self.card(artifact).get_by_test_id("artifact-body")).to_contain_text(
            artifact["content"].splitlines()[0][:30]
        )
        expect(queue).to_contain_text(followup)
        expect(queue.get_by_test_id("send-followups-btn")).to_have_text("まとめて送信")
        expect(self.ui("send-btn")).to_have_text("送信")
        expect(self.ui("timeline")).not_to_contain_text(draft)
        self.assertEqual(len(self.room()["dispatches"]), len(start["dispatches"]) + 1)
        self.switch("room-b", "案件B")
        expect(chat).to_have_value(draft)
        self.check_destination("案件B", CODEX_ONLY)
        expect(self.card(artifact)).to_have_count(0)
        expect(self.ui("timeline")).not_to_contain_text(self.tag)
        end_b = self.room("room-b")
        for key in ("dispatches", "artifacts", "memos"):
            self.assertEqual(end_b[key], start_b[key], key)
        self.room_order()

    def test_02_stop_dedup_and_resume(self):
        self.mock_mode()
        rid = "room-a"
        state = self.room()
        reviewed = {r["lead_artifact_id"] for r in state["reviews"] if r["is_simulated"]
                    and r["status"] in ("reviewed_no_objection", "watch_silent", "objection_raised", "insufficient_evidence")}
        artifact = next((a for a in state["artifacts"]
                         if a["is_simulated"] and a["artifact_id"] in reviewed), None)
        if artifact is None:
            artifact = self.answer(self.send(self.tag + " 確認済み回答"))
            handup = self.page.locator(
                f'[data-testid="codex-handup-row"][data-lead-artifact="{artifact["artifact_id"]}"]'
            )
            quiet = self.card(artifact).get_by_test_id("review-ok")
            watch = self.card(artifact).get_by_test_id("review-watch")
            completed_review = quiet.or_(watch).or_(handup.get_by_test_id("handup-toggle"))
            expect(completed_review).to_be_visible(timeout=10000)
        state = self.room()
        reviews = [r["request_id"] for r in state["reviews"]]
        review_count = f"自動確認 {state['room']['auto_review_count']}/{state['room']['max_auto_reviews']}"

        def check_review_count():
            self.open_audit_panel_in_settings()
            expect(self.page.locator("#internalStatsLine")).to_contain_text(review_count)
            self.ui("close-settings-btn").click()

        check_review_count()
        replay = self.post(rid, "lead-response", dispatch_id=artifact["dispatch_id"],
                           content=artifact["content"], speaker="neon")
        self.assertTrue(replay["deduped"])
        self.assertIsNone(replay["auto_review_request"])
        self.assertEqual([r["request_id"] for r in self.room()["reviews"]], reviews)

        first = self.send(self.tag + " 先行")
        queued = self.send(self.tag + " 停止対象")
        expected_ids = {d["dispatch_id"] for d in state["dispatches"]} | {
            first["dispatch_id"], queued["dispatch_id"]
        }
        self.ui("stop-btn").click()
        self.addCleanup(self.resume_if_test_stopped_room)
        expect(self.ui("halt-banner")).to_be_visible()
        expect(self.ui("send-btn")).to_be_disabled()
        self.assertEqual({d["dispatch_id"] for d in self.room()["dispatches"]}, expected_ids)
        denied = self.post(rid, "send", extra_text=self.tag + " 停止中", target="neon")
        self.assertIs(denied["ok"], False)
        self.assertIsNone(denied["dispatch"])
        replay = self.post(rid, "lead-response", dispatch_id=artifact["dispatch_id"],
                           content=artifact["content"], speaker="neon")
        self.assertIs(replay["deduped"], True)
        self.assertIsNone(replay["auto_review_request"])
        self.assertEqual(replay["artifact"]["artifact_id"], artifact["artifact_id"])
        check_review_count()
        stopped = self.room()
        self.assertTrue(stopped["room"]["stopped"])
        self.assertEqual(next(d["status"] for d in stopped["dispatches"]
                              if d["dispatch_id"] == queued["dispatch_id"]), "stopped_before_start")
        self.ui("resume-btn").click()
        expect(self.ui("halt-banner")).to_be_hidden()
        expect(self.ui("send-btn")).to_be_enabled()
        for _ in range(2):
            self.page.wait_for_event("response", predicate=lambda r: r.url == BASE_URL + "/api/rooms/room-a")
        final = self.room()
        self.assertFalse(final["room"]["stopped"])
        self.assertEqual({d["dispatch_id"] for d in final["dispatches"]}, expected_ids)
        self.assertEqual([r["request_id"] for r in final["reviews"]], reviews)
        job = next(d for d in final["dispatches"] if d["dispatch_id"] == queued["dispatch_id"])
        self.assertEqual(job["status"], "stopped_before_start")
        self.assertFalse(any(a["dispatch_id"] == job["dispatch_id"] for a in final["artifacts"]))
        stop_event = max(i for i, e in enumerate(final["audit_events"]) if e["event_type"] == "room_stopped")
        self.assertEqual([e for e in final["audit_events"][stop_event + 1:]
                          if e["event_type"] in ("event_received", "model_started", "review_queued")], [])
        check_review_count()

    def resume_if_test_stopped_room(self):
        if self.room()["room"]["stopped"]:
            self.post("room-a", "resume")

    def test_03_stale_answer_and_cancel_adoption(self):
        self.mock_mode()
        original = self.room()["board"]
        self.ui("toggle-board-btn").click()
        drawer = self.ui("board-drawer")
        items = drawer.locator(".board-item")

        def check_board():
            expect(drawer).to_be_visible()
            expect(items).to_have_count(len(original["items"]))
            self.open_audit_panel_in_settings()
            expect(self.page.locator("#internalStatsLine")).to_contain_text(
                f"決定版 b{original['board_revision']} /"
            )
            self.ui("close-settings-btn").click()
            self.assertEqual(self.room()["board"], original)

        check_board()
        old = self.send(self.tag + " 変更前")
        new = self.send(self.tag + " 変更後")
        self.assertEqual(new["context_revision"], old["context_revision"] + 1)
        result = self.lead(old, self.tag + " 旧前提への遅着回答")
        self.assertIs(result["deduped"], False)
        artifact = result["artifact"]
        self.assertTrue(artifact["is_stale"])
        card = self.card(artifact)
        notice = card.get_by_test_id("stale-notice")
        expect(notice).to_contain_text("ひとつ前の前提での回答")
        expect(notice).to_be_visible()
        self.assertLess(notice.evaluate("e => parseFloat(getComputedStyle(e).fontSize)"),
                        card.get_by_test_id("artifact-body").evaluate("e => parseFloat(getComputedStyle(e).fontSize)"))
        check_board()
        dialogs = []

        def cancel(dialog):
            dialogs.append((dialog.type, dialog.message))
            dialog.dismiss()

        self.page.on("dialog", cancel)
        card.get_by_test_id("adopt-btn").click()
        self.assertEqual(len(dialogs), 1, dialogs)
        self.assertEqual(dialogs[0][0], "confirm")
        self.assertIn("決まったこと", dialogs[0][1])
        self.assertNotIn("/api/rooms/room-a/adopt", self.posts)
        check_board()
        # Round2 P1-1: An independent browser context without Owner bootstrap receives NO token and gets 403 on Owner actions.
        viewer_ctx = self.browser.new_context(base_url=BASE_URL, service_workers="block")
        try:
            viewer_page = viewer_ctx.new_page()
            viewer_page.goto("/")
            viewer_tok = viewer_page.locator('meta[name="cockpit-owner-token"]').get_attribute("content") or ""
            self.assertEqual(viewer_tok, "")
            viewer_adopt = viewer_ctx.request.post(
                "/api/rooms/room-a/adopt",
                data={"artifact_id": artifact["artifact_id"], "allow_stale": True},
            )
            self.assertEqual(viewer_adopt.status, 403)
            self.assertEqual(viewer_adopt.json()["reason"], "owner_only")
            viewer_resume = viewer_ctx.request.post("/api/rooms/room-a/resume", data={})
            self.assertEqual(viewer_resume.status, 403)
            self.assertEqual(viewer_resume.json()["reason"], "owner_only")
        finally:
            viewer_ctx.close()

        unauth_adopt = self.api.post(
            "/api/rooms/room-a/adopt",
            data={"artifact_id": artifact["artifact_id"], "allow_stale": True},
        )
        self.assertEqual(unauth_adopt.status, 403)
        self.assertEqual(unauth_adopt.json()["reason"], "owner_only")
        refused = self.post("room-a", "adopt", artifact_id=artifact["artifact_id"],
                            allow_stale=False, expected_board_revision=original["board_revision"])
        self.assertEqual((refused["ok"], refused["reason"]), (False, "stale_artifact"))
        check_board()

    def test_04_v4_minimal_reactions_140lead_and_right_panel(self):
        diagram = "\n".join(["graph TD"] + [f"N{i} --> N{i + 1}" for i in range(12)])
        image_src = "data:image/png;base64," + PNG_BASE64
        long_markdown = (
            "先頭140字以内の結論です。中央はこの短いリードだけでテンポよく読めます。\n\n"
            "### 詳細手順\n**確認事項**\n- 一件目\n- 二件目\n"
            "```text\nhello()\n```\n"
            f"```mermaid\n{diagram}\n```\n![タイムライン画像]({image_src})"
        )
        rationale = "自動追加する案と Owner 決定のルールが衝突します。"
        evidence = ["決まったこと #2: 決定事項への追加は Owner のみ"]
        data = self.room("room-b")
        data.update(memos=[], uncommitted_memos=[], snapshots=[], dispatches=[], artifacts=[], reviews=[])
        turns = [
            ("neon", "短い回答です。140字以内で完結しています。"),
            ("neon", long_markdown),
            ("neon", "様子見の初手案です。\n\n詳しい根拠は2段落目に書いています。"),
            ("neon", "裏で静かに聴取中の回答です。"),
            ("codex", "Codex の単独回答です。"),
        ]
        for revision, (speaker, content) in enumerate(turns, start=1):
            dispatch_id = f"dispatch-{revision}"
            data["snapshots"].append(dict(context_revision=revision, target=speaker,
                                          combined_text=f"表示検証の質問 {revision}"))
            data["dispatches"].append(dict(context_revision=revision, dispatch_id=dispatch_id,
                                           target=speaker, status="completed", is_simulated=True))
            data["artifacts"].append(dict(dispatch_id=dispatch_id, artifact_id=f"answer-{revision}",
                                          speaker=speaker, content=content, is_simulated=True))
        data["reviews"] = [
            dict(request_id="rev-nod", lead_artifact_id="answer-1", context_revision=1, status="reviewed_no_objection",
                 summary="問題なし", rationale="ルールに沿っています。", is_simulated=True),
            dict(
                request_id="rev-obj", lead_artifact_id="answer-2", context_revision=2, status="objection_raised",
                summary="ルール衝突の指摘", rationale=rationale, evidence=evidence, assumptions=["仮置き意図"],
                target_claim="自動追加案", is_simulated=True,
                scene_snapshot=dict(
                    scene_context=dict(phase="narrowing", focus="案Bの比較"),
                    self_stance=dict(why_silent_or_speak="ルール抵触のため挙手", private_concern="誤採択リスク", trigger_hint="撤回で解消"),
                    re_evaluation=dict(prior_status="triggered", diff_from_prior="Turn 1 の気掛かりが具体化"),
                ),
            ),
            dict(
                request_id="rev-watch", lead_artifact_id="answer-3", context_revision=3, status="watch_silent",
                summary="様子見メモ", rationale="現時点では発言せず見守ります。", is_simulated=True,
                scene_snapshot=dict(
                    scene_context=dict(phase="exploring", focus="初手案の探索"),
                    self_stance=dict(why_silent_or_speak="探索を止めないため沈黙", private_concern="拡張時の課金懸念", trigger_hint="課金切替時に挙手"),
                    re_evaluation=dict(prior_status="none", diff_from_prior="初回断面"),
                ),
            ),
            dict(request_id="rev-listen", lead_artifact_id="answer-4", context_revision=4, status="reviewing", is_simulated=True),
        ]

        def serve_display_room(route):
            if route.request.method == "GET":
                route.fulfill(json=data)
            else:
                route.continue_()

        self.page.route(BASE_URL + "/api/rooms/room-b", serve_display_room)
        self.switch("room-b", "案件B")
        timeline = self.ui("timeline")
        short_card, long_card, watch_card, listen_card, direct_card = [self.card(a) for a in data["artifacts"]]

        # 1. Short turn has NO "続きを読む", long turn HAS "続きを読む" and inline toggle works
        expect(short_card.get_by_test_id("read-more-btn")).to_have_count(0)
        expect(long_card.get_by_test_id("read-more-btn")).to_have_text("続きを読む ▾")
        expect(long_card.get_by_test_id("inline-rest-body")).to_have_count(0)
        long_card.get_by_test_id("read-more-btn").click()
        expect(long_card.get_by_test_id("inline-rest-body")).to_be_visible()
        expect(long_card.get_by_test_id("read-more-btn")).to_have_text("折りたたむ ▴")
        long_card.get_by_test_id("read-more-btn").click()
        expect(long_card.get_by_test_id("inline-rest-body")).to_have_count(0)

        # 2. Slack-style emoji-only quiet reactions (😌 / 👀 / static 👂); listening does NOT change send button
        expect(short_card.get_by_test_id("review-ok")).to_have_text("😌")
        expect(watch_card.get_by_test_id("review-watch")).to_have_text("👀")
        expect(listen_card.get_by_test_id("review-listening")).to_have_text("👂")
        expect(self.ui("send-btn")).to_have_text("送信")

        # 3. Clicking 👀 opens right panel with "今の見立て" + "当時のメモ" (no jargon)
        drawer = self.ui("board-drawer")
        preview = self.ui("aux-preview-body")
        expect(drawer).to_be_hidden()
        watch_card.get_by_test_id("review-watch").click()
        expect(drawer).to_be_visible()
        expect(preview).to_contain_text("今の見立て")
        expect(preview).to_contain_text("当時のメモ")
        expect(preview).to_contain_text("拡張時の課金懸念")

        # 4. Clicking ✋ handup row opens right panel with objection details (no narrow inner box in timeline)
        handup = timeline.locator('[data-testid="codex-handup-row"][data-lead-artifact="answer-2"]')
        handup.get_by_test_id("handup-toggle").click()
        expect(preview).to_contain_text(rationale)
        expect(preview).to_contain_text("Turn 1 の気掛かりが具体化")

        # 5. Clicking compact image/diagram chips opens right panel cleanly
        long_card.get_by_test_id("timeline-media-chip").click()
        img = preview.get_by_role("img", name="タイムライン画像")
        expect(img).to_have_attribute("src", image_src)
        expect(img).to_have_js_property("naturalHeight", 640)
        long_card.get_by_test_id("timeline-mermaid-chip").click()
        expect(preview.locator(".aux-preview-code")).to_have_text(diagram)

        # 6. Board tab ("決まったこと") and close toggle
        self.ui("aux-tab-board").click()
        expect(drawer.get_by_text("決まったこと（案件B / Owner が残した内容のみ）")).to_be_visible()
        self.ui("close-board-btn").click()
        expect(drawer).to_be_hidden()

        # 7. Model settings modal & Codex effort update (restored afterwards)
        orig_effort = self.api.get("/api/state").json()["bridge"]["codex"]["reasoning_effort"]
        self.ui("header-model-pill").click()
        expect(self.ui("settings-modal")).to_be_visible()
        with self.page.expect_response(BASE_URL + "/api/settings/models"):
            self.ui("codex-effort-select").select_option("high")
        expect(self.ui("header-model-pill")).to_contain_text("(high)")
        with self.page.expect_response(BASE_URL + "/api/settings/models"):
            self.ui("codex-effort-select").select_option(orig_effort)
        self.ui("close-settings-btn").click()

        # 8. Input auto-grow & no horizontal overflow
        chat = self.ui("chat-input")
        initial_h = chat.bounding_box()["height"]
        self.assertGreaterEqual(initial_h, 60)
        chat.fill("\n".join(f"入力行 {i}" for i in range(15)))
        grown_h = chat.bounding_box()["height"]
        self.assertGreater(grown_h, initial_h)
        self.assertLessEqual(grown_h, 240)
        chat.fill("")
        self.assertAlmostEqual(chat.bounding_box()["height"], initial_h, delta=2)

        # Attachment chip strip
        self.ui("image-file-input").set_input_files(
            {"name": "添付.png", "mimeType": "image/png", "buffer": base64.b64decode(PNG_BASE64)}
        )
        strip = self.ui("attachment-strip")
        expect(strip.get_by_test_id("attachment-chip")).to_be_visible()
        self.assertLessEqual(strip.bounding_box()["height"], 52)
        self.assert_no_horizontal_overflow()

        # 9. Round2 P2-1: UI disconnect hold (without stopped/quota_halted) displays the Resume button & hold banner.
        data["room"]["stopped"] = False
        data["room"]["quota_halted"] = False
        data["room"]["ui_disconnected_hold"] = True
        expect(self.ui("resume-btn")).to_be_visible(timeout=5000)
        expect(self.ui("halt-banner")).to_be_visible()
        expect(self.ui("halt-banner")).to_contain_text("画面の接続が一時的に切れたため自動確認を保留中です")

    def assert_no_horizontal_overflow(self):
        widths = self.page.evaluate("""() => [document.documentElement, document.body,
            document.querySelector('[data-testid="timeline"]')].map(e => [e.scrollWidth, e.clientWidth])""")
        for scroll_width, client_width in widths:
            self.assertLessEqual(scroll_width, client_width + 2, widths)


if __name__ == "__main__":
    unittest.main(verbosity=2)
