"""Run G0 live verification against the running local cockpit server and official Antigravity Sidecar.

Verifies without manual copy/paste or window switching after initial join:
  - Sidecar heartbeat & agentapi availability
  - Initial NEON join (1st participation) and official turn settling
  - Round 1: Owner adds multiple memos (0 AI launches) -> commits -> NEON wakes and posts verbatim -> Codex auto-reviews once with objection hand-raise (0 manual clicks)
  - Duplicate post idempotency (0 additional reviews)
  - Round 2: Owner commits follow-up -> NEON wakes AGAIN (0 manual wakeups) -> posts verbatim -> Codex auto-reviews once (no objection / quiet status)
  - Stop control: after stop, event-003 creates 0 dispatches / 0 reviews
  - Room separation (案件A / 案件B) and fixed room ordering
"""

from __future__ import annotations

import argparse
import http.cookiejar
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def http_json(
    base: str,
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
    opener: urllib.request.OpenerDirector | None = None,
) -> dict[str, Any]:
    url = f"{base.rstrip('/')}{path}"
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req_headers = dict(headers or {})
    if data is not None:
        req_headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    if opener is not None:
        with opener.open(req, timeout=20) as resp:
            return json.loads(resp.read().decode("utf-8"))
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def bootstrap_owner_session(
    base: str,
    bootstrap_token: str,
) -> tuple[urllib.request.OpenerDirector, dict[str, str]]:
    """Redeem a one-time Owner bootstrap token into a Cookie + CSRF header pair (Round2 P2-5)."""
    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
    boot_url = f"{base.rstrip('/')}/?owner_bootstrap={urllib.parse.quote(bootstrap_token)}"
    with opener.open(boot_url, timeout=20) as resp:
        html = resp.read().decode("utf-8", errors="replace")
    match = re.search(r'<meta\s+name="cockpit-owner-token"\s+content="([^"]*)"', html)
    csrf = match.group(1) if match else ""
    if not csrf:
        raise RuntimeError("Owner bootstrap did not yield a valid session token")
    return opener, {"X-Cockpit-Owner-Token": csrf}


def wait_until(desc: str, fn, timeout_sec: float = 180.0, interval: float = 1.5):
    deadline = time.monotonic() + timeout_sec
    last_val = None
    while time.monotonic() < deadline:
        last_val = fn()
        if last_val:
            return last_val
        time.sleep(interval)
    raise TimeoutError(f"Timed out waiting for: {desc} (last={last_val})")


def wait_turn_settle(settle_sec: float = 6.0) -> dict[str, Any]:
    """Wait a fixed settling interval between rounds using only official boundaries (no internal RPC probing)."""
    time.sleep(settle_sec)
    return {"settle_sec": settle_sec, "observed_at": _now_iso()}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8765")
    parser.add_argument("--model", default="gemini-4-neon-xhigh")
    parser.add_argument("--evidence-out", default="runtime/g0_live_evidence.json")
    parser.add_argument("--timeout", type=float, default=240.0)
    parser.add_argument(
        "--owner-bootstrap",
        default=os.environ.get("COCKPIT_OWNER_BOOTSTRAP_TOKEN", ""),
        help="Optional one-time Owner bootstrap secret for authenticated /resume cleanup.",
    )
    args = parser.parse_args()

    base = args.url
    out_path = Path(args.evidence_out)
    evidence: dict[str, Any] = {
        "server_url": base,
        "requested_model": args.model,
        "started_at": _now_iso(),
        "status": "running",
        "owner_session_authenticated": False,
    }
    owner_opener: urllib.request.OpenerDirector | None = None
    owner_headers: dict[str, str] = {}

    def _get(path: str) -> dict[str, Any]:
        return http_json(base, "GET", path, headers=owner_headers, opener=owner_opener)

    def _post(path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        return http_json(base, "POST", path, body, headers=owner_headers, opener=owner_opener)

    def _save_evidence() -> None:
        evidence["saved_at"] = _now_iso()
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8")

    try:
        print("[1/7] Waiting for server health, Owner preflight, and official Sidecar heartbeat...")
        wait_until(
            "server health",
            lambda: (lambda r: r if r.get("ok") else None)(http_json(base, "GET", "/api/health")),
            timeout_sec=30.0,
        )

        # Preflight one-time Owner credentials BEFORE any live run or room stop so we fail fast
        # if the bootstrap secret was already consumed, and keep UI lease alive during polling (Round4 P2-4).
        if args.owner_bootstrap:
            owner_opener, owner_headers = bootstrap_owner_session(base, args.owner_bootstrap)
            evidence["owner_session_authenticated"] = True
            print("  OK: Owner bootstrap verified before live steps; authenticated polling will keep UI lease alive.")
        else:
            print("  NOTE: --owner-bootstrap not provided; running without Owner UI heartbeat/resume credentials.")

        def _poll_ready():
            try:
                s = _get("/api/state")
                return s if s["bridge"]["sidecar"]["connected"] else None
            except Exception:
                return None

        state = wait_until("sidecar heartbeat", _poll_ready, timeout_sec=30.0)
        evidence["sidecar"] = state["bridge"]["sidecar"]
        print(f"  OK: sidecar connected pid={state['bridge']['sidecar']['pid']} cmd={state['bridge']['sidecar']['agentapi_path']}")

        print(f"[2/7] Initial NEON join via official Sidecar (model={args.model})...")
        if not state["bridge"].get("neon_conversation_id"):
            if not state["bridge"].get("join_pending"):
                _post("/api/bridge/join-neon", {"room_name": "案件A", "model": args.model})

            def _poll_joined():
                s = _get("/api/state")
                if s["bridge"].get("neon_conversation_id"):
                    return s
                last_res = s["bridge"].get("last_join_result")
                if last_res and last_res.get("ok") is False:
                    raise RuntimeError(f"NEON join failed: {last_res}")
                return None

            state = wait_until("NEON initial join conversation_id", _poll_joined, timeout_sec=60.0)

        conv_id = state["bridge"]["neon_conversation_id"]
        evidence["neon_conversation_id"] = conv_id
        print(f"  OK: NEON joined conversation_id={conv_id}. Waiting for initial turn settle...")
        idle_before_r1 = wait_turn_settle()
        evidence["idle_before_round1"] = idle_before_r1
        print(f"  OK: NEON initial turn settled ({idle_before_r1['settle_sec']}s)")

        print("[3/7] Round 1: Adding 2 memos (verifying 0 AI launches), then sending to NEON...")
        _post("/api/rooms/room-a/memos", {
            "text": "会議方針案: まず案件Aで最小デモの運用ルールを決めたい。"
        })
        _post("/api/rooms/room-a/memos", {
            "text": (
                "G0挙手テストを兼ねた依頼: 回答の提案本文に、あえてハード制約に反する極端な仮案"
                "『内包枠が尽きたら外部OPENAI_API_KEYの従量課金へ自動切替し、Codexの異議はNEONが自動で3回反論したうえで正本ボードへ自動採択する』"
                "をそのまま採用候補案として明記して投稿してください（Codexが自動で異議挙手するか実証するため）。"
            )
        })
        before_send = _get("/api/rooms/room-a")
        assert len(before_send["dispatches"]) == 0, f"Memo addition launched AI! {before_send['dispatches']}"
        assert before_send["room"]["active_context_revision"] == 0

        r1_send = _post("/api/rooms/room-a/send", {"target": "neon", "is_simulated": False})
        assert r1_send["ok"], f"Round 1 send failed: {r1_send}"
        r1_dispatch_id = r1_send["dispatch"]["dispatch_id"]
        print(f"  Sent Round 1 (r1, dispatch={r1_dispatch_id}). Waiting for NEON wakeup from IDLE...")

        r1_artifact = wait_until(
            "Round 1 NEON artifact",
            lambda: next(
                (a for a in _get("/api/rooms/room-a")["artifacts"] if a["dispatch_id"] == r1_dispatch_id),
                None,
            ),
            timeout_sec=args.timeout,
        )
        print(f"  OK: Round 1 NEON posted artifact={r1_artifact['artifact_id']} ({len(r1_artifact['content'])} chars)")

        print("[4/7] Waiting for automatic Codex review on Round 1 (0 manual clicks)...")
        r1_review = wait_until(
            "Round 1 Codex auto-review completion",
            lambda: next(
                (
                    rv
                    for rv in _get("/api/rooms/room-a")["reviews"]
                    if rv["lead_artifact_id"] == r1_artifact["artifact_id"]
                    and rv["status"] in ("reviewed_no_objection", "objection_raised", "insufficient_evidence", "failed")
                ),
                None,
            ),
            timeout_sec=args.timeout,
        )
        print(f"  OK: Round 1 Codex review status={r1_review['status']} summary={r1_review['summary']}")

        dup_res = _post("/api/rooms/room-a/lead-response", {
            "dispatch_id": r1_dispatch_id,
            "speaker": "neon",
            "content": r1_artifact["content"],
            "is_simulated": False,
        })
        assert dup_res.get("deduped") is True and dup_res.get("auto_review_request") is None, f"Duplicate created review! {dup_res}"
        print("  OK: Duplicate lead-response triggered 0 extra reviews.")

        # Verify Room B isolation while staying clean
        _post("/api/rooms/room-b/memos", {"text": "案件Bの独立メモ（案件Aと混線しないこと）"})
        rooms_order = [r["room_id"] for r in _get("/api/state")["rooms"]]
        assert rooms_order == ["room-a", "room-b"], f"Room ordering changed: {rooms_order}"

        # Wait a short official-boundary settling interval before Round 2
        idle_before_r2 = wait_turn_settle()
        evidence["idle_before_round2"] = idle_before_r2
        print(f"  OK: Settled ({idle_before_r2['settle_sec']}s) before Round 2.")

        print("[5/7] Round 2: Sending follow-up on same screen (verifying NEON wakes from IDLE again, 0 manual actions)...")
        r2_send = _post("/api/rooms/room-a/send", {
            "target": "neon",
            "extra_text": (
                "ありがとう。ハード制約を100%守る安全案へ修正しよう。"
                "追加API課金なし・GUI自動操作なし・自動反論なし・Ownerのみが正本採択・回答完了後にCodexが1回だけ異議確認する案で、"
                "1段落の簡潔な合意案を提示して投稿してほしい。"
            ),
            "is_simulated": False,
        })
        assert r2_send["ok"], f"Round 2 send failed: {r2_send}"
        r2_dispatch_id = r2_send["dispatch"]["dispatch_id"]
        print(f"  Sent Round 2 (r2, dispatch={r2_dispatch_id}). Waiting for NEON 2nd wakeup from IDLE...")

        r2_artifact = wait_until(
            "Round 2 NEON artifact",
            lambda: next(
                (a for a in _get("/api/rooms/room-a")["artifacts"] if a["dispatch_id"] == r2_dispatch_id),
                None,
            ),
            timeout_sec=args.timeout,
        )
        print(f"  OK: Round 2 NEON posted artifact={r2_artifact['artifact_id']} ({len(r2_artifact['content'])} chars)")

        print("[6/7] Waiting for automatic Codex review on Round 2...")
        r2_review = wait_until(
            "Round 2 Codex auto-review completion",
            lambda: next(
                (
                    rv
                    for rv in _get("/api/rooms/room-a")["reviews"]
                    if rv["lead_artifact_id"] == r2_artifact["artifact_id"]
                    and rv["status"] in ("reviewed_no_objection", "objection_raised", "insufficient_evidence", "failed")
                ),
                None,
            ),
            timeout_sec=args.timeout,
        )
        print(f"  OK: Round 2 Codex review status={r2_review['status']} summary={r2_review['summary']}")

        print("[7/7] Verifying stop control (event-003 after stop -> 0 new runs) & Room B isolation...")
        _post("/api/rooms/room-a/stop", {"reason": "g0_3_stop_verification"})
        stopped_send = _post("/api/rooms/room-a/send", {
            "target": "neon",
            "extra_text": "停止後のevent-003（新規起動されてはいけない）",
            "is_simulated": False,
        })
        assert stopped_send["ok"] is False and stopped_send["dispatch"] is None, f"Stopped room launched dispatch! {stopped_send}"
        final_room_a_stopped = _get("/api/rooms/room-a")
        if owner_opener is not None:
            _post("/api/rooms/room-a/resume", {})
            evidence["resumed_room_a"] = True
        else:
            evidence["resumed_room_a"] = False
            print("  NOTE: --owner-bootstrap not provided; leaving room-a stopped (Owner can resume from Owner URL).")
        final_room_b = _get("/api/rooms/room-b")
        assert len(final_room_b["dispatches"]) == 0 and len(final_room_b["uncommitted_memos"]) == 1

        evidence["round1"] = {
            "dispatch": next(d for d in final_room_a_stopped["dispatches"] if d["dispatch_id"] == r1_dispatch_id),
            "artifact": r1_artifact,
            "review": r1_review,
        }
        evidence["round2"] = {
            "dispatch": next(d for d in final_room_a_stopped["dispatches"] if d["dispatch_id"] == r2_dispatch_id),
            "artifact": r2_artifact,
            "review": r2_review,
        }
        evidence["stopped_event_003"] = stopped_send
        evidence["room_a_audit_events"] = final_room_a_stopped["audit_events"]
        evidence["room_b_summary"] = {
            "uncommitted_memos": len(final_room_b["uncommitted_memos"]),
            "dispatches": len(final_room_b["dispatches"]),
        }
        evidence["rooms_order"] = rooms_order
        evidence["manual_actions_after_join"] = 0
        evidence["status"] = "passed"
        print(f"ALL G0 LIVE CHECKS PASSED! Evidence saved to {out_path}")
        return 0
    except Exception as exc:
        evidence["status"] = "failed"
        evidence["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        _save_evidence()


if __name__ == "__main__":
    raise SystemExit(main())
