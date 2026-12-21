"""Official Antigravity App Sidecar bridge for waking and messaging NEON via `agentapi`.

This script is launched and managed by Antigravity App under:
  ~/.gemini/config/sidecars/ai-meeting-cockpit-bridge/sidecar.json
No internal RPC probing or CSRF scraping is performed; only the official `agentapi`
entrypoint provided to Antigravity Sidecars is used.

Stage A Safety Guarantees:
  - F06 (Room Isolation): Each room lazily creates and uses its own dedicated NEON
    conversation (`agentapi new-conversation`) instead of sharing one global session.
  - F07 (Delivery Unknown): Any ambiguous non-zero failure or timeout on `send-message`
    or `new-conversation` defaults to `delivery_unknown=True` (no blind auto-retry).

Windows note:
  `agentapi.bat` expands `%*` via cmd.exe, which truncates multi-line arguments at the
  first newline. To guarantee lossless delivery on Windows:
    1. Prefer `ANTIGRAVITY_AGENTAPI_EXE` (`language_server.exe agentapi ...`) directly
       when provided by Antigravity, falling back to `agentapi` on PATH.
    2. Write full structured turn briefs to `runtime/dispatch_<id>.md` and pass a
       single-line, newline-free prompt to `agentapi`.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SERVER_URL = os.environ.get("COCKPIT_SERVER_URL", "http://127.0.0.1:8765").rstrip("/")
POLL_INTERVAL = float(os.environ.get("COCKPIT_POLL_INTERVAL", "1.0"))
REPO_ROOT = Path(os.environ.get("COCKPIT_REPO_ROOT") or Path(__file__).resolve().parent.parent)
NEON_POST_SCRIPT = REPO_ROOT / "app" / "neon_post.py"
PYTHON_EXE = os.environ.get("COCKPIT_PYTHON_EXE", sys.executable)

UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)

# F05 / P2-4 / Round4 P1-1: Strip pay-as-you-go API keys AND Owner bootstrap secret from agentapi env.
STRIPPED_API_KEY_VARS = (
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_BASE_URL",
    "OPENAI_API_BASE",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "ANTHROPIC_API_KEY",
    "COCKPIT_OWNER_BOOTSTRAP_TOKEN",
)


class AgentApiSpawnError(RuntimeError):
    """Raised ONLY when agentapi could not be launched at all (definitively unsent; P1-5)."""


def build_isolated_sidecar_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    """Return a clean subprocess env preserving Antigravity sidecar vars while stripping pay-as-you-go API keys."""
    env = dict(os.environ if base_env is None else base_env)
    for var in STRIPPED_API_KEY_VARS:
        env.pop(var, None)
    return env


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _log(msg: str) -> None:
    print(f"[cockpit-sidecar {_now_iso()}] {msg}", flush=True)


def _resolve_agentapi_cmd() -> list[str] | None:
    """Resolve official agentapi invocation without shell .bat truncation when possible."""
    direct_exe = os.environ.get("ANTIGRAVITY_AGENTAPI_EXE")
    if direct_exe and Path(direct_exe).is_file():
        return [direct_exe, "agentapi"]

    found = shutil.which("agentapi")
    if found:
        return [found]

    candidate = Path.home() / ".gemini" / "antigravity" / "bin" / "agentapi.bat"
    if candidate.is_file():
        return [str(candidate)]
    return None


def _http_json(method: str, path: str, payload: dict[str, Any] | None = None, timeout: float = 10.0) -> dict[str, Any]:
    url = f"{SERVER_URL}{path}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json; charset=utf-8"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw.strip() else {}


def _run_agentapi(args: list[str], timeout: int = 30) -> tuple[int, str, str]:
    base_cmd = _resolve_agentapi_cmd()
    if not base_cmd:
        raise AgentApiSpawnError("agentapi executable not found")
    cmd = [*base_cmd, *args]
    env = build_isolated_sidecar_env()
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env=env,
        )
    except OSError as exc:
        raise AgentApiSpawnError(f"failed to launch agentapi: {exc}") from exc
    return proc.returncode, proc.stdout, proc.stderr


def _extract_conversation_id(output: str) -> str | None:
    try:
        parsed = json.loads(output)
        if isinstance(parsed, dict):
            for key in ("conversationId", "conversation_id", "id"):
                val = parsed.get(key)
                if isinstance(val, str) and UUID_RE.search(val):
                    return UUID_RE.search(val).group(0)
            for nested_key in ("response", "conversation", "newConversation"):
                nested = parsed.get(nested_key)
                if isinstance(nested, dict):
                    res = _extract_conversation_id(json.dumps(nested))
                    if res:
                        return res
    except json.JSONDecodeError:
        pass
    match = UUID_RE.search(output or "")
    return match.group(0) if match else None


def _sanitize_single_line(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _build_join_prompt(room_name: str, room_id: str) -> str:
    return _sanitize_single_line(
        f"【複数AI会議コックピット 初回参加】あなたは会議画面({SERVER_URL})の部屋「{room_name}」(`{room_id}`)専属の主担当NEONです。"
        "この初回メッセージではツールやコマンドを一切実行せず、テキストのみで"
        "「会議への参加準備が完了しました。待機します。」とだけ短く返答して即座に待機(idle)に入ってください。"
        "以後の新着依頼では指定される runtime/dispatch_<id>.md を読み、記載手順どおりに回答原文を投稿してください。"
    )


def _write_dispatch_brief(task: dict[str, Any]) -> Path:
    room_id = task["room_id"]
    room_name = task["room_name"]
    dispatch_id = task["dispatch_id"]
    ctx_rev = task["context_revision"]
    board_rev = task["board_revision"]
    goal = task.get("goal", "")
    constraints = task.get("constraints", [])
    board_items = task.get("board_items", [])
    recent_turns = task.get("recent_turns", [])
    recent_reviews = task.get("recent_reviews", [])
    snapshot_text = task.get("snapshot_text", "")
    submitted_actor = str(task.get("submitted_actor") or "local_user")
    input_heading = (
        f"## 今回の Owner 確定入力（認証済み） (r{ctx_rev})"
        if submitted_actor == "owner"
        else f"## 今回のローカル会議入力（未認証ローカル送信） (r{ctx_rev})"
    )

    task_epoch = task.get("room_epoch")
    task_sim = bool(task.get("is_simulated", False))

    def _allowed_context_record(rec: dict[str, Any]) -> bool:
        if rec.get("accepted_into_current_view") is False:
            return False
        if rec.get("arrived_after_stop"):
            return False
        if rec.get("isolation_reasons"):
            return False
        if task_epoch is not None and "room_epoch" in rec and int(rec["room_epoch"]) != int(task_epoch):
            return False
        if "is_simulated" in rec and bool(rec["is_simulated"]) != task_sim:
            return False
        return True

    safe_turns = [t for t in recent_turns if isinstance(t, dict) and _allowed_context_record(t)]
    safe_reviews = [r for r in recent_reviews if isinstance(r, dict) and _allowed_context_record(r)]

    constraints_block = "\n".join(f"- {c}" for c in constraints) or "- 特になし"
    board_block = (
        "\n".join(f"- [{it.get('title', '決定事項')}] {it.get('content', '')}" for it in board_items)
        or "- (まだ決まったことはありません)"
    )
    history_block = (
        "\n".join(
            f"- [{t.get('speaker', '?')} r{t.get('context_revision', '?')}] {str(t.get('content', ''))[:260]}"
            for t in safe_turns[-4:]
        )
        or "- (これが最初のやり取りです)"
    )
    review_icons = {
        "objection_raised": "✋ 指摘",
        "watch_silent": "👀 様子見",
        "reviewed_no_objection": "😌 うなずき",
        "insufficient_evidence": "❓ 根拠不足",
    }
    reviews_block = (
        "\n".join(
            f"- [r{r.get('context_revision', '?')} {review_icons.get(r.get('status', ''), r.get('status', ''))}] "
            f"{str(r.get('summary', ''))[:180]}"
            for r in safe_reviews[-4:]
        )
        or "- (まだ確認反応はありません)"
    )

    # P1-1: Render delivered FACT reality injections, Owner signals, and resurfaced cores into NEON's actual brief.
    delib_ctx = task.get("deliberation_context") if isinstance(task.get("deliberation_context"), dict) else {}
    delib_facts = delib_ctx.get("facts") or []
    facts_block = (
        "\n".join(
            f"- [{f.get('artifact_kind', 'fact')}] {f.get('title', '')} "
            f"(出典: {f.get('source_ref') or '現物'}, sha256:{str(f.get('content_sha256') or '')[:12]})\n"
            f"  {str(f.get('excerpt', ''))[:500]}"
            for f in delib_facts[-5:]
        )
        or "- (外部現物の割り込みはありません)"
    )
    delib_signals = delib_ctx.get("owner_signals") or []
    signals_block = (
        "\n".join(
            f"- [{s.get('signal_kind', '')}] {str(s.get('note', ''))[:240] or '(メモなし)'}"
            for s in delib_signals[-5:]
        )
        or "- (特段の直近サインはありません)"
    )
    delib_objections = delib_ctx.get("recent_objections") or []
    objections_block = (
        "\n".join(
            f"- [異議 {o.get('actor_id', 'codex')}] {str(o.get('summary', ''))[:300]}"
            for o in delib_objections[-4:]
        )
        or "- (未解消の異種指摘はありません)"
    )
    delib_resurfaced = delib_ctx.get("resurfaced_fragments") or []
    resurfaced_block = (
        "\n".join(
            f"- [{r.get('layer', '')}] {str(r.get('summary', ''))[:160]} (再浮上 {r.get('resurface_count', 0)}回)"
            for r in delib_resurfaced[:4]
        )
        or "- (再浮上した過去論点はありません)"
    )

    runtime_dir = REPO_ROOT / "runtime"
    runtime_dir.mkdir(parents=True, exist_ok=True)
    brief_path = runtime_dir / f"dispatch_{dispatch_id}.md"
    reply_path = runtime_dir / f"neon_reply_{dispatch_id}.txt"
    post_cmd = (
        f'& "{PYTHON_EXE}" "{NEON_POST_SCRIPT}" '
        f'--url "{SERVER_URL}" --room "{room_id}" --dispatch "{dispatch_id}" '
        f'--text-file "{reply_path}"'
    )

    brief_content = (
        f"# 複数AI会議コックピット 新着依頼\n\n"
        f"- 部屋: {room_name} (`{room_id}`)\n"
        f"- 版: 入力 `r{ctx_rev}` / 決まったこと版 `b{board_rev}`\n"
        f"- Dispatch ID: `{dispatch_id}`\n\n"
        f"## 目的\n{goal}\n\n"
        f"## 守るべき制約\n{constraints_block}\n\n"
        f"## 決まったこと (b{board_rev})\n{board_block}\n\n"
        f"## 外部の現物・事実 (FACT)\n{facts_block}\n\n"
        f"## 直近の Owner サイン (OWNER)\n{signals_block}\n\n"
        f"## 直近の異種モデル指摘 (CROSS_AUDIT)\n{objections_block}\n\n"
        f"## 再浮上した過去論点\n{resurfaced_block}\n\n"
        f"## 直近の会議の流れ\n{history_block}\n\n"
        f"## 直近の Codex の反応\n{reviews_block}\n\n"
        f"{input_heading}\n{snapshot_text}\n\n"
        f"## 回答スタイル（重要）\n"
        f"- **最初の1段落（140字程度）だけで結論・要点・一言会話が成立する**ように書き始めてください。\n"
        f"- 詳しい根拠・手順・図解が必要な場合だけ、空行を挟んで2段落目以降に続けてください。\n\n"
        f"## 必須手順（この手順をそのまま実行してください）\n"
        f"1. あなたの回答本文（日本語、上記スタイル準拠）を UTF-8 で `{reply_path}` に書き出す（`write_file` で `Overwrite=true` 推奨）。\n"
        f"2. 次の PowerShell コマンドを実行して回答原文を会議画面へ直接投稿する:\n"
        f"   ```powershell\n   {post_cmd}\n   ```\n"
        f"3. 投稿が exit 0 で完了したら、この会話側にも「投稿しました (dispatch={dispatch_id})」と1行だけ返して即座にターンを終了し待機(idle)へ戻る。\n"
        f"4. Codex自動確認は会議サーバー側が起動するため、あなたからCodexを呼ばない。\n"
        f"5. リポジトリのソースコードは変更しない。\n"
    )
    brief_path.write_text(brief_content, encoding="utf-8")
    return brief_path


def _authorize_launch(path: str, payload: dict[str, Any]) -> tuple[bool, str]:
    """Final pre-launch authorization check against server before invoking external agentapi (Round2 P1-6)."""
    try:
        res = _http_json("POST", path, payload, timeout=5.0)
        if res.get("ok"):
            return True, "authorized"
        return False, str(res.get("reason", "denied"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return False, f"HTTP {exc.code}: {raw[:200]}"
    except Exception as exc:
        return False, f"authorize_error: {exc}"


def handle_join_request(join_req: dict[str, Any]) -> None:
    req_id = join_req["join_request_id"]
    room_id = str(join_req.get("room_id") or "room-a")
    room_epoch = join_req.get("room_epoch")
    session_generation = join_req.get("session_generation")
    model = join_req.get("model") or ""
    room_name = join_req.get("room_name") or "案件A"
    title = _sanitize_single_line(join_req.get("title") or f"AI会議コックピット ({room_name})")
    prompt = _build_join_prompt(room_name, room_id)

    ok_auth, auth_reason = _authorize_launch(
        f"/api/bridge/join/{req_id}/authorize-launch",
        {"room_id": room_id, "room_epoch": room_epoch, "session_generation": session_generation},
    )
    if not ok_auth:
        _log(f"Skipping join request {req_id} ({room_id}) before agentapi launch: {auth_reason}")
        return

    args = ["new-conversation", f"--title={title}"]
    if model:
        args.append(f"--model={model}")
    args.append(prompt)

    _log(f"Creating NEON room conversation (join_req={req_id}, room={room_id}, model={model or 'default'})")
    try:
        rc, stdout, stderr = _run_agentapi(args, timeout=45)
    except AgentApiSpawnError as exc:
        # Round4 P1-6: Launch itself failed -> definitively unsent (delivery_unknown=False).
        err = str(exc)
        _log(f"Join spawn failed ({room_id}, delivery_unknown=False): {err}")
        _http_json(
            "POST",
            "/api/bridge/joined",
            {
                "join_request_id": req_id,
                "room_id": room_id,
                "room_epoch": room_epoch,
                "session_generation": session_generation,
                "ok": False,
                "delivery_unknown": False,
                "spawn_failed": True,
                "error": err[:1000],
            },
        )
        return
    except subprocess.TimeoutExpired as exc:
        # Round4 P1-6: Timeout after spawn -> external conversation may have been created -> delivery_unknown=True!
        err = str(exc)
        _log(f"Join timed out ({room_id}, delivery_unknown=True): {err}")
        _http_json(
            "POST",
            "/api/bridge/joined",
            {
                "join_request_id": req_id,
                "room_id": room_id,
                "room_epoch": room_epoch,
                "session_generation": session_generation,
                "ok": False,
                "delivery_unknown": True,
                "error": err[:1000],
            },
        )
        return
    if rc != 0:
        err = (stderr or stdout).strip() or f"agentapi exited with {rc}"
        _log(f"Join failed ({room_id}, rc={rc}, delivery_unknown=True): {err}")
        _http_json(
            "POST",
            "/api/bridge/joined",
            {
                "join_request_id": req_id,
                "room_id": room_id,
                "room_epoch": room_epoch,
                "session_generation": session_generation,
                "ok": False,
                "delivery_unknown": True,
                "error": err[:1000],
            },
        )
        return

    conv_id = _extract_conversation_id(stdout) or _extract_conversation_id(stderr)
    if not conv_id:
        err = f"conversation_id could not be parsed from agentapi output (delivery_unknown): {stdout[:300]}"
        _log(err)
        _http_json(
            "POST",
            "/api/bridge/joined",
            {
                "join_request_id": req_id,
                "room_id": room_id,
                "room_epoch": room_epoch,
                "session_generation": session_generation,
                "ok": False,
                "delivery_unknown": True,
                "error": err[:1000],
            },
        )
        return

    _log(f"Joined NEON room conversation ({room_id}): {conv_id}")
    _http_json(
        "POST",
        "/api/bridge/joined",
        {
            "join_request_id": req_id,
            "room_id": room_id,
            "room_epoch": room_epoch,
            "session_generation": session_generation,
            "ok": True,
            "conversation_id": conv_id,
            "raw_output": stdout[:500],
        },
    )


def handle_dispatch(task: dict[str, Any]) -> None:
    dispatch_id = task["dispatch_id"]
    attempt_id = task.get("attempt_id")
    room_id = task["room_id"]
    room_epoch = task.get("room_epoch")
    session_generation = task.get("session_generation")
    conversation_id = task.get("conversation_id")
    room_name = task.get("room_name", room_id)
    ctx_rev = task.get("context_revision", 0)
    board_rev = task.get("board_revision", 0)
    neon_model = str(task.get("neon_model") or "")

    brief_path = _write_dispatch_brief(task)
    # Round2 P1-6: Final launch check right before invoking external agentapi (blocks launches after room stop).
    ok_auth, auth_reason = _authorize_launch(
        f"/api/bridge/dispatch/{dispatch_id}/authorize-launch",
        {"room_id": room_id, "room_epoch": room_epoch, "session_generation": session_generation},
    )
    if not ok_auth:
        _log(f"Skipping dispatch {dispatch_id} ({room_id}) before agentapi launch: {auth_reason}")
        return

    prompt = _sanitize_single_line(
        f"【複数AI会議コックピット 新着依頼 | {room_name} (`{room_id}`) | r{ctx_rev} / b{board_rev} | dispatch={dispatch_id}】"
        f"依頼ファイル {brief_path} を read_file で読み、記載の必須手順どおりに回答原文を会議画面({SERVER_URL})へ投稿して待機(idle)に戻ってください。"
    )
    title = _sanitize_single_line(f"会議依頼: {room_name} r{ctx_rev}")

    # F06: Lazily create a room-scoped NEON conversation on first practical dispatch if none exists yet.
    if not conversation_id:
        args = ["new-conversation", f"--title={_sanitize_single_line(f'AI会議 ({room_name})')}"]
        if neon_model:
            args.append(f"--model={neon_model}")
        args.append(prompt)
        _log(f"Lazily creating room-scoped NEON conversation for {room_id} (dispatch={dispatch_id})")
        try:
            rc, stdout, stderr = _run_agentapi(args, timeout=45)
        except AgentApiSpawnError as exc:
            # P1-5: Launch itself failed (executable missing / FileNotFoundError) -> definitively unsent.
            _log(f"agentapi spawn failed before send ({dispatch_id}, delivery_unknown=False): {exc}")
            _http_json(
                "POST",
                f"/api/bridge/dispatch/{dispatch_id}/failed",
                {
                    "error": str(exc)[:1000],
                    "delivery_unknown": False,
                    "spawn_failed": True,
                    "attempt_id": attempt_id,
                },
            )
            return
        except subprocess.TimeoutExpired:
            _log(f"agentapi new-conversation timed out for {dispatch_id} (delivery_unknown)")
            _http_json(
                "POST",
                f"/api/bridge/dispatch/{dispatch_id}/failed",
                {
                    "error": "agentapi new-conversation timeout (delivery unknown)",
                    "delivery_unknown": True,
                    "attempt_id": attempt_id,
                },
            )
            return

        if rc != 0:
            err = (stderr or stdout).strip() or f"agentapi new-conversation failed (rc={rc})"
            # P1-5 / F07: Child process actually started and exited non-zero (even rc==127) -> delivery_unknown=True.
            _log(f"Lazy new-conversation failed ({dispatch_id}, rc={rc}, delivery_unknown=True): {err}")
            _http_json(
                "POST",
                f"/api/bridge/dispatch/{dispatch_id}/failed",
                {"error": err[:1000], "delivery_unknown": True, "attempt_id": attempt_id},
            )
            return

        conversation_id = _extract_conversation_id(stdout) or _extract_conversation_id(stderr)
        if not conversation_id:
            err = f"new-conversation succeeded but conversation_id missing (delivery_unknown): {stdout[:300]}"
            _log(err)
            _http_json(
                "POST",
                f"/api/bridge/dispatch/{dispatch_id}/failed",
                {"error": err[:1000], "delivery_unknown": True, "attempt_id": attempt_id},
            )
            return

        try:
            _http_json(
                "POST",
                "/api/bridge/room-session",
                {
                    "room_id": room_id,
                    "room_epoch": room_epoch,
                    "session_generation": session_generation,
                    "context_revision": ctx_rev,
                    "attempt_id": attempt_id,
                    "conversation_id": conversation_id,
                    "dispatch_id": dispatch_id,
                    "method": "lazy_new_conversation",
                },
            )
        except urllib.error.HTTPError as exc:
            _log(f"Room session registration rejected ({room_id}, HTTP {exc.code}); marking delivery_unknown")
            try:
                _http_json(
                    "POST",
                    f"/api/bridge/dispatch/{dispatch_id}/failed",
                    {
                        "error": f"room-session registration rejected (HTTP {exc.code})",
                        "delivery_unknown": True,
                        "attempt_id": attempt_id,
                    },
                )
            except Exception:
                pass
            return

        host_accepted_at = _now_iso()
        _log(f"Lazy NEON session {conversation_id} created and dispatched ({dispatch_id})")
        _http_json(
            "POST",
            f"/api/bridge/dispatch/{dispatch_id}/running",
            {
                "host_accepted_at": host_accepted_at,
                "metadata": {
                    "conversation_id": conversation_id,
                    "brief_path": str(brief_path),
                    "agentapi_stdout": stdout[:400],
                    "lazy_created": True,
                    "attempt_id": attempt_id,
                },
            },
        )
        return

    _log(f"Sending dispatch {dispatch_id} to room {room_id} NEON conversation {conversation_id} (brief={brief_path})")
    try:
        rc, stdout, stderr = _run_agentapi(
            ["send-message", f"--title={title}", conversation_id, prompt],
            timeout=30,
        )
    except AgentApiSpawnError as exc:
        # P1-5: Launch itself failed (executable missing / FileNotFoundError) -> definitively unsent.
        _log(f"agentapi spawn failed before send ({dispatch_id}, delivery_unknown=False): {exc}")
        _http_json(
            "POST",
            f"/api/bridge/dispatch/{dispatch_id}/failed",
            {
                "error": str(exc)[:1000],
                "delivery_unknown": False,
                "spawn_failed": True,
                "attempt_id": attempt_id,
            },
        )
        return
    except subprocess.TimeoutExpired:
        _log(f"agentapi send-message timed out for {dispatch_id} (delivery_unknown)")
        _http_json(
            "POST",
            f"/api/bridge/dispatch/{dispatch_id}/failed",
            {
                "error": "agentapi send-message timeout (delivery unknown)",
                "delivery_unknown": True,
                "attempt_id": attempt_id,
            },
        )
        return

    if rc != 0:
        err = (stderr or stdout).strip() or f"agentapi send-message failed (rc={rc})"
        # P1-5 / F07: Child process actually started and exited non-zero (even rc==127) -> delivery_unknown=True.
        _log(f"Dispatch failed ({dispatch_id}, rc={rc}, delivery_unknown=True): {err}")
        _http_json(
            "POST",
            f"/api/bridge/dispatch/{dispatch_id}/failed",
            {"error": err[:1000], "delivery_unknown": True, "attempt_id": attempt_id},
        )
        return

    host_accepted_at = _now_iso()
    _log(f"Dispatch accepted by Antigravity host ({dispatch_id}) at {host_accepted_at}")
    _http_json(
        "POST",
        f"/api/bridge/dispatch/{dispatch_id}/running",
        {
            "host_accepted_at": host_accepted_at,
            "metadata": {
                "conversation_id": conversation_id,
                "brief_path": str(brief_path),
                "agentapi_stdout": stdout[:400],
                "attempt_id": attempt_id,
            },
        },
    )


def main() -> int:
    cmd = _resolve_agentapi_cmd()
    _log(f"Starting cockpit sidecar bridge. server={SERVER_URL}, agentapi_cmd={cmd}")
    while True:
        try:
            _http_json(
                "POST",
                "/api/bridge/heartbeat",
                {
                    "pid": os.getpid(),
                    "agentapi_available": bool(cmd),
                    "agentapi_path": " ".join(cmd) if cmd else None,
                    "timestamp": _now_iso(),
                },
                timeout=3.0,
            )
            work = _http_json("GET", "/api/bridge/next", timeout=5.0)
            if work.get("join_request"):
                handle_join_request(work["join_request"])
            elif work.get("dispatch"):
                handle_dispatch(work["dispatch"])
        except urllib.error.URLError:
            pass
        except Exception as exc:
            _log(f"Bridge loop error: {exc}")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    raise SystemExit(main())
