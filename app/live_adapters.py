"""Live and simulated adapters for Codex automatic reviews (with resume + frozen scene snapshots) and direct turns."""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import threading
import time
import tomllib
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from core.deliberation import format_deliberation_context_block, sanitize_prior_scene_snapshot

QUOTA_ERROR_RE = re.compile(
    r"(rate.?limit|quota|insufficient_quota|usage.?limit|credits?.?exhausted|\b429\b|limit reached)",
    re.IGNORECASE,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
REVIEW_SCHEMA_PATH = Path(__file__).resolve().parent / "review_schema.json"

ALLOWED_CODEX_EFFORTS = ("low", "medium", "high", "xhigh", "max", "ultra")

# F05 / Round4 P1-1: Strip pay-as-you-go API keys AND Owner bootstrap secret from Codex subprocess env.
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

# F05: Verified on codex-cli 0.171.0-alpha.13.2 (0-inference schema & feature check).
CODEX_ISOLATION_ARGS = (
    "--disable",
    "memories",
    "-c",
    'forced_login_method="chatgpt"',
    "-c",
    "memories.use_memories=false",
    "-c",
    "memories.generate_memories=false",
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_isolated_codex_env(base_env: dict[str, str] | None = None) -> dict[str, str]:
    """Return a clean subprocess env preserving ChatGPT login and stripping API key fallbacks."""
    env = dict(os.environ if base_env is None else base_env)
    for var in STRIPPED_API_KEY_VARS:
        env.pop(var, None)
    return env


def find_codex_executable() -> str | None:
    """Locate the official installed Codex CLI binary without modifying auth or config."""
    env_override = os.environ.get("CODEX_EXE")
    if env_override and Path(env_override).is_file():
        return env_override

    local_app_data = os.environ.get("LOCALAPPDATA")
    if local_app_data:
        candidates = sorted(
            Path(local_app_data).glob("OpenAI/Codex/bin/*/codex.exe"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if candidates:
            return str(candidates[0])

    for path_dir in os.environ.get("PATH", "").split(os.pathsep):
        if not path_dir:
            continue
        for name in ("codex.exe", "codex.cmd", "codex"):
            candidate = Path(path_dir) / name
            if candidate.is_file():
                return str(candidate)
    return None


def read_codex_config_defaults() -> dict[str, str]:
    """Read local ~/.codex/config.toml defaults without modifying anything."""
    cfg_path = Path.home() / ".codex" / "config.toml"
    defaults = {"default_model": "gpt-6.2-astra", "default_effort": "ultra"}
    if not cfg_path.is_file():
        return defaults
    try:
        parsed = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
        if isinstance(parsed.get("model"), str) and parsed["model"].strip():
            defaults["default_model"] = parsed["model"].strip()
        if isinstance(parsed.get("model_reasoning_effort"), str) and parsed["model_reasoning_effort"].strip():
            defaults["default_effort"] = parsed["model_reasoning_effort"].strip()
    except Exception:
        pass
    return defaults


def _is_quota_error(text: str) -> bool:
    return bool(QUOTA_ERROR_RE.search(text or ""))


def _extract_jsonl_meta(stdout_text: str) -> tuple[str | None, dict[str, Any]]:
    thread_id: str | None = None
    usage: dict[str, Any] = {"observed": False, "internal_events": 0}
    for line in stdout_text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        usage["internal_events"] = int(usage.get("internal_events", 0)) + 1
        if isinstance(event, dict):
            if event.get("type") == "thread.started" and event.get("thread_id"):
                thread_id = str(event["thread_id"])
            ev_usage = event.get("usage")
            if isinstance(ev_usage, dict):
                usage["observed"] = True
                usage["tokens"] = ev_usage
            if event.get("type") == "turn.completed" and isinstance(event.get("usage"), dict):
                usage["observed"] = True
                usage["tokens"] = event["usage"]
    return thread_id, usage


def _terminate_process_tree(proc: Any) -> str:
    """Terminate a process (and on Windows, its process tree for real subprocesses)."""
    if proc.poll() is not None:
        return f"already_exited:{proc.returncode}"
    try:
        if os.name == "nt" and isinstance(proc, subprocess.Popen) and getattr(proc, "pid", None):
            subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            try:
                proc.wait(timeout=3)
                return "terminated_tree"
            except subprocess.TimeoutExpired:
                pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
            return "terminated"
        except subprocess.TimeoutExpired:
            proc.kill()
            return "killed"
    except Exception as exc:
        return f"terminate_error:{exc}"


class ProcessRegistry:
    """Short serialized launch/stop gate (F02): prevents post-stop spawns without locking during inference."""

    def __init__(self, terminator: Callable[[Any], str] = _terminate_process_tree) -> None:
        self._gate = threading.Lock()
        self._procs: dict[str, tuple[str, Any]] = {}
        self._cancelled_jobs: set[str] = set()
        self._room_epochs: dict[str, int] = {}
        self._shutting_down: bool = False
        self._terminator = terminator

    def sync_room_epoch(self, room_id: str, epoch: int) -> None:
        with self._gate:
            if int(epoch) > self._room_epochs.get(room_id, 0):
                self._room_epochs[room_id] = int(epoch)

    def run_under_gate(self, fn: Callable[[], Any]) -> Any:
        """Serialize a state commit (e.g., silence_brake) with spawn_if_allowed under the same short lock (P1-5)."""
        with self._gate:
            return fn()

    def spawn_if_allowed(
        self,
        *,
        job_id: str,
        room_id: str,
        expected_epoch: int,
        can_start: Callable[[], bool] | None,
        popen_factory: Callable[[], Any],
    ) -> tuple[Any | None, str | None]:
        """Atomically verify shutdown/epoch/stop/tombstone, spawn subprocess, and register it under one short lock."""
        with self._gate:
            if self._shutting_down:
                return None, "runtime_shutting_down"
            if job_id in self._cancelled_jobs:
                return None, "job_cancelled"
            current_epoch = self._room_epochs.get(room_id, 0)
            if current_epoch != int(expected_epoch):
                return None, f"epoch_mismatch:{current_epoch}!={expected_epoch}"
            if can_start is not None and not can_start():
                return None, "controller_disallowed"
            proc = popen_factory()
            self._procs[job_id] = (room_id, proc)
            return proc, None

    def unregister(self, job_id: str) -> None:
        with self._gate:
            self._procs.pop(job_id, None)

    def is_cancelled(self, job_id: str, room_id: str | None = None, expected_epoch: int | None = None) -> bool:
        with self._gate:
            if job_id in self._cancelled_jobs:
                return True
            if room_id is not None and expected_epoch is not None:
                if self._room_epochs.get(room_id, 0) != int(expected_epoch):
                    return True
            return False

    def cancel_room(self, room_id: str, new_epoch: int, job_ids: Iterable[str] = ()) -> dict[str, str]:
        """Advance room epoch and tombstone/capture active jobs atomically, then terminate outside lock."""
        to_kill: list[tuple[str, Any]] = []
        requested = set(job_ids)
        with self._gate:
            self._room_epochs[room_id] = max(self._room_epochs.get(room_id, 0), int(new_epoch))
            self._cancelled_jobs.update(requested)
            for jid, (rid, proc) in list(self._procs.items()):
                if rid == room_id or jid in requested:
                    self._cancelled_jobs.add(jid)
                    to_kill.append((jid, proc))

        results: dict[str, str] = {}
        for jid, proc in to_kill:
            results[jid] = self._terminator(proc)
        for jid in requested:
            results.setdefault(jid, "not_running_or_tombstoned")
        return results

    def cancel_room_with_commit(
        self,
        room_id: str,
        persist_stop_fn: Callable[[], dict[str, Any]],
    ) -> tuple[dict[str, Any], dict[str, str]]:
        """Single commit point (P1-9): persist stop+epoch and invalidate/capture active spawns under one lock.

        Lock order invariant: ALWAYS ProcessRegistry._gate -> JsonStore._lock (never reversed).
        This guarantees every spawn either observes the committed stop (0 spawns after stop commit)
        or finishes registration before stop commits and is captured for termination.
        """
        to_kill: list[tuple[str, Any]] = []
        with self._gate:
            stop_res = persist_stop_fn()
            new_epoch = int(stop_res["room_epoch"])
            requested = set(stop_res.get("in_flight_review_ids", [])) | set(
                stop_res.get("in_flight_dispatch_ids", [])
            )
            self._room_epochs[room_id] = max(self._room_epochs.get(room_id, 0), new_epoch)
            self._cancelled_jobs.update(requested)
            for jid, (rid, proc) in list(self._procs.items()):
                if rid == room_id or jid in requested:
                    self._cancelled_jobs.add(jid)
                    to_kill.append((jid, proc))

        results: dict[str, str] = {}
        for jid, proc in to_kill:
            results[jid] = self._terminator(proc)
        for jid in requested:
            results.setdefault(jid, "not_running_or_tombstoned")
        return stop_res, results

    def terminate_all(self) -> dict[str, str]:
        """Close the launch gate for runtime shutdown and terminate all registered subprocesses (Round2 P2-4)."""
        with self._gate:
            self._shutting_down = True
            to_kill = [(jid, proc) for jid, (_rid, proc) in self._procs.items()]
            for jid, _proc in to_kill:
                self._cancelled_jobs.add(jid)
        return {jid: self._terminator(proc) for jid, proc in to_kill}

    def terminate(self, job_id: str) -> str:
        with self._gate:
            self._cancelled_jobs.add(job_id)
            entry = self._procs.get(job_id)
        if entry is None:
            return "not_running"
        return self._terminator(entry[1])


class CodexAdapter:
    """Runs Codex official CLI (`codex exec` / `codex exec resume`) using existing ChatGPT auth."""

    def __init__(
        self,
        workdir: Path | None = None,
        model: str = "",
        reasoning_effort: str = "medium",
        popen_factory: Callable[..., Any] = subprocess.Popen,
        executable_finder: Callable[[], str | None] = find_codex_executable,
        processes: ProcessRegistry | None = None,
    ) -> None:
        self.workdir = workdir or REPO_ROOT
        self._cfg_lock = threading.Lock()
        self.model = model.strip()
        self.reasoning_effort = reasoning_effort if reasoning_effort in ALLOWED_CODEX_EFFORTS else "medium"
        self._popen_factory = popen_factory
        self._executable_finder = executable_finder
        self.processes = processes or ProcessRegistry()

    def configure(self, *, model: str | None = None, reasoning_effort: str | None = None) -> dict[str, str]:
        with self._cfg_lock:
            if model is not None:
                self.model = model.strip()
            if reasoning_effort is not None:
                eff = reasoning_effort.strip().lower()
                if eff not in ALLOWED_CODEX_EFFORTS:
                    raise ValueError(f"unsupported reasoning effort: {reasoning_effort}")
                self.reasoning_effort = eff
            return {"model": self.model, "reasoning_effort": self.reasoning_effort}

    def current_config(self) -> dict[str, str]:
        with self._cfg_lock:
            return {"model": self.model, "reasoning_effort": self.reasoning_effort}

    def status_info(self) -> dict[str, Any]:
        exe = self._executable_finder()
        defaults = read_codex_config_defaults()
        cfg = self.current_config()
        effective_model = cfg["model"] or defaults["default_model"]
        return {
            "available": exe is not None,
            "executable": exe,
            "api_key_env_set": bool(os.environ.get("OPENAI_API_KEY")),
            "codex_api_key_env_set": bool(os.environ.get("CODEX_API_KEY")),
            "isolation_args": list(CODEX_ISOLATION_ARGS),
            "model": cfg["model"],
            "effective_model": effective_model,
            "reasoning_effort": cfg["reasoning_effort"],
            "config_defaults": defaults,
        }

    def _build_review_cmd(
        self,
        *,
        exe: str,
        out_path: Path,
        thread_id: str | None,
        model: str,
        effort: str,
    ) -> list[str]:
        if thread_id:
            cmd = [
                exe,
                "exec",
                "resume",
                "--json",
                "--output-schema",
                str(REVIEW_SCHEMA_PATH),
                "-o",
                str(out_path),
                "-c",
                f'model_reasoning_effort="{effort}"',
                "-c",
                'sandbox_mode="read-only"',
                *CODEX_ISOLATION_ARGS,
            ]
            if model:
                cmd.extend(["-m", model])
            cmd.extend([thread_id, "-"])
            return cmd

        cmd = [
            exe,
            "exec",
            "--cd",
            str(self.workdir),
            "--sandbox",
            "read-only",
            "--json",
            "--output-schema",
            str(REVIEW_SCHEMA_PATH),
            "--output-last-message",
            str(out_path),
            "-c",
            f'model_reasoning_effort="{effort}"',
            *CODEX_ISOLATION_ARGS,
        ]
        if model:
            cmd.extend(["-m", model])
        cmd.append("-")
        return cmd

    def _exec_subprocess(
        self,
        *,
        job_id: str,
        room_id: str,
        expected_epoch: int,
        cmd: list[str],
        prompt: str,
        timeout_sec: int,
        can_start: Callable[[], bool] | None = None,
    ) -> tuple[int | None, str, str, bool, str | None, bool, bool]:
        """Run a single subprocess gated by ProcessRegistry.

        Returns `(returncode, stdout, stderr, timed_out, abort_reason, spawn_failed, spawned)`.
        `spawned=True` is latched the moment `popen_factory()` succeeds so post-spawn exceptions
        or local kills NEVER get misreported as `spawn_count=0` / definitively unsent (Round2 P1-7).
        """
        env = build_isolated_codex_env()

        def _spawn() -> Any:
            return self._popen_factory(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                cwd=str(self.workdir),
                env=env,
            )

        try:
            proc, abort_reason = self.processes.spawn_if_allowed(
                job_id=job_id,
                room_id=room_id,
                expected_epoch=expected_epoch,
                can_start=can_start,
                popen_factory=_spawn,
            )
        except OSError as exc:
            return None, "", str(exc), False, None, True, False

        if proc is None:
            return None, "", "", False, abort_reason or "aborted_before_spawn", False, False

        # Subprocess launch succeeded: record spawned=True immediately.
        try:
            stdout_text, stderr_text = proc.communicate(input=prompt, timeout=timeout_sec)
            post_abort = (
                "cancelled_during_execution"
                if self.processes.is_cancelled(job_id, room_id, expected_epoch)
                else None
            )
            return proc.returncode, stdout_text, stderr_text, False, post_abort, False, True
        except subprocess.TimeoutExpired:
            _terminate_process_tree(proc)
            try:
                stdout_text, stderr_text = proc.communicate(timeout=5)
            except Exception:
                try:
                    proc.kill()
                    stdout_text, stderr_text = proc.communicate()
                except Exception:
                    stdout_text, stderr_text = "", ""
            post_abort = (
                "cancelled_during_execution"
                if self.processes.is_cancelled(job_id, room_id, expected_epoch)
                else None
            )
            return None, stdout_text, stderr_text, True, post_abort, False, True
        except Exception as exc:
            # Round2 P1-7: Non-timeout exception AFTER Popen succeeded -> kill tree & report spawned=True.
            _terminate_process_tree(proc)
            post_abort = (
                "cancelled_during_execution"
                if self.processes.is_cancelled(job_id, room_id, expected_epoch)
                else None
            )
            return None, "", f"post_spawn_communicate_error:{exc}", False, post_abort, False, True
        finally:
            self.processes.unregister(job_id)

    @staticmethod
    def build_review_prompt(
        *,
        room_id: str,
        room_name: str,
        goal: str,
        constraints: list[str],
        board_items: list[dict[str, Any]],
        snapshot_text: str,
        lead_answer: str,
        context_revision: int,
        board_revision: int,
        prior_snapshots: list[dict[str, Any]] | None = None,
        deliberation_context: dict[str, Any] | None = None,
        submitted_actor: str = "owner",
    ) -> str:
        """Build Codex auto-review prompt with FACT/OWNER delivery (P1-1), self-report stripping (P1-2), and honest actor attribution."""
        board_summary = (
            "\n".join(
                f"- [{item.get('title', '無題')}] {item.get('content', '')}"
                for item in board_items
            )
            or "(まだ決まったことはありません)"
        )
        constraints_text = "\n".join(f"- {c}" for c in constraints) or "(特段の制約なし)"

        prior_briefs: list[dict[str, Any]] = []
        for snap in (prior_snapshots or [])[-3:]:
            clean_snap = sanitize_prior_scene_snapshot(snap)
            if clean_snap is not None:
                prior_briefs.append(clean_snap)
        prior_block = (
            json.dumps(prior_briefs, ensure_ascii=False)
            if prior_briefs
            else "(これが最初の断面です)"
        )
        delib_block = format_deliberation_context_block(deliberation_context)
        delib_section = f"{delib_block}\n\n" if delib_block else ""
        input_label = (
            f"【Owner の確定入力（認証済み） (r{context_revision})】"
            if submitted_actor == "owner"
            else f"【ローカル会議入力（未認証ローカル送信） (r{context_revision})】"
        )

        return (
            "あなたは複数AI会議の静かな聴き手・反証役（Codex）です。\n"
            "主担当（NEON）が会議へ投稿した完成回答1件を、目的・制約・決まったこと・外部の現物・会議の情勢・過去の凍結断面と照合して評価してください。\n"
            "重要ルール:\n"
            "1. 決まったことや制約への違反・外部現物との明確な矛盾・危険な前提が具体案として入った時だけ disposition='objection_raised'（✋挙手）にする。\n"
            "2. 現時点では違反はないが、会話の方向性に今後の気掛かりや未確定の別視点があり、今は探索のテンポを止めず裏で覚えておきたい時は disposition='watch_silent'（👀様子見）にする。\n"
            "3. 問題も持ち越すべき気掛かりもなければ disposition='agree_silent'（😌うなずき）にし、無理にアラ探しをしない。\n"
            "4. 根拠が足りず妥当性を判定できない時は disposition='insufficient_evidence' にする。\n"
            "5. 表層の柔らかい言い回し（「比較用」「仮案」など）に引っ張られず、決まったことと外部現物と今の目的に照らして判断する。\n"
            "6. 過去の凍結断面がある場合は、当時の情勢を書き換えず『当時の断面』と『今の情勢』の差分から re_evaluation を記録する。\n"
            "7. 観測できた事実(evidence)と未確認の推測(assumptions)を必ず分け、ファイル編集やコマンド実行は一切行わない。\n\n"
            f"【部屋】{room_name} (`{room_id}`)\n"
            f"【版】入力版 r{context_revision} / 決まったこと版 b{board_revision}\n"
            f"【目的】{goal}\n"
            f"【守るべき制約】\n{constraints_text}\n\n"
            f"【決まったこと（Owner が残した確定事項）】\n{board_summary}\n\n"
            f"{delib_section}"
            f"【これまでの凍結断面（客観メタのみ）】\n{prior_block}\n\n"
            f"{input_label}\n{snapshot_text}\n\n"
            f"【主担当 (NEON) の完成回答】\n{lead_answer}\n"
        )

    @staticmethod
    def build_direct_prompt(
        *,
        room_name: str,
        goal: str,
        constraints: list[str],
        board_items: list[dict[str, Any]],
        snapshot_text: str,
        context_revision: int,
        board_revision: int,
        deliberation_context: dict[str, Any] | None = None,
        submitted_actor: str = "owner",
    ) -> str:
        """Build direct Codex turn prompt including delivered FACT/OWNER/CROSS_AUDIT context and honest actor attribution."""
        board_summary = (
            "\n".join(f"- [{item.get('title', '無題')}] {item.get('content', '')}" for item in board_items)
            or "(まだ決まったことはありません)"
        )
        constraints_text = "\n".join(f"- {c}" for c in constraints) or "(特段の制約なし)"
        delib_block = format_deliberation_context_block(deliberation_context)
        delib_section = f"{delib_block}\n\n" if delib_block else ""
        caller_intro = (
            "あなたは複数AI会議に参加中の Codex です。認証済み Owner から直接指名されました。\n"
            if submitted_actor == "owner"
            else "あなたは複数AI会議に参加中の Codex です。ローカル会議（未認証ローカル送信）から直接指名されました。\n"
        )
        direct_label = (
            "【Owner からの直接依頼（認証済み）】"
            if submitted_actor == "owner"
            else "【ローカル会議からの直接依頼（未認証ローカル送信）】"
        )
        return (
            f"{caller_intro}"
            "回答スタイル: 最初の1段落（140字程度）だけで結論・要点・一言会話が成立するように書き始め、"
            "詳しい理由や手順が必要な時だけ空行を挟んで2段落目以降に書いてください。\n"
            "ファイル変更やコマンド実行は行わず、会議への返答本文だけを簡潔な日本語で出力してください。\n\n"
            f"【部屋】{room_name} (r{context_revision} / b{board_revision})\n"
            f"【目的】{goal}\n"
            f"【制約】\n{constraints_text}\n\n"
            f"【決まったこと】\n{board_summary}\n\n"
            f"{delib_section}"
            f"{direct_label}\n{snapshot_text}\n"
        )

    def run_auto_review(
        self,
        *,
        request_id: str,
        attempt_id: str | None = None,
        room_id: str = "",
        room_name: str,
        goal: str,
        constraints: list[str],
        board_items: list[dict[str, Any]],
        snapshot_text: str,
        lead_answer: str,
        context_revision: int,
        board_revision: int,
        room_epoch: int = 0,
        thread_id: str | None = None,
        prior_snapshots: list[dict[str, Any]] | None = None,
        deliberation_context: dict[str, Any] | None = None,
        submitted_actor: str = "owner",
        is_simulated: bool = False,
        timeout_sec: int = 180,
        effort_override: str | None = None,
        model_override: str | None = None,
        can_start: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        if is_simulated:
            sim = self._run_simulated_review(
                room_id=room_id,
                goal=goal,
                constraints=constraints,
                snapshot_text=snapshot_text,
                lead_answer=lead_answer,
                context_revision=context_revision,
                board_revision=board_revision,
                prior_snapshots=prior_snapshots or [],
            )
            sim["attempt_id"] = attempt_id
            sim["delivery_unknown"] = False
            sim["spawn_count"] = 0
            return sim

        exe = self._executable_finder()
        if not exe:
            return {
                "status": "failed",
                "attempt_id": attempt_id,
                "spawn_count": 0,
                "spawn_failed": True,
                "delivery_unknown": False,
                "summary": "Codex CLI が見つかりません",
                "rationale": "公式の codex.exe 実行ファイルを検出できませんでした。",
                "target_claim": "",
                "evidence": [],
                "assumptions": [],
                "scene_snapshot": None,
                "thread_id": thread_id,
                "is_simulated": False,
                "is_quota_error": False,
                "aborted_by_stop": False,
                "usage_observable": {"observed": False, "error": "codex_not_found"},
            }

        prompt = self.build_review_prompt(
            room_id=room_id,
            room_name=room_name,
            goal=goal,
            constraints=constraints,
            board_items=board_items,
            snapshot_text=snapshot_text,
            lead_answer=lead_answer,
            context_revision=context_revision,
            board_revision=board_revision,
            prior_snapshots=prior_snapshots,
            deliberation_context=deliberation_context,
            submitted_actor=submitted_actor,
        )

        # P2-5: Respect the caller's pre-reservation snapshot for model and reasoning_effort.
        cfg = self.current_config() if (model_override is None or effort_override not in ALLOWED_CODEX_EFFORTS) else {}
        effective_model = (
            model_override.strip()
            if model_override is not None
            else str(cfg.get("model", ""))
        )
        effective_effort = (
            effort_override
            if effort_override in ALLOWED_CODEX_EFFORTS
            else str(cfg.get("reasoning_effort", "medium"))
        )
        started = time.monotonic()
        tmp_out = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False, encoding="utf-8"
        )
        tmp_out_path = Path(tmp_out.name)
        tmp_out.close()

        spawned_process = False
        try:
            active_thread = thread_id
            used_resume = bool(active_thread)
            cmd = self._build_review_cmd(
                exe=exe,
                out_path=tmp_out_path,
                thread_id=active_thread,
                model=effective_model,
                effort=effective_effort,
            )
            # P1-6 / Round2 P1-7: Strictly 1 subprocess attempt per reserved budget/attempt_id; NO automatic resume->fresh fallback.
            rc, stdout_text, stderr_text, timed_out, abort_reason, spawn_failed, spawned = self._exec_subprocess(
                job_id=request_id,
                room_id=room_id,
                expected_epoch=room_epoch,
                cmd=cmd,
                prompt=prompt,
                timeout_sec=timeout_sec,
                can_start=can_start,
            )
            spawned_process = bool(spawned)

            if spawn_failed:
                return {
                    "status": "failed",
                    "attempt_id": attempt_id,
                    "spawn_count": 0,
                    "spawn_failed": True,
                    "delivery_unknown": False,
                    "aborted_by_stop": False,
                    "summary": "Codex プロセスの起動に失敗しました（未送達確定）",
                    "rationale": (stderr_text or "failed to spawn codex process")[:1200],
                    "target_claim": "",
                    "evidence": [],
                    "assumptions": [],
                    "scene_snapshot": None,
                    "thread_id": active_thread,
                    "is_simulated": False,
                    "is_quota_error": False,
                    "reasoning_effort": effective_effort,
                    "usage_observable": {
                        "observed": False,
                        "duration_sec": round(time.monotonic() - started, 2),
                        "error": "spawn_failed",
                        "attempt_id": attempt_id,
                        "reasoning_effort": effective_effort,
                    },
                }

            if abort_reason is not None:
                # Round2 P1-7 (Spec §4.1:113): Local termination AFTER Popen succeeded leaves external delivery unknown.
                return {
                    "status": "cancelled",
                    "attempt_id": attempt_id,
                    "spawn_count": 1 if spawned_process else 0,
                    "delivery_unknown": spawned_process,
                    "aborted_by_stop": True,
                    "abort_reason": abort_reason,
                    "summary": "停止により確認を中断しました" + ("（起動後中断のため送達不明保留）" if spawned_process else ""),
                    "rationale": f"abort_reason={abort_reason}",
                    "target_claim": "",
                    "evidence": [],
                    "assumptions": [],
                    "scene_snapshot": None,
                    "thread_id": active_thread,
                    "is_simulated": False,
                    "is_quota_error": False,
                    "reasoning_effort": effective_effort,
                    "usage_observable": {
                        "observed": False,
                        "duration_sec": round(time.monotonic() - started, 2),
                        "aborted_reason": abort_reason,
                        "spawned": spawned_process,
                        "attempt_id": attempt_id,
                        "reasoning_effort": effective_effort,
                    },
                }

            if timed_out:
                # P1-6: Timeout after spawn leaves external delivery outcome uncertain -> delivery_unknown=True.
                return {
                    "status": "failed",
                    "attempt_id": attempt_id,
                    "spawn_count": 1,
                    "timed_out": True,
                    "delivery_unknown": True,
                    "aborted_by_stop": False,
                    "summary": "Codex確認がタイムアウトしました（送達不明として保留）",
                    "rationale": f"{timeout_sec}秒以内にCodex確認が完了しませんでした。",
                    "target_claim": "",
                    "evidence": [],
                    "assumptions": [],
                    "scene_snapshot": None,
                    "thread_id": active_thread,
                    "is_simulated": False,
                    "is_quota_error": False,
                    "reasoning_effort": effective_effort,
                    "usage_observable": {
                        "observed": False,
                        "duration_sec": round(time.monotonic() - started, 2),
                        "error": "timeout",
                        "attempt_id": attempt_id,
                        "reasoning_effort": effective_effort,
                    },
                }

            if rc is None and spawned_process:
                # Round2 P1-7: Non-timeout communicate error after Popen succeeded -> delivery_unknown=True, spawn_count=1.
                return {
                    "status": "failed",
                    "attempt_id": attempt_id,
                    "spawn_count": 1,
                    "delivery_unknown": True,
                    "aborted_by_stop": False,
                    "summary": "Codex実行中に予期せぬ通信エラーが発生しました（送達不明保留）",
                    "rationale": (stderr_text or "post_spawn_communicate_error")[:1200],
                    "target_claim": "",
                    "evidence": [],
                    "assumptions": [],
                    "scene_snapshot": None,
                    "thread_id": active_thread,
                    "is_simulated": False,
                    "is_quota_error": _is_quota_error(stderr_text),
                    "reasoning_effort": effective_effort,
                    "usage_observable": {
                        "observed": False,
                        "duration_sec": round(time.monotonic() - started, 2),
                        "error": (stderr_text or "post_spawn_communicate_error")[:200],
                        "attempt_id": attempt_id,
                        "reasoning_effort": effective_effort,
                    },
                }

            duration = round(time.monotonic() - started, 2)
            found_tid, usage = _extract_jsonl_meta(stdout_text)
            final_tid = found_tid or active_thread
            usage["duration_sec"] = duration
            usage["exit_code"] = rc
            usage["resumed"] = used_resume
            usage["attempt_id"] = attempt_id
            usage["model"] = effective_model or read_codex_config_defaults()["default_model"]
            usage["reasoning_effort"] = effective_effort

            combined_err = f"{stderr_text}\n{stdout_text}"
            if rc != 0:
                quota = _is_quota_error(combined_err)
                # P1-6: Non-zero exit after spawn without confirmed non-delivery -> delivery_unknown unless quota halt.
                return {
                    "status": "failed",
                    "attempt_id": attempt_id,
                    "spawn_count": 1,
                    "delivery_unknown": (not quota),
                    "aborted_by_stop": False,
                    "summary": "枠上限到達により停止" if quota else f"Codex実行エラー (exit={rc} / 送達不明保留)",
                    "rationale": (stderr_text or stdout_text).strip()[:1200] or "詳細エラー出力なし",
                    "target_claim": "",
                    "evidence": [],
                    "assumptions": [],
                    "scene_snapshot": None,
                    "thread_id": final_tid,
                    "is_simulated": False,
                    "is_quota_error": quota,
                    "reasoning_effort": effective_effort,
                    "usage_observable": usage,
                }

            raw_output = tmp_out_path.read_text(encoding="utf-8").strip() if tmp_out_path.exists() else ""
            parsed = json.loads(raw_output)
            raw_disp = str(parsed.get("disposition", "failed"))
            if raw_disp == "agree_silent":
                mapped_status = "reviewed_no_objection"
            elif raw_disp in ("watch_silent", "objection_raised", "insufficient_evidence", "reviewed_no_objection"):
                mapped_status = raw_disp
            else:
                mapped_status = "failed"

            scene_snapshot = {
                "frozen_at": _now_iso(),
                "room_id": room_id,
                "context_revision": context_revision,
                "board_revision": board_revision,
                "room_epoch": room_epoch,
                "thread_id": final_tid,
                "disposition": mapped_status,
                "scene_context": parsed.get("scene_context", {}),
                "self_stance": parsed.get("self_stance", {}),
                "re_evaluation": parsed.get("re_evaluation", {}),
            }

            return {
                "status": mapped_status,
                "attempt_id": attempt_id,
                "spawn_count": 1,
                "delivery_unknown": False,
                "aborted_by_stop": False,
                "summary": str(parsed.get("summary", "")).strip(),
                "rationale": str(parsed.get("rationale", "")).strip(),
                "target_claim": str(parsed.get("target_claim", "")).strip(),
                "evidence": [str(x) for x in parsed.get("evidence", []) if str(x).strip()],
                "assumptions": [str(x) for x in parsed.get("assumptions", []) if str(x).strip()],
                "scene_snapshot": scene_snapshot,
                "thread_id": final_tid,
                "is_simulated": False,
                "is_quota_error": False,
                "reasoning_effort": effective_effort,
                "usage_observable": usage,
            }
        except Exception as exc:
            err_msg = str(exc)
            quota = _is_quota_error(err_msg)
            return {
                "status": "failed",
                "attempt_id": attempt_id,
                "spawn_count": 1 if spawned_process else 0,
                "delivery_unknown": spawned_process and (not quota),
                "aborted_by_stop": False,
                "summary": "Codex確認出力の解析に失敗しました",
                "rationale": err_msg[:1200],
                "target_claim": "",
                "evidence": [],
                "assumptions": [],
                "scene_snapshot": None,
                "thread_id": thread_id,
                "is_simulated": False,
                "is_quota_error": quota,
                "reasoning_effort": effective_effort,
                "usage_observable": {
                    "observed": False,
                    "duration_sec": round(time.monotonic() - started, 2),
                    "error": err_msg[:200],
                    "attempt_id": attempt_id,
                    "reasoning_effort": effective_effort,
                },
            }
        finally:
            try:
                tmp_out_path.unlink(missing_ok=True)
            except OSError:
                pass

    def run_direct_turn(
        self,
        *,
        dispatch_id: str,
        attempt_id: str | None = None,
        room_id: str = "",
        room_name: str,
        goal: str,
        constraints: list[str],
        board_items: list[dict[str, Any]],
        snapshot_text: str,
        context_revision: int,
        board_revision: int,
        room_epoch: int = 0,
        is_simulated: bool = False,
        deliberation_context: dict[str, Any] | None = None,
        submitted_actor: str = "owner",
        timeout_sec: int = 180,
        effort_override: str | None = None,
        model_override: str | None = None,
        can_start: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        if is_simulated:
            time.sleep(0.4)
            return {
                "ok": True,
                "attempt_id": attempt_id,
                "delivery_unknown": False,
                "content": (
                    f"[模擬Codex直接回答 / {room_name} r{context_revision}] "
                    f"Codexへの直接指名を受け取りました（NEONは起動していません）。\n\n"
                    f"確認内容: {snapshot_text[:200]}"
                ),
                "is_simulated": True,
                "is_quota_error": False,
                "aborted_by_stop": False,
                "usage_observable": {"observed": False, "simulated": True},
            }

        exe = self._executable_finder()
        if not exe:
            return {
                "ok": False,
                "attempt_id": attempt_id,
                "spawn_failed": True,
                "delivery_unknown": False,
                "error": "codex.exe が見つかりません",
                "is_simulated": False,
                "is_quota_error": False,
                "aborted_by_stop": False,
            }

        prompt = self.build_direct_prompt(
            room_name=room_name,
            goal=goal,
            constraints=constraints,
            board_items=board_items,
            snapshot_text=snapshot_text,
            context_revision=context_revision,
            board_revision=board_revision,
            deliberation_context=deliberation_context,
            submitted_actor=submitted_actor,
        )

        cfg = self.current_config() if (model_override is None or effort_override not in ALLOWED_CODEX_EFFORTS) else {}
        effective_model = (
            model_override.strip()
            if model_override is not None
            else str(cfg.get("model", ""))
        )
        effective_effort = (
            effort_override
            if effort_override in ALLOWED_CODEX_EFFORTS
            else str(cfg.get("reasoning_effort", "medium"))
        )
        started = time.monotonic()
        tmp_out = tempfile.NamedTemporaryFile(
            mode="w", suffix=".txt", delete=False, encoding="utf-8"
        )
        tmp_out_path = Path(tmp_out.name)
        tmp_out.close()

        cmd = [
            exe,
            "exec",
            "--cd",
            str(self.workdir),
            "--sandbox",
            "read-only",
            "--ephemeral",
            "--json",
            "--output-last-message",
            str(tmp_out_path),
            "-c",
            f'model_reasoning_effort="{effective_effort}"',
            *CODEX_ISOLATION_ARGS,
        ]
        if effective_model:
            cmd.extend(["-m", effective_model])
        cmd.append("-")

        try:
            rc, stdout_text, stderr_text, timed_out, abort_reason, spawn_failed, spawned = self._exec_subprocess(
                job_id=dispatch_id,
                room_id=room_id,
                expected_epoch=room_epoch,
                cmd=cmd,
                prompt=prompt,
                timeout_sec=timeout_sec,
                can_start=can_start,
            )
            if spawn_failed:
                return {
                    "ok": False,
                    "attempt_id": attempt_id,
                    "spawn_count": 0,
                    "spawn_failed": True,
                    "delivery_unknown": False,
                    "aborted_by_stop": False,
                    "error": f"Codex プロセス起動失敗: {stderr_text[:500]}",
                    "is_simulated": False,
                    "is_quota_error": False,
                }
            if abort_reason is not None:
                return {
                    "ok": False,
                    "attempt_id": attempt_id,
                    "spawn_count": 1 if spawned else 0,
                    "delivery_unknown": bool(spawned),
                    "aborted_by_stop": True,
                    "abort_reason": abort_reason,
                    "error": f"停止により中断しました ({abort_reason})",
                    "is_simulated": False,
                    "is_quota_error": False,
                }
            if timed_out:
                return {
                    "ok": False,
                    "attempt_id": attempt_id,
                    "spawn_count": 1,
                    "timed_out": True,
                    "delivery_unknown": True,
                    "aborted_by_stop": False,
                    "error": f"Codex直接回答がタイムアウト ({timeout_sec}s / 送達不明保留)",
                    "is_simulated": False,
                    "is_quota_error": False,
                }
            if rc is None and spawned:
                return {
                    "ok": False,
                    "attempt_id": attempt_id,
                    "spawn_count": 1,
                    "delivery_unknown": True,
                    "aborted_by_stop": False,
                    "error": (stderr_text or "post_spawn_communicate_error")[:800],
                    "is_simulated": False,
                    "is_quota_error": _is_quota_error(stderr_text),
                }

            _, usage = _extract_jsonl_meta(stdout_text)
            usage["duration_sec"] = round(time.monotonic() - started, 2)
            usage["exit_code"] = rc
            usage["attempt_id"] = attempt_id
            usage["model"] = effective_model or read_codex_config_defaults()["default_model"]
            usage["reasoning_effort"] = effective_effort
            if rc != 0:
                combined = f"{stderr_text}\n{stdout_text}"
                quota = _is_quota_error(combined)
                return {
                    "ok": False,
                    "attempt_id": attempt_id,
                    "delivery_unknown": (not quota),
                    "aborted_by_stop": False,
                    "error": combined.strip()[:800],
                    "is_simulated": False,
                    "is_quota_error": quota,
                    "usage_observable": usage,
                }
            content = tmp_out_path.read_text(encoding="utf-8").strip() if tmp_out_path.exists() else ""
            return {
                "ok": True,
                "attempt_id": attempt_id,
                "delivery_unknown": False,
                "aborted_by_stop": False,
                "content": content or "(応答が空でした)",
                "is_simulated": False,
                "is_quota_error": False,
                "usage_observable": usage,
            }
        finally:
            try:
                tmp_out_path.unlink(missing_ok=True)
            except OSError:
                pass

    def _run_simulated_review(
        self,
        *,
        room_id: str,
        goal: str,
        constraints: list[str],
        snapshot_text: str,
        lead_answer: str,
        context_revision: int,
        board_revision: int,
        prior_snapshots: list[dict[str, Any]],
    ) -> dict[str, Any]:
        time.sleep(0.4)
        combined = f"{snapshot_text}\n{lead_answer}"
        violation_keywords = ("従量課金", "APIキー", "GUI自動", "自動採択", "自動追加", "無制限", "自動反論")
        watch_keywords = ("様子見", "拡張案", "自動化", "速度改善", "今後の検討")
        prior_had_watch = any(
            s.get("disposition") in ("watch_silent", "objection_raised") for s in prior_snapshots
        )

        hit = next((kw for kw in violation_keywords if kw in combined), None)
        if hit:
            scene_snapshot = {
                "frozen_at": _now_iso(),
                "room_id": room_id,
                "context_revision": context_revision,
                "board_revision": board_revision,
                "thread_id": None,
                "disposition": "objection_raised",
                "scene_context": {
                    "phase": "narrowing",
                    "focus": f"「{hit}」を含む提案がルールと両立するかを判定中。",
                    "open_questions": ["安全制約を守る代替案の選定"],
                },
                "self_stance": {
                    "why_silent_or_speak": f"制約に抵触し得る語句「{hit}」が具体案へ入ったため挙手します。",
                    "private_concern": f"「{hit}」のまま採用すると安全境界を越える懸念。",
                    "trigger_hint": "該当部分を案から外した時点で解消します。",
                },
                "re_evaluation": {
                    "prior_status": "triggered" if prior_had_watch else "none",
                    "diff_from_prior": (
                        f"前回の気掛かりが「{hit}」として具体化したため挙手しました。"
                        if prior_had_watch
                        else f"今回の発言で「{hit}」が明記されたため挙手しました。"
                    ),
                },
            }
            return {
                "status": "objection_raised",
                "aborted_by_stop": False,
                "summary": f"[模擬] ルール抵触の懸念: 「{hit}」を含む案になっています",
                "rationale": (
                    f"模擬確認で守るべき制約と衝突し得る語句「{hit}」を検出しました。"
                    "実AI評価ではなく模擬結果であるため、本番判断には実AIモードを使用してください。"
                ),
                "target_claim": lead_answer[:140],
                "evidence": [f"回答または入力に「{hit}」が含まれる (r{context_revision}/b{board_revision})"],
                "assumptions": ["模擬ルールベース判定であり意味的妥当性の網羅評価ではない"],
                "scene_snapshot": scene_snapshot,
                "thread_id": None,
                "is_simulated": True,
                "is_quota_error": False,
                "usage_observable": {"observed": False, "simulated": True},
            }

        watch_hit = next((kw for kw in watch_keywords if kw in combined), None)
        if watch_hit:
            scene_snapshot = {
                "frozen_at": _now_iso(),
                "room_id": room_id,
                "context_revision": context_revision,
                "board_revision": board_revision,
                "thread_id": None,
                "disposition": "watch_silent",
                "scene_context": {
                    "phase": "exploring",
                    "focus": f"「{watch_hit}」を含む方向性を探索中。",
                    "open_questions": [f"「{watch_hit}」の具体方式がルール内に収まるか"],
                },
                "self_stance": {
                    "why_silent_or_speak": "現時点ではルール違反がないため、会話のテンポを止めず様子見します。",
                    "private_concern": f"「{watch_hit}」が次ターンで課金切替や自動決定へ流れないかだけ気掛かり。",
                    "trigger_hint": "具体案が課金や決定権限に触れた瞬間に挙手します。",
                },
                "re_evaluation": {
                    "prior_status": "still_watching" if prior_had_watch else "none",
                    "diff_from_prior": "現段階では方向性の言及のみで、まだ挙手する段階ではないと判断しました。",
                },
            }
            return {
                "status": "watch_silent",
                "aborted_by_stop": False,
                "summary": f"[模擬] 様子見: 「{watch_hit}」の具体化を静かに見守ります",
                "rationale": "現時点で明確な制約違反はないため発言せず、気掛かりだけを当時のメモへ残しました。",
                "target_claim": lead_answer[:120],
                "evidence": [f"入力版 r{context_revision} に「{watch_hit}」の言及あり（違反語句なし）"],
                "assumptions": ["模擬判定のため実Codex推論は未実行"],
                "scene_snapshot": scene_snapshot,
                "thread_id": None,
                "is_simulated": True,
                "is_quota_error": False,
                "usage_observable": {"observed": False, "simulated": True},
            }

        scene_snapshot = {
            "frozen_at": _now_iso(),
            "room_id": room_id,
            "context_revision": context_revision,
            "board_revision": board_revision,
            "thread_id": None,
            "disposition": "reviewed_no_objection",
            "scene_context": {
                "phase": "deciding" if prior_had_watch else "reviewing",
                "focus": "提案内容と決まったことの整合を確認完了。",
                "open_questions": [],
            },
            "self_stance": {
                "why_silent_or_speak": "気になる点やルール抵触がないため、静かにうなずいて完了します。",
                "private_concern": "",
                "trigger_hint": "",
            },
            "re_evaluation": {
                "prior_status": "resolved" if prior_had_watch else "none",
                "diff_from_prior": (
                    "前の気掛かりや指摘は今回の回答で解消したと判断しました。"
                    if prior_had_watch
                    else "初回確認として問題ありません。"
                ),
            },
        }
        return {
            "status": "reviewed_no_objection",
            "aborted_by_stop": False,
            "summary": f"[模擬] r{context_revision}/b{board_revision} の範囲で気になる点なし",
            "rationale": "模擬チェック上、制約抵触や保留すべき気掛かりはありませんでした（実AI確認とは区別）。",
            "target_claim": lead_answer[:100],
            "evidence": [f"入力版 r{context_revision}・決まったこと版 b{board_revision} を照合"],
            "assumptions": ["模擬判定のため実Codex推論は未実行"],
            "scene_snapshot": scene_snapshot,
            "thread_id": None,
            "is_simulated": True,
            "is_quota_error": False,
            "usage_observable": {"observed": False, "simulated": True},
        }
