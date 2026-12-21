# Contributing to AI Meeting Cockpit

[日本語要約](#日本語要約)

Start with [AGENTS.md](./AGENTS.md). Its rules apply to human contributors and AI
agents. The [README](./README.md) explains how to try the cockpit in simulated mode
without API keys or live AI connections.

Work on a focused branch. Do not inspect or modify parent repositories or
sibling workspaces. Before committing, use a
privacy-safe Git email such as your GitHub `users.noreply.github.com` address.
Keep `runtime/`, credentials, API keys, personal email addresses and local machine
paths out of commits. Check screenshots and logs for secrets, including one-time
Owner URLs, before sharing them.

## If you change the UI

1. **Preview first.** Before editing production UI or end-to-end (E2E) tests,
   share a self-contained interactive HTML preview outside tracked files, or
   attach screenshots or mockups. Use realistic sample data, explain what
   changes for the person in the meeting and describe up to three trade-offs.
   Wait for explicit Owner approval before changing the production UI.
2. **Implement and verify.** Apply the approved design in
   [app/static/index.html](./app/static/index.html) and the relevant server
   endpoints. Run the [required checks](#run-the-required-checks). For applicable
   browser workflows, also run the [Playwright E2E tests](./tests/test_ui_e2e.py)
   against a disposable local instance. If a constraint
   changes the approved layout or information density, bring it back to the Owner.

Keep conversation central. Use plain meeting language and compact status cues.
Make it easy to tell when someone is waiting for an AI reply and when work can
continue in the background. Keep administrative counters out of the conversation.

## Preserve the safety boundaries

The [architecture guide](./docs/ARCHITECTURE.md) maps failure cases to safeguards.
Keep these guarantees intact when changing the cockpit.

- **Live connections.** Use only Codex CLI (`codex exec`) and the official
  Antigravity Sidecar (`agentapi`). Never automate provider GUIs, inject terminal
  keystrokes or scrape private RPCs or CSRF tokens. Enforce `STRIPPED_API_KEY_VARS`
  and `forced_login_method="chatgpt"`. Never pass metered API keys to subprocesses,
  fall back to them or deliberately exhaust a quota.
- **Owner controls.** Only an authenticated Owner can adopt a board item
  (`/adopt`), resume a room (`/resume`) or resolve `delivery_unknown`. Preserve
  the one-time bootstrap, `HttpOnly; SameSite=Strict` cookie and
  `X-Cockpit-Owner-Token` CSRF header. Both `experiment_mode=True` rooms and
  servers running with `--experiment-no-adopt` must return HTTP 403 for `/adopt`.
- **Automatic reviews.** By default, allow at most one automatic Codex review
  per completed lead artifact. Never start an unbounded AI rebuttal loop.
- **Dispatch and recovery.** Persist the `room_budget` reservation before dispatch.
  Keep a `delivery_unknown` lane on hold across restarts until the Owner resolves
  it. Pause automatic dispatch when the UI lease expires. Reconnecting alone
  must never resume it.
- **Processes and storage.** Serialize process launch and stop, preserve the
  cross-platform `SingleInstanceLock` and commit state atomically to the single
  `cockpit_state.json` store.

## Run the required checks

Before opening or merging **any** pull request, run both commands from the
repository root with Python 3.11 or newer. The core runtime and these checks
use only the standard library. Use `python3` if that is your interpreter name.

```bash
python -m compileall -q app core sidecar scripts tests
python -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
```

## Explain what you verified

In your pull request, describe the problem, the change and how you checked it.
Report failures and anything you left unverified. Distinguish what you
implemented and tested in simulation from what you observed on an official
live connection. For claims about the meeting experience, show how a proposal
survived discussion and shaped a concrete next action. Claim Owner adoption
only with explicit confirmation.

An example from a recovery change might read as follows.

> I simulated a timeout and restarted the server. The lane stayed on hold until
> the Owner resolved it. I did not send a live request.

## 日本語要約

- [AGENTS.md](./AGENTS.md) に従い、PR 作成前とマージ前に上記の 2 コマンドを実行してください。Python 3.11 以上の標準ライブラリで動きます。
- UI や E2E テストの編集前にプレビューを提示し、本番 UI の変更は Owner の明示承認を得てから進めてください。
- AI との接続は公式経路に限り、従量課金キーは使いません。Owner 専用操作、送達不明時の保留、自動レビューの上限を守ってください。
- 模擬テスト、実接続での観測、会議体験の実証、Owner の採用を分けて報告し、認証情報や個人情報、ローカルの実行データを公開しないでください。
