# AI Meeting Cockpit — Development & Agent Rules (`AGENTS.md`)

This repository (`sibamasa/ai-meeting-cockpit`) is a public, Apache-2.0 licensed, local-first multi-AI meeting cockpit focused on **human-in-the-loop orchestration and deterministic safety boundaries**.

All human contributors and AI agents (including OpenAI Codex and Antigravity agents) MUST follow the rules below.

---

## 1. Quick Verification Commands (Standard Library Only)

The core runtime and test suite require **Python 3.11+ with zero third-party runtime dependencies**:

```bash
python -m compileall -q app core sidecar scripts tests
python -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
```

Run both commands before opening or merging any pull request.

---

## 2. Two-Stage Gate for UI Changes

Passing automated tests and Owner UX adoption are separate gates.

### Gate 1: Interactive HTML Preview First (Before Editing Production UI)
1. Before editing production UI code or E2E tests, build a self-contained interactive HTML preview outside tracked source files (or attach screenshots/mockups for review).
2. Present a concise comparison of intent, key trade-offs (max 3), and realistic data.
3. Wait for explicit Owner approval before modifying production UI code.

### Gate 2: Production Implementation & Verification (After Approval)
1. Implement the approved layout and interactions in `app/static/index.html` and server endpoints.
2. Verify with unit tests, fault-boundary tests, and Playwright E2E (`tests/test_ui_e2e.py`) when applicable.
3. If an implementation constraint breaks the approved layout or information density, report it back to the Owner instead of silently overriding the design.

---

## 3. UI Language & Presentation Principles

- Keep the primary meeting canvas focused on **natural conversation and compact status signals**, avoiding noisy admin counters in normal conversation flow.
- Use plain meeting language in the UI rather than raw internal design jargon.
- Visually separate states where an AI reply is expected from background/non-blocking states.

---

## 4. Safety Boundaries (Outer Hard Lock — Never Relax)

- **Zero Pay-As-You-Go API Key Fallback**: Never inject or fall back to metered API keys (`OPENAI_API_KEY`, `CODEX_API_KEY`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `ANTHROPIC_API_KEY`, etc.) in live subprocesses. Keep `STRIPPED_API_KEY_VARS` enforced and ChatGPT-managed Codex auth (`forced_login_method="chatgpt"`) explicit. Never run intentional quota-exhaustion tests.
- **Official Entrypoints Only**: No GUI automation, terminal keystroke injection, or unofficial internal RPC/CSRF scraping. Use only official interfaces (Codex CLI `codex exec`, and Antigravity official Sidecar `agentapi`).
- **Human-Centric Control**:
  - Only an authenticated Owner session (one-time bootstrap → `HttpOnly; SameSite=Strict` cookie + CSRF header) may adopt items onto the official board (`/adopt`), resume halted rooms (`/resume`), or resolve `delivery_unknown` holds.
  - Experiment rooms (`experiment_mode=True`) and `--experiment-no-adopt` servers MUST reject `/adopt` with HTTP 403.
  - Default automated Codex review after a lead answer is capped at 1 review per completed artifact; never trigger unbounded AI-to-AI rebuttal loops.
- **Deterministic Failure Isolation**:
  - Preserve pre-dispatch persistent `room_budget` reservation, persistent `delivery_unknown` lane quarantine, UI lease disconnection hold, serialized launch/stop process gating, cross-platform `SingleInstanceLock`, and single-store atomic persistence (`cockpit_state.json`).
- **Honest Verification Discipline**: Distinguish clearly between:
  1. Implemented & simulated/unit-tested
  2. Live-observed on official connections
  3. Core experience evidenced
  4. Owner-adopted
  Never claim unverified live behavior as verified.

---

## 5. Public Repository Hygiene

- Never commit local runtime files (`runtime/`), credentials, API keys, personal emails, or machine-specific local paths (`C:\Users\...`, etc.).
- Use a privacy-safe commit email (e.g., GitHub `users.noreply.github.com`).
- Keep changes scoped to this repository; do not inspect or modify sibling workspaces or parent repositories.
