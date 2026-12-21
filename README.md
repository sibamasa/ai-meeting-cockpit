# AI Meeting Cockpit

[![CI](https://github.com/sibamasa/ai-meeting-cockpit/actions/workflows/ci.yml/badge.svg)](https://github.com/sibamasa/ai-meeting-cockpit/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](./LICENSE)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](./pyproject.toml)

**[日本語版 README はこちら (README.ja.md)](./README.ja.md)**

A **local-first, human-in-the-loop multi-AI meeting cockpit** exploring deterministic safety boundaries for multi-agent deliberation.

> **Project Status**: Experimental research prototype & reference implementation (Stage A safety boundaries complete and verified with 72 standard-library unit & fault-boundary tests; Stage B deliberation protocol in progress).

---

## Why This Project Exists

Putting multiple AI models in the same discussion quickly breaks down without hard operational boundaries:

- **Silent runaway loops & unexpected billing**: Uncapped agent-to-agent replies or accidental fallback to metered API keys.
- **Premature consensus & stale overwrites**: Late responses overwriting current decisions, or unreviewed silence being misread as agreement.
- **Cross-room & memory contamination**: Conversations, threads, or global CLI memories leaking across unrelated projects.
- **Unclear failure recovery**: Ambiguous timeouts or process crashes causing blind retries and duplicate executions.

**AI Meeting Cockpit** treats these failure modes as **first-class local state-machine invariants** ("Outer Hard Lock") separated from the evolving conversation/context mechanics ("Inner Context Valve"):

1. **Draft vs. Commit**: Owners collect notes freely without launching any AI until explicitly committing a turn.
2. **Bounded Auto-Review (Hand-Raise Pattern)**: After a lead AI posts a completed answer, **OpenAI Codex CLI (`codex exec`)** automatically performs **at most one** structured objection check (`app/review_schema.json`). Quiet when no objection; raises a collapsible hand-raise with evidence when a constraint is violated—and **never triggers an automatic rebuttal loop**.
3. **Human-Only Adoption**: Only an authenticated Owner session can adopt items onto the official board (`/adopt`). AI outputs never mutate accepted decisions.
4. **Zero Metered API Key Fallback**: Subprocess environments explicitly strip pay-as-you-go API keys (`OPENAI_API_KEY`, `CODEX_API_KEY`, `GEMINI_API_KEY`, etc.) and lock Codex to ChatGPT-managed authentication with memory isolation (`--disable memories -c forced_login_method="chatgpt"`).

---

## Screenshots

### Automatic Objection Hand-Raise (Codex Review + Detail Panel)
![Codex automatic hand-raise and evidence panel](./docs/images/cockpit-handup.png)

### Unified Meeting Stream & Direct Codex Turn
![Meeting stream and direct Codex turn](./docs/images/cockpit-main.png)

### Human-Only Official Decision Board
![Official decision board side panel](./docs/images/cockpit-board.png)

---

## Key Safety Guarantees (Stage A — Verified)

All core runtime components and the 72-test suite run on **Python 3.11+ standard library only** (zero third-party runtime dependencies):

- **Serialized Launch / Stop Gate**: Eliminates launch-vs-stop races (`Popen` registration and stop invalidation share a short critical section); stopping a room guarantees zero fallback launches.
- **Pre-Dispatch Persistent Budget**: `room_budget` is reserved *before* spawning external calls and persisted across stop/resume and server restarts.
- **Persistent `delivery_unknown` Quarantine**: Ambiguous failures, timeouts, or crashes after dispatch intent lock the affected lane until explicit Owner reconciliation—never cleared blindly by restarts or epoch bumps.
- **UI Lease Hold**: If the Owner UI disconnects beyond the lease window, automated dispatches pause and require explicit Owner resume (reconnecting alone never resumes auto-execution).
- **Single-Store Atomic Persistence & OS Lock**: Rooms, dispatches, artifacts, reviews, and external session bindings commit atomically to a single JSON store (`cockpit_state.json`), protected by a cross-platform non-blocking OS lock (`msvcrt` on Windows / `fcntl` on POSIX).
- **Owner Session Boundary**: Sensitive controls (`/adopt`, `/resume`, `/resolve-delivery-unknown`, `/api/ui/heartbeat`) require a one-time bootstrap URL redeemed into an `HttpOnly; SameSite=Strict` cookie paired with a CSRF header (`X-Cockpit-Owner-Token`). Experiment rooms (`experiment_mode=True` or `--experiment-no-adopt`) unconditionally return HTTP `403` on `/adopt`.

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) for the full architecture and failure boundary matrix (`F01`–`F10`).

---

## Quickstart (Simulated Mode — Zero API Keys or External Tools Required)

You can run the full test suite and try the local cockpit UI on **Linux, macOS, or Windows** with Python 3.11+ alone.

### 1. Clone and Run All 72 Tests

```bash
git clone https://github.com/sibamasa/ai-meeting-cockpit.git
cd ai-meeting-cockpit

python3 -m compileall -q app core sidecar scripts tests
python3 -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
```

*(On Windows PowerShell, use `python` instead of `python3`.)*

### 2. Start the Local Server

**Linux / macOS / Windows (cross-platform):**
```bash
python3 app/server.py --host 127.0.0.1 --port 8765
```

**Windows PowerShell helper (auto-opens the one-time Owner URL):**
```powershell
.\run_cockpit.ps1 -OpenBrowser
```

The server prints a one-time Owner URL to stdout:
```text
AI Meeting Cockpit listening on http://127.0.0.1:8765
Owner URL (one-time): http://127.0.0.1:8765/?owner_bootstrap=<one-time-token>
```

Open that URL in your browser (local `127.0.0.1` only). Without live AI bridges connected, you can immediately explore room separation, memo staging, simulated turns, hand-raise reviews, stop/resume controls, and Owner-only board adoption.

---

## Optional Live AI Connections

Live connections use **official entrypoints only** (no GUI automation, no API key fallback):

1. **OpenAI Codex CLI (Auto-Reviewer & Direct Participant)**
   - Install and sign in to the official Codex CLI with your ChatGPT account (`codex login status` → `Logged in using ChatGPT`).
   - `app/live_adapters.py` discovers `codex` on `PATH` (or via `CODEX_EXE` / Windows `%LOCALAPPDATA%\OpenAI\Codex\bin\*\codex.exe`), strips metered API key environment variables, disables cross-project memories, and enforces structured JSON schema output (`app/review_schema.json`).
2. **Antigravity App Official Sidecar (Lead Participant Bridge)**
   - Register the official Sidecar bridge using `python sidecar/install_sidecar.py` (writes `~/.gemini/config/sidecars/ai-meeting-cockpit-bridge/sidecar.json` and communicates exclusively via official `agentapi`).

---

## Working with OpenAI Codex (CLI & Cloud)

This repository is designed to be developed and verified directly with **OpenAI Codex**:

- Root [AGENTS.md](./AGENTS.md) defines the verification commands, UI two-stage gate, and hard safety invariants so Codex Cloud and Codex CLI follow the same boundaries automatically.
- Because the core test suite uses only the Python standard library, a Codex Cloud Linux environment needs **zero `pip install` steps**—just set the verification command to:
  ```bash
  python3 -m unittest tests/test_controller.py tests/test_fault_boundaries.py -v
  ```

---

## Repository Structure

```text
ai-meeting-cockpit/
├── app/
│   ├── server.py            # Local HTTP server, Owner session auth, worker runtime
│   ├── live_adapters.py     # Codex CLI & simulated adapters (API-key stripped, memory isolated)
│   ├── neon_post.py         # Verbatim post helper for Sidecar lead replies
│   ├── review_schema.json   # JSON Schema for structured Codex objection reviews
│   └── static/index.html    # Zero-build local web cockpit UI
├── core/
│   ├── controller.py        # State machine, safety guards, ContextValve
│   ├── models.py            # Domain models & revision/epoch types
│   ├── store.py             # Atomic JSON persistence
│   └── lock.py              # Cross-platform non-blocking OS file lock
├── sidecar/
│   ├── neon_bridge.py       # Optional official Antigravity Sidecar bridge (`agentapi`)
│   └── install_sidecar.py   # Sidecar manifest installer
├── scripts/
│   ├── verify_g0_live.py    # Live verification harness (official boundaries only)
│   └── capture_handoff_shots.py
├── tests/
│   ├── test_controller.py       # Core state-machine & room-isolation tests
│   ├── test_fault_boundaries.py # Stage A fault-injection & race-condition tests
│   └── test_ui_e2e.py           # Optional Playwright browser E2E tests
├── docs/
│   ├── ARCHITECTURE.md      # Outer Hard Lock × Inner Context Valve & F01-F10 matrix
│   ├── ROADMAP.md           # Stage A → B → C experimental roadmap
│   └── images/              # UI screenshots
├── AGENTS.md                # Development & AI-agent safety rules
├── pyproject.toml           # Python 3.11+ package metadata (0 runtime deps)
└── LICENSE                  # Apache License 2.0
```

---

## Roadmap & Honest Verification Scope

See [docs/ROADMAP.md](./docs/ROADMAP.md) for the staged research plan:

- **Stage A (Done)**: Execution safety boundaries, single-store atomicity, Owner auth, and 72 unit/fault-boundary tests.
- **Stage B (In Progress)**: Experiment-room deliberation protocol—blind independent opening (`Layer 0`), candidate pool with validity conditions, `ChapterHandoff`, and 3-axis pacing (`L4`).
- **Stage C (Planned)**: Single-factor ablation studies (e.g., blind vs. anchored opening, candidate preservation vs. naive summarization, `codex exec fork` comparisons).

---

## License

Licensed under the [Apache License, Version 2.0](./LICENSE).
