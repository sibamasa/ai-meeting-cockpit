# Roadmap

This project follows an evidence-first staged roadmap. Each stage has explicit exit criteria and distinguishes deterministic harness verification from live multi-AI observation.

---

## Stage A — Safety Boundaries & Deterministic Control (Completed)

**Goal**: Prove that local orchestration, failure isolation, human-only adoption, and zero-API-fallback boundaries hold deterministically before expanding deliberation autonomy.

- [x] Core state machine with draft vs. commit revisions (`context_revision`, `board_revision`, `room_epoch`) and strict room isolation (`core/controller.py`, `core/models.py`)
- [x] Atomic single-store JSON persistence (`core/store.py`) and cross-platform non-blocking OS lock (`core/lock.py`)
- [x] Serialized launch/stop process gate and Windows/POSIX termination handling
- [x] Pre-dispatch persistent `room_budget` reservation across stop/resume/restart
- [x] Persistent `delivery_unknown` lane quarantine (explicit Owner reconciliation only)
- [x] UI lease hold on disconnect (reconnect heartbeat alone never auto-resumes)
- [x] One-time Owner bootstrap URL → `HttpOnly; SameSite=Strict` cookie + CSRF header; unconditional HTTP `403` `/adopt` block on experiment rooms and `--experiment-no-adopt`
- [x] Metered API key env stripping + Codex ChatGPT-auth / memory-isolation flags (`app/live_adapters.py`)
- [x] Official Antigravity Sidecar bridge (`sidecar/neon_bridge.py`) and minimal chat-first cockpit UI (`app/static/index.html`)
- [x] 72 automated unit and fault-boundary tests running on Python 3.11+ standard library only (`tests/test_controller.py`, `tests/test_fault_boundaries.py`)
- [x] Public Apache-2.0 release packaging & cross-platform GitHub Actions CI

---

## Stage B — Structured Multi-AI Deliberation Prototype (In Progress)

**Goal**: Test whether keeping multiple provenance-backed candidates alive (instead of collapsing immediately into a single summary) improves joint human-AI reasoning under real premise shifts.

### Stage B-1: Core Deliberation Foundation (Implemented) & Minimal Experiment UI (Gate 1)
- [x] **4-Layer Deliberation Timeline & Reality Injection (`core/deliberation.py`, `core/controller.py`, `app/server.py`)**: Separate `FACT` / `OWNER` / `AI_INTERP` / `ADOPTED`, quarantine AI verbal explanations as `UNVERIFIED_SELF_REPORT`, and support first-class `REALITY_INJECTION` events with SHA-256 provenance
- [x] **Two-Phase Silence & Time-Axis Field**: Support `BRAKE_SILENCE` (Owner brake halting auto-review inertia without tainting warm sessions; Owner-authenticated release) vs `MATURATION_SILENCE`, plus deterministic time-decay and fragment resurfacing
- [x] **Objective Trigger-Reflex & Pluggable Meta-Observer Port (`MetaObserverProtocol`)**: Zero-dependency `DeterministicMetaObserver` (`advisory_only=True`) computing `SURFACE_CURTAIN_RISK` vs `ESSENCE_LENS_SIGNAL` indicators and 4-layer `handoff_anchor` packages, with a clean port for future independent local meta-observer models
- [ ] Gate 1 HTML preview → Owner review → Gate 2 implementation (`app/static/index.html`) for:
  - Creating dedicated experiment rooms (`experiment_mode=True`)
  - Compact Owner direction/brake signals (`explore` / `unease` / `align` / `silence_brake`) and one-action reality injection
  - Quiet peripheral meta-observation cue with right-drawer 4-layer details and handoff anchor inspection

### Stage B-2: Single-Room Integrated Deliberation Loop
- [ ] **Deterministic Diff Signals (`core/signals.py`)**: Non-LLM premise/condition change detection
- [ ] **Layer 0 Blind Opening**: Independent initial takes from both models on the same frozen source slice before mutual reveal (verified for zero prior-answer leakage in actual prompt logs)
- [ ] **Candidate Pool & `ChapterHandoff` (`core/handoff.py`)**: Store non-adopted candidates with provenance and validity conditions; preserve exact expanded source excerpts across thread resets and chapter transitions
- [ ] **3-Axis Pacing (`core/policy_l4.py`)**: Separate execution action (`HOLD` / `OFFER` / `RECALL` / `ESCALATE` / `QUIESCENT`), inquiry move (`EXPLORE` / `REFRAME` / `CHECK` / `ALIGN`), and logged `context_view` assembly—all routed through the Stage A hard pre-dispatch gate
- [ ] **Fake-Adapter Integration Suite (`tests/test_integrated_flow.py`)**: Verify zero model calls in `QUIESCENT`, single-shot recovery tracking, and full provenance chain
- [ ] **Live Single-Room Observation**: Record live official runs and evaluate honestly using the 5-tier verification rubric

---

## Stage C — Controlled Single-Factor Ablations (Planned)

**Goal**: Isolate which mechanisms actually matter on real deliberation logs rather than assuming every component helps.

- [ ] Controlled 1-factor comparisons (using `codex exec fork` where applicable):
  - Candidate pool preservation vs. immediate single-summary collapse
  - Blind independent opening vs. anchored sequential opening
  - Premise-change re-framing vs. simple rephrasing
  - Two-tier effort escalation (`low` ↔ `high`) vs. constant high effort
- [ ] Publish reproducible ablation notes and decision findings
