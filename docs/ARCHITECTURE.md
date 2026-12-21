# Architecture — Outer Hard Lock × Inner Context Valve

AI Meeting Cockpit is structured around a strict separation between **immutable execution safety boundaries ("Outer Hard Lock")** and **replaceable multi-AI deliberation routing ("Inner Context Valve")**.

---

## 1. Core Architectural Principle

```mermaid
flowchart TD
  U["Owner Input (Memos / Explicit Commit / Direction)"] --> API["Local HTTP Server (127.0.0.1)\nOne-Time Bootstrap -> HttpOnly Cookie + CSRF"]
  API --> HL{"Outer Hard Lock (core/controller.py)\nStop / Epoch / Budget Pre-Reserve / UI Lease / Delivery-Unknown"}
  HL -->|Denied| SAFE["Blocked Safely (0 External Spawns)"]
  HL -->|Allowed| STORE["Atomic Single Store (cockpit_state.json)\n+ Cross-Platform OS Lock (core/lock.py)"]
  STORE --> CV["Inner Context Valve (ContextValve)\nRoom-Scoped Snapshot & Revision Tracking"]
  CV --> LEAD["Lead AI Adapter (Simulated or Official Sidecar agentapi)"]
  LEAD --> ART["Verbatim Completed Artifact (r, b, epoch)"]
  ART --> HL2{"Single Acceptance Gate & 1-Review Cap"}
  HL2 --> REV["Reviewer Adapter (Simulated or Codex CLI `codex exec`)\nAPI Keys Stripped / Memories Disabled / JSON Schema"]
  REV --> HANDUP["Quiet Confirmation OR Evidence-Backed Hand-Raise\n(Never Triggers Auto-Rebuttal or Auto-Adopt)"]
  HANDUP --> BOARD["Official Board (Owner-Only /adopt)"]
```

### Outer Hard Lock (Never Relaxed)
Implemented across `core/controller.py`, `core/lock.py`, `core/store.py`, `app/server.py`, `app/live_adapters.py`, and `sidecar/neon_bridge.py`:

- **Billing Isolation**: Strips `OPENAI_API_KEY`, `CODEX_API_KEY`, `OPENAI_BASE_URL`, `OPENAI_API_BASE`, `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `ANTHROPIC_API_KEY`, and `COCKPIT_OWNER_BOOTSTRAP_TOKEN` from every child process. Locks Codex CLI invocations to `-c forced_login_method="chatgpt"` and disables cross-project memory reads/writes (`--disable memories -c memories.use_memories=false -c memories.generate_memories=false`).
- **Room & Revision Isolation**: Every dispatch, artifact, and review carries `(room_id, room_epoch, context_revision, board_revision)`. Late arrivals from older epochs or revisions are never dropped silently and never overwrite the current official board; they are retained as immutable records with explicit staleness metadata.
- **Single-Store Atomicity**: Room state, dispatches, artifacts, reviews, persistent `room_budget_usage`, `delivery_unknown_lanes`, and room-scoped external session IDs commit together in one atomic JSON replacement (`cockpit_state.json`).

### Inner Context Valve & Deliberation Meta-Observation (Designed to Evolve)
Encapsulated in `ContextValve` (`core/controller.py`) and `core/deliberation.py` so deliberation mechanics can iterate in Stage B/C without weakening any Outer Hard Lock invariant:

- **Context Selection & Continuity**: Preserves warm external threads across normal revisions and gentle pauses, retiring/tainting external sessions only on integrity hazards (communication failure, `delivery_unknown`, forced interruption, quota halt, unverified origin).
- **Non-Destructive Late Evidence**: Retains superseded answers and objections as timestamped immutable fragments so future reflection/recall can still inspect them.
- **4-Layer Separation (`FACT` / `OWNER` / `AI_INTERP` / `ADOPTED`)**: Physically separates hard external reality injections (`REALITY_INJECTION`: screenshots, code diffs, error logs, primary excerpts — authenticated Owner-only), Owner minimal signals (authenticated Owner-only), AI interpretations, and Owner-adopted decisions inside the single atomic store. Routine local `/send` turns keep the loopback UX boundary while recording exact verified attribution (`owner` vs `local_user`). AI verbal self-explanations are quarantined under `self_report_optional` (`UNVERIFIED_SELF_REPORT`) and stripped before re-injecting prior snapshots into model prompts.
- **Two-Phase Silence (`BRAKE_SILENCE` vs `MATURATION_SILENCE`)**: Separates Owner-triggered brake silence (halting automatic follow-up inertia and blocking unspawned review launches under the serialized launch gate without tainting warm sessions; only explicit Owner-authenticated release clears it) from maturation silence (holding unresolved hypotheses without collapsing prematurely).
- **Time-Axis Field & Trigger-Reflex Observation**: Tracks deterministic activation decay from immutable `(activation, last_activated_at)` base pairs and mode-isolated cross-context resurfacing (`resurfaced`) over time alongside objective before/after behavioral reflexes evaluated strictly against the exact trigger excerpts delivered in that dispatch (`GROUNDED_INITIAL_WITH_FACT`, `FACT_GROUNDED_DIVERGENT`, `FACT_GROUNDED_SIMILAR`, `FRICTION_ADDRESSED`, `SURFACE_SMOOTHING_RISK`, `HELD_SILENCE`, `CROSS_OBJECTION`, `AUDIT_FAILED`) without forcing humans to click classification buttons.
- **Pluggable Independent Meta-Observer Port (`MetaObserverProtocol`)**: Decouples room self-observation from conversational participants via deep-copied read-only inputs with explicit `(now_utc, is_simulated)` scope and JSON-validated fallback. Ships with a zero-dependency `DeterministicMetaObserver` (`advisory_only=True`) surfacing `SURFACE_CURTAIN_RISK` vs `ESSENCE_LENS_SIGNAL` indicators, while canonical 4-layer `handoff_anchor` snapshots are always generated independently by the controller.

---

## 2. Four-Layer Nested Deliberation Boundaries (Stage B Target)

| Layer | Boundary | Closed / Isolated | Explicitly Passed Through |
|---|---|---|---|
| **Layer 0** | Blind Opening | The peer AI's answer for the current question (prevents anchoring bias) | Mutual reveal only after both independent short takes are persisted |
| **Layer 1** | Current `context_view` | Unfiltered full-history dumps and repetitive self-citation | Active constraints + relevant source excerpts + small candidate set (exact expanded prompt text logged) |
| **Layer 2** | Single Room | Other rooms' drafts, threads, budgets, and global CLI memories | Explicit cross-room verbatim excerpts with provenance (no shared external sessions) |
| **Layer 3** | Reality & Ownership | Automatic writes to official board (`/adopt` returns HTTP 403 in experiment rooms) | Authenticated Owner decisions, direction signals, factual corrections, real test outputs |

---

## 3. Verified Fault-Boundary Matrix (`tests/test_fault_boundaries.py`)

All boundaries below are exercised deterministically using fake adapters and race harnesses in `tests/test_controller.py` and `tests/test_fault_boundaries.py` (72 tests total, Python standard library only):

| ID | Boundary / Hazard | Verified Guarantee |
|---|---|---|
| **F01** | Stop during active `codex resume` | Never falls back to a fresh `codex exec`; late outputs are isolated. |
| **F02** | Launch-vs-stop race (`Popen` gate) | Serialized launch/stop lock ensures either 0 spawns (stop wins) or immediate registration + process-tree termination (spawn wins). |
| **F03** | Dual server launch / crash recovery | `SingleInstanceLock` (`msvcrt` / `fcntl`) blocks dual instances before workers start; orphaned `running`/`reviewing` jobs are quarantined on startup. |
| **F04** | Unauthorized or experimental `/adopt` | Requires one-time bootstrap → `HttpOnly; SameSite=Strict` cookie + `X-Cockpit-Owner-Token`; experiment rooms and `--experiment-no-adopt` always return HTTP `403`. |
| **F05** | API key leakage & memory cross-talk | Subprocess env strips all metered API keys + bootstrap secret; Codex receives explicit memory-disable and ChatGPT-login flags. |
| **F06** | Room session cross-talk | External sessions (`codex` / `neon`) are strictly room-scoped with generation/epoch binding inside the single atomic store. |
| **F07** | Ambiguous failure after dispatch intent | Persists `dispatching` intent before send; ambiguous exit codes, timeouts, or crashes enter persistent `delivery_unknown_lanes` (survives restart & epoch bumps; cleared only by explicit Owner reconciliation). Spawn failures (`FileNotFoundError`) stay cleanly distinct from post-launch failures (`rc=127`). |
| **F08** | Frozen scene snapshot write errors | Write-once snapshots (`O_CREAT | O_EXCL`) audit failures without corrupting store transactions. |
| **F09** | Quota error isolation | Quota errors halt only the affected room without API fallback; duplicate quota errors for already-settled dispatches never re-halt a resumed room. |
| **F10** | Single acceptance gate, budget & UI lease | Stale `(epoch, r, b)` outputs are isolated; `room_budget` pre-reservation persists across stop/resume/restart; expired UI lease holds next auto-dispatches and reconnect heartbeats alone do not auto-resume. |

---

## 4. Honest Verification Rubric

To avoid conflating mock tests with real multi-AI effectiveness, reports and milestones separate five distinct statuses:

1. **Implemented & Unit/Fault-Tested**: Code + deterministic fake-adapter verification (no live model claims).
2. **Live-Observed**: Executed against official Codex CLI / Sidecar endpoints with traceable logs.
3. **Core Experience Evidenced**: End-to-end provenance showing candidate preservation → relation shift → concrete next action on live runs.
4. **Unverified / Not Yet Evidenced**: Explicitly recorded as open or failed observation.
5. **Owner-Adopted**: Explicitly approved by the human maintainer.
