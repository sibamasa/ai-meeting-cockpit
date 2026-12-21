"""Install and enable the official Antigravity Sidecar for ai-meeting-cockpit.

Follows https://antigravity.google/docs/sidecars:
  1. Writes ~/.gemini/config/sidecars/ai-meeting-cockpit-bridge/sidecar.json
  2. Enables "ai-meeting-cockpit-bridge" in ~/.gemini/config/config.json with the project's projectId
Does NOT alter billing, permissions, or other sidecar entries.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

SIDECAR_ID = "ai-meeting-cockpit-bridge"
REPO_ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser(description="Register official Antigravity Sidecar bridge")
    parser.add_argument("--project-id", default=os.environ.get("ANTIGRAVITY_PROJECT_ID", ""))
    parser.add_argument("--server-url", default="http://127.0.0.1:8765")
    parser.add_argument("--python", default=sys.executable)
    args = parser.parse_args()

    config_root = Path.home() / ".gemini" / "config"
    sidecar_dir = config_root / "sidecars" / SIDECAR_ID
    sidecar_dir.mkdir(parents=True, exist_ok=True)

    sidecar_manifest = {
        "display_name": "AI Meeting Cockpit Bridge",
        "description": "Bridges the local AI Meeting Cockpit server with NEON via official agentapi send-message.",
        "command": args.python,
        "args": [str(REPO_ROOT / "sidecar" / "neon_bridge.py")],
        "env": {
            "COCKPIT_SERVER_URL": args.server_url,
            "COCKPIT_REPO_ROOT": str(REPO_ROOT),
            "COCKPIT_PYTHON_EXE": args.python,
            "PYTHONUNBUFFERED": "1",
        },
        "restart_policy": "always",
    }
    manifest_path = sidecar_dir / "sidecar.json"
    manifest_path.write_text(json.dumps(sidecar_manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Wrote {manifest_path}")

    config_path = config_root / "config.json"
    if config_path.is_file():
        cfg = json.loads(config_path.read_text(encoding="utf-8"))
    else:
        cfg = {}

    sidecars = cfg.setdefault("sidecars", {})
    entry = dict(sidecars.get(SIDECAR_ID, {}))
    entry["enabled"] = True
    if args.project_id:
        entry["projectId"] = args.project_id
    sidecars[SIDECAR_ID] = entry

    tmp = config_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(config_path)
    print(f"Enabled sidecar '{SIDECAR_ID}' in {config_path} (projectId={entry.get('projectId')})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
