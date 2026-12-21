"""CLI helper used by NEON inside an Antigravity conversation to post its verbatim answer."""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Post NEON's verbatim meeting response to the local cockpit server."
    )
    parser.add_argument("--url", default="http://127.0.0.1:8765", help="Cockpit server base URL")
    parser.add_argument("--room", required=True, help="Room ID (e.g. room-a)")
    parser.add_argument("--dispatch", required=True, help="Dispatch ID assigned to this turn")
    parser.add_argument("--speaker", default="neon", help="Speaker ID (default: neon)")
    parser.add_argument("--text", default=None, help="Response text directly")
    parser.add_argument("--text-file", default=None, help="UTF-8 file containing response text")
    parser.add_argument("--conversation-id", default="", help="Optional Antigravity conversation ID")
    args = parser.parse_args()

    if args.text_file:
        content = Path(args.text_file).read_text(encoding="utf-8").strip()
    elif args.text is not None:
        content = args.text.strip()
    else:
        content = sys.stdin.read().strip()

    if not content:
        print("ERROR: response text is empty", file=sys.stderr)
        return 2

    payload = {
        "dispatch_id": args.dispatch,
        "speaker": args.speaker,
        "content": content,
        "is_simulated": False,
        "usage_observable": {
            "observed": False,
            "source": "antigravity_neon_conversation",
            "conversation_id": args.conversation_id or None,
        },
    }
    endpoint = f"{args.url.rstrip('/')}/api/rooms/{args.room}/lead-response"
    req = urllib.request.Request(
        endpoint,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json; charset=utf-8", "X-Cockpit-Actor": "agent"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8")
            print(body)
            return 0
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")
        print(f"HTTP {exc.code}: {err_body}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
