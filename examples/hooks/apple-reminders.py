#!/usr/bin/env python3
"""Example BatonBird reaction_hooks handler for macOS Apple Reminders.

Reads a single BatonBird reaction hook JSON payload from stdin and creates a
Reminder via `osascript` using argv parameter passing (zero shell interpolation,
zero third-party dependencies).

Configure in `daemon.json`:
  "reaction_hooks": [
    {
      "emoji": "📌",
      "command": ["/usr/bin/python3", "/path/to/apple-reminders.py", "--list", "Inbox"],
      "ack_emoji": "✅",
      "fail_emoji": "⚠️",
      "timeout_sec": 15
    }
  ]
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys

APPLESCRIPT = r"""
on run argv
    set listName to item 1 of argv
    set itemTitle to item 2 of argv
    set itemBody to item 3 of argv
    tell application "Reminders"
        if exists list listName then
            set targetList to list listName
        else
            set targetList to default list
        end if
        tell targetList
            make new reminder with properties {name:itemTitle, body:itemBody}
        end tell
    end tell
    return "ok"
end run
"""


def clip(text: str, limit: int) -> str:
    text = text.strip()
    if len(text) <= limit:
        return text
    return text[: max(limit - 1, 0)].rstrip() + "…"


def build_reminder(payload: dict) -> tuple[str, str]:
    title = (
        payload.get("extracted_title")
        or payload.get("embed_title")
        or payload.get("referenced_title")
        or payload.get("content")
        or f"Discord message ({payload.get('emoji', '')})"
    )
    title = clip(str(title).replace("\n", " "), 120) or "Discord follow-up"

    jump_url = str(payload.get("jump_url") or "").strip()

    summary_parts: list[str] = []
    extracted = str(payload.get("extracted_text") or "").strip()
    raw_content = str(payload.get("content") or "").strip()
    if extracted:
        summary_parts.append(extracted)
    elif raw_content:
        summary_parts.append(raw_content)

    ref_text = str(payload.get("referenced_text") or "").strip()
    if ref_text and ref_text not in extracted:
        summary_parts.append(f"Referenced:\n{ref_text}")

    channel_id = str(payload.get("channel_id") or "").strip()
    message_id = str(payload.get("message_id") or "").strip()
    if channel_id and message_id:
        footer = f"---\n[bb:{channel_id}:{message_id}]"
    elif message_id:
        footer = f"---\n[bb:{message_id}]"
    else:
        footer = ""

    # Pin jump_url at line 1 and the [bb:...] anchor at the bottom so long
    # summaries can never truncate either field in plain-text Apple Reminders.
    max_body = 4000
    summary = "\n\n".join(summary_parts).strip()
    if summary:
        reserved = 0
        if jump_url:
            reserved += len(jump_url) + 2
        if footer:
            reserved += len(footer) + 2
        budget = max(max_body - reserved, 0)
        summary = clip(summary, budget) if budget > 0 else ""

    body_parts = [part for part in (jump_url, summary, footer) if part]
    body = "\n\n".join(body_parts)
    if len(body) > max_body:
        body = clip(body, max_body)
    return title, body


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Create an Apple Reminder from a BatonBird reaction_hooks JSON event."
    )
    parser.add_argument(
        "--list",
        default="Reminders",
        dest="list_name",
        help="Target Reminders list name (falls back to default list if missing).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the parsed title and body without calling osascript.",
    )
    args = parser.parse_args()

    raw = sys.stdin.read()
    if not raw.strip():
        print("empty stdin payload", file=sys.stderr)
        return 2

    payload = json.loads(raw)
    if not isinstance(payload, dict):
        print("expected JSON object on stdin", file=sys.stderr)
        return 2

    title, body = build_reminder(payload)
    if args.dry_run:
        print(json.dumps({"list": args.list_name, "title": title, "body": body}))
        return 0

    if sys.platform != "darwin":
        print("osascript requires macOS", file=sys.stderr)
        return 1

    proc = subprocess.run(
        ["/usr/bin/osascript", "-e", APPLESCRIPT, args.list_name, title, body],
        capture_output=True,
        text=True,
        timeout=12,
        check=False,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "osascript failed").strip()
        print(err[:500], file=sys.stderr)
        return proc.returncode or 1

    # Return optional JSON receipt note (<= 80 chars) for lifecycle hooks;
    # reaction_hooks ignore stdout and apply ack_emoji on exit code 0.
    print(json.dumps({"note": clip(f"Saved: {title}", 80)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
