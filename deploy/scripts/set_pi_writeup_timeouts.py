#!/usr/bin/env python3
"""Run inside muteki-web-1; shortens stalled writeup Pi RPC requests."""

import glob
import json
import os
import shutil
import sys

root = sys.argv[1] if len(sys.argv) > 1 else (
    "/var/lib/docker/volumes/muteki_data/_data/state/runtime-credentials"
)
updated = 0
for path in glob.glob(root + "/**/pi-agent/*/settings.json", recursive=True):
    try:
        with open(path, encoding="utf-8") as handle:
            settings = json.load(handle)
    except (OSError, ValueError):
        continue
    if "httpIdleTimeoutMs" not in settings and "retry" not in settings:
        continue
    backup = path + ".pre-writeup-timeout"
    if not os.path.exists(backup):
        shutil.copy2(path, backup)
    settings.setdefault("retry", {}).setdefault("provider", {})
    settings["retry"]["provider"]["timeoutMs"] = 90_000
    settings["retry"]["provider"]["maxRetries"] = 1
    settings["httpIdleTimeoutMs"] = 30_000
    settings["requestTimeoutMs"] = 120_000
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(settings, handle, separators=(",", ":"))
    os.replace(temporary, path)
    updated += 1
    print("updated", path)

if not updated:
    raise SystemExit("No Pi credential settings.json files found under " + root)
