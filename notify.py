"""
Failure notification for the MAPC trails pipeline.

Posts to a Slack incoming webhook. NEVER raises -- a failing notifier must not
take out a run that would otherwise have succeeded. Call once, from the entry
point, with the exit code. Requires SLACK_WEBHOOK_URL in the environment, so
something must have loaded .env before this is called.
"""
import json
import logging
import os
import socket
import urllib.request

log = logging.getLogger(__name__)

EXIT_OK     = 0   # did what it was asked
EXIT_FAILED = 1   # a layer or a step failed
EXIT_GUARD  = 2   # upstream stage missing or stale -- declined to run
EXIT_NOOP   = 3   # ran, wrote nothing by design (dry run)

_LABEL = {EXIT_OK: "OK", EXIT_FAILED: "FAILED",
          EXIT_GUARD: "BLOCKED", EXIT_NOOP: "NOTHING WRITTEN"}


def notify(script, code, detail="", log_file=None, heartbeat=False):
    """Post one line to Slack. Silent on success unless heartbeat=True.

    Only the last stage in the chain should pass heartbeat=True. A weekly OK
    from the tile job proves every upstream stage ran.
    """
    if code == EXIT_OK and not heartbeat:
        return
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        log.warning("SLACK_WEBHOOK_URL not set -- no notification sent.")
        return
    lines = [f"*{script}* -- {_LABEL.get(code, code)} (exit {code})",
             f"host: {socket.gethostname()}"]
    if detail:
        lines.append(detail)
    if log_file:
        lines.append(f"log: {log_file}")
    try:
        req = urllib.request.Request(
            url,
            data=json.dumps({"text": "\n".join(lines)}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req, timeout=10)
    except Exception as e:
        log.warning(f"Could not send the Slack notification: {e}")
