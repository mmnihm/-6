"""Which build is actually running.

Rebuilding the container and wondering whether the process really picked up the
new code used to cost hours of guessing (comparing response sizes and image
timestamps). The commit is baked in at build time and reported by /healthz.
"""

import os
import time

_STARTED_AT = time.time()
_cached = {"value": None}


def version() -> str:
    if _cached["value"]:
        return _cached["value"]
    value = os.getenv("APP_VERSION", "").strip()
    if not value:
        value = _version_from_file()
    if not value:
        value = _version_from_checkout()
    _cached["value"] = value or "dev"
    return _cached["value"]


def _version_from_file() -> str:
    """The image bakes its commit into VERSION at build time."""
    try:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "VERSION"), "r",
                  encoding="utf-8") as handle:
            return handle.read().strip()
    except OSError:
        return ""


def _version_from_checkout() -> str:
    """Fall back to git when running from a working copy (tests, local dev)."""
    base = os.path.dirname(os.path.abspath(__file__))
    try:
        with open(os.path.join(base, ".git", "HEAD"), "r", encoding="utf-8") as handle:
            head = handle.read().strip()
        if head.startswith("ref:"):
            ref = head.split(":", 1)[1].strip()
            with open(os.path.join(base, ".git", ref), "r", encoding="utf-8") as handle:
                head = handle.read().strip()
        return head[:7]
    except OSError:
        return ""


def started_at() -> float:
    return _STARTED_AT


def uptime_seconds() -> int:
    return max(0, int(time.time() - _STARTED_AT))


def uptime_text() -> str:
    total = uptime_seconds()
    days, rest = divmod(total, 86400)
    hours, rest = divmod(rest, 3600)
    minutes = rest // 60
    if days:
        return "%d 天 %d 小时" % (days, hours)
    if hours:
        return "%d 小时 %d 分" % (hours, minutes)
    return "%d 分钟" % minutes