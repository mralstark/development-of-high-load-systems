"""Validate saved operational evidence, including post-reconnection progress."""
from datetime import datetime


def network_check_passed(data):
    try:
        return bool(data.get("passed") and data.get("schema_version", 0) >= 2 and
                    data["phase"] == "reconnected" and data["disconnected_seconds"] >= 60 and
                    data["during"]["errors"] > data["before"]["errors"] and
                    data["reconnected"]["events"] >= data["during"]["events"] and
                    data["after"]["events"] > data["reconnected"]["events"])
    except (KeyError, TypeError):
        return False


def restart_check_passed(data, network=None):
    rows = data.get("results", [])
    if not rows or not all(row.get("valid") for row in rows):
        return False
    if network is None:
        return True
    try:
        parse = lambda t: datetime.fromisoformat(t.replace("Z", "+00:00"))
        return parse(data["checked_at"]) >= parse(network["finished_at"])
    except (KeyError, TypeError, ValueError):
        return False
