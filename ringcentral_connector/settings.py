"""Profile-local routing configuration. Never infer access from a display name."""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat

from .protocol import CheckError, valid_id

TOKEN_FILE = ".ringcentral-token"
TEAM_ALLOW = "RINGCENTRAL_GROUP_ALLOWED_CHATS"


def enabled_teams(routes, raw):
    entries = [item.strip() for item in (raw or "").split(",")]
    if len(set(entries)) != len(entries) or not all(item in routes.teams for item in entries):
        return frozenset()
    return frozenset(entries)


@dataclass(frozen=True)
class Settings:
    bot_id: str
    primary_user_id: str
    primary_dm_id: str
    teams: dict[str, str]
    alert_team_id: str | None = None


def _unique_keys(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise CheckError("Duplicate field or team in ringcentral.json.")
    return values


def _id(value):
    return isinstance(value, str) and valid_id(value)


def read_settings(home: Path) -> Settings:
    try:
        data = json.loads((home / "ringcentral.json").read_text(encoding="utf-8"),
                          object_pairs_hook=_unique_keys)
    except (OSError, ValueError) as exc:
        raise CheckError("Missing or unreadable ringcentral.json in the profile.") from exc
    required = {"bot_id", "primary_user_id", "primary_dm_id"}
    if (not isinstance(data, dict) or not required.issubset(data)
            or data.keys() - required - {"teams", "alert_team_id"}
            or not all(_id(data[k]) for k in required)
            or data["bot_id"] == data["primary_user_id"]):
        raise CheckError("Check the bot, user and DM IDs in ringcentral.json. Use numeric strings.")
    teams = data.get("teams", {})
    if (not isinstance(teams, dict) or data["primary_dm_id"] in teams
            or any(not _id(k) or not isinstance(v, str) or not v.strip() or not v.isprintable()
                   or len(v) > 255 for k, v in teams.items())):
        raise CheckError("Expected an object mapping private team IDs to exact names.")
    alert = data.get("alert_team_id")
    if alert is not None and (not _id(alert) or alert not in teams):
        raise CheckError("alert_team_id must reference a configured private team.")
    return Settings(data["bot_id"], data["primary_user_id"], data["primary_dm_id"], teams, alert)


def credential(home: Path) -> str:
    """Read one local secret without following links or putting it in an environment."""
    fd = os.open(home / TOKEN_FILE, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as handle:
        info = os.fstat(handle.fileno())
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.geteuid() or info.st_nlink != 1 or info.st_size > 16384):
            raise CheckError("Expected a private, owner-only token file with mode 0600.")
        value = handle.read().decode("ascii").strip()
        if not value or not value.isprintable() or " " in value:
            raise CheckError("Invalid token file format.")
        return value
