"""Optional non-interactive alert delivery for a trusted, profile-scoped producer.

This library is not a gateway tool. The destination never comes from the caller.
"""
from contextlib import closing
from dataclasses import dataclass
import sqlite3
import stat

from gateway.platforms._shared import platform_gate_env
from hermes_constants import get_hermes_home

from . import protocol as rc
from .settings import TEAM_ALLOW, credential, enabled_teams, read_settings


def native_payload(webhook_shape):
    """Keep formatting but drop legacy origin fields and reject interactive content."""
    title = webhook_shape["title"]
    card, = webhook_shape["attachments"]
    if card.get("type") != "AdaptiveCard" or card.get("version") != "1.0" or card.get("actions"):
        raise ValueError("Expected a non-interactive alert card")
    if not isinstance(title, str) or not title.strip() or len(title) > 350:
        raise ValueError("Invalid alert title")
    source = card["body"]
    if not isinstance(source, list) or not 1 <= len(source) <= 40:
        raise ValueError("Invalid alert body")
    allowed = {"type", "text", "wrap", "size", "color", "weight", "spacing", "separator", "isSubtle"}
    body = [{"type": "TextBlock", "text": title, "size": "Medium", "weight": "Bolder", "wrap": True}]
    for block in source:
        if (not isinstance(block, dict) or block.keys() - allowed or block.get("type") != "TextBlock"
                or not isinstance(block.get("text"), str) or len(block["text"]) > 9000):
            raise ValueError("Expected a text-only alert card")
        body.append({k: v[:1].upper() + v[1:] if k in {"size", "color", "weight", "spacing"}
                     and isinstance(v, str) else v for k, v in block.items()})
    return {"type": "AdaptiveCard", "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
            "version": "1.0", "fallbackText": title, "body": body}


@dataclass(frozen=True)
class Receipt:
    state: str
    card_id: str | None = None


async def _send(session, token, routes, card):
    team_id = routes.alert_team_id
    try:
        if not team_id or await rc.bot_identity(session, token) != routes.bot_id:
            return Receipt("unconfirmed")
        team = await rc.request(session, token, "GET", f"/team-messaging/v1/teams/{team_id}",
                                "Alert team verification")
        if not rc.verified_private_team(team, team_id, routes.teams[team_id]):
            return Receipt("unconfirmed")
    except Exception:
        return Receipt("unconfirmed")
    # A missing acknowledgment does not mean a POST failed. Never replay one.
    try:
        result = await rc.request(session, token, "POST", f"/team-messaging/v1/chats/{team_id}/adaptive-cards",
                                  "Post alert card", data=card)
        ident = str(result.get("id"))
        if not rc.valid_id(ident):
            return Receipt("uncertain")
    except Exception:
        return Receipt("uncertain")
    try:
        detail = await rc.request(session, token, "GET", f"/team-messaging/v1/adaptive-cards/{ident}",
                                  "Verify alert card")
        if (str(detail.get("id")) == ident and detail.get("chatIds") == [team_id]
                and detail.get("type") == "AdaptiveCard" and isinstance(detail.get("creator"), dict)
                and str(detail["creator"].get("id")) == routes.bot_id):
            return Receipt("accepted", ident)
    except Exception:
        return Receipt("unconfirmed", ident)
    return Receipt("unconfirmed", ident)


async def post_alert(incident: str, stage: str, data: dict) -> Receipt:
    """Send once per incident and stage. Repeated attempts only return the stored state."""
    if not all(isinstance(k, str) and k.strip() and len(k) <= 256 for k in (incident, stage)):
        raise ValueError("Expected bounded, non-empty incident and stage keys.")
    home = get_hermes_home()
    routes = read_settings(home)
    team_id = routes.alert_team_id
    if not team_id or team_id not in enabled_teams(routes, platform_gate_env(TEAM_ALLOW)):
        raise rc.CheckError("No approved alert team for this profile.")
    card = native_payload(data)
    token = credential(home)
    root = home / "alert-live"
    root.mkdir(mode=0o700, exist_ok=True)
    path = root / "delivery.sqlite"
    if root.is_symlink() or path.is_symlink() or stat.S_IMODE(root.stat().st_mode) & 0o077:
        raise rc.CheckError("Expected a private local alert ledger directory.")
    if (root / "pause-rc").exists():
        return Receipt("paused")
    key = (incident, stage)
    with closing(sqlite3.connect(path, timeout=1)) as db:
        # Commit the claim BEFORE posting. An interrupted process leaves a durable uncertain result.
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS posts(incident TEXT, stage TEXT, state TEXT, "
                       "PRIMARY KEY(incident, stage))")
            db.execute("CREATE TABLE IF NOT EXISTS ringcentral_bot_receipts(incident TEXT, stage TEXT, "
                       "card_id TEXT, chat_id TEXT, bot_id TEXT, PRIMARY KEY(incident, stage))")
            if not db.execute("INSERT OR IGNORE INTO posts(incident, stage, state) VALUES (?, ?, 'uncertain')",
                              key).rowcount:
                row = db.execute("SELECT p.state, r.card_id FROM posts p LEFT JOIN ringcentral_bot_receipts r "
                                 "USING(incident, stage) WHERE p.incident=? AND p.stage=?",
                                 key).fetchone()
                return Receipt(*row) if row else Receipt("uncertain")
        async with rc.make_session() as session:
            result = await _send(session, token, routes, card)
        with db:
            if result.card_id:
                db.execute("INSERT INTO ringcentral_bot_receipts VALUES(?,?,?,?,?)",
                           (*key, result.card_id, team_id, routes.bot_id))
            db.execute("UPDATE posts SET state=? WHERE incident=? AND stage=?", (result.state, *key))
        return result
