"""Non-interactive cards and a temporary, offline claim ledger."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from ringcentral_connector import alerts as e
from scripts.save_token import save


def payload():
    return {"title": "Fixture alert", "activity": "legacy", "icon": "legacy", "attachments": [
        {"type": "AdaptiveCard", "version": "1.0", "body": [{"type": "TextBlock", "text": "Fixture details", "weight": "bolder"}]}]}


class Delivery(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name)
        (self.home / "ringcentral.json").write_text(json.dumps({
            "bot_id": "777", "primary_user_id": "301", "primary_dm_id": "401",
            "teams": {"502": "Support Team"}, "alert_team_id": "502",
        }))
        save(self.home, "offline-test-only")
        self.enterContext(patch.object(e, "get_hermes_home", return_value=self.home))
        self.gate = self.enterContext(patch.object(e, "platform_gate_env", return_value="502"))
        self.enterContext(patch.object(e.rc, "make_session", return_value=MagicMock()))
        self.bot = self.enterContext(patch.object(e.rc, "bot_identity", AsyncMock(return_value="777")))
        self.request = self.enterContext(patch.object(e.rc, "request", AsyncMock()))
        self.team = {"id": "502", "name": "Support Team", "type": "Team", "status": "Active", "public": False}
        self.detail = {"id": "123", "chatIds": ["502"], "creator": {"id": "777"}, "type": "AdaptiveCard"}

    async def test_verified_receipt_and_no_replay(self):
        self.request.side_effect = [self.team, {"id": "123"}, self.detail]
        for _ in range(2):
            self.assertEqual(await e.post_alert("demo", "open", payload()), e.Receipt("accepted", "123"))
        self.assertEqual([(a.args[2], a.args[3]) for a in self.request.await_args_list], [
            ("GET", "/team-messaging/v1/teams/502"), ("POST", "/team-messaging/v1/chats/502/adaptive-cards"),
            ("GET", "/team-messaging/v1/adaptive-cards/123")])
        card = self.request.await_args_list[1].kwargs["data"]
        self.assertEqual([x["text"] for x in card["body"]], ["Fixture alert", "Fixture details"])
        self.assertEqual(card["body"][1]["weight"], "Bolder")
        self.assertNotIn("activity", card)
        with closing(sqlite3.connect(self.home / "alert-live/delivery.sqlite")) as db:
            self.assertEqual(db.execute("SELECT * FROM ringcentral_bot_receipts").fetchall(),
                             [("demo", "open", "123", "502", "777")])

    async def test_private_team_and_bot_required(self):
        self.request.side_effect = [{**self.team, "public": True}, {**self.team, "name": "Another team"}]
        for key in ("public", "renamed", "bot"):
            if key == "bot":
                self.bot.return_value = "888"
            self.assertEqual((await e.post_alert(key, "test", payload())).state, "unconfirmed")
        self.assertTrue(all(a.args[2] == "GET" for a in self.request.await_args_list))

    async def test_uncertain_or_wrong_destination_never_replayed(self):
        self.request.side_effect = [self.team, TimeoutError(), self.team, {"id": "123"},
                                    {**self.detail, "chatIds": ["501"]}]
        for _ in range(2):
            self.assertEqual(await e.post_alert("demo", "one", payload()), e.Receipt("uncertain"))
            self.assertEqual(await e.post_alert("demo", "two", payload()), e.Receipt("unconfirmed", "123"))
        self.assertEqual(self.request.await_count, 5)

    async def test_interactive_card_refused(self):
        data = payload()
        data["attachments"][0]["actions"] = [{"type": "Action.Submit"}]
        with self.assertRaises(ValueError):
            await e.post_alert("demo", "test", data)
        self.request.assert_not_awaited()

    async def test_disabled_or_paused(self):
        self.gate.return_value = ""
        with self.assertRaises(e.rc.CheckError):
            await e.post_alert("demo", "test", payload())
        self.gate.return_value = "502"
        root = self.home / "alert-live"
        root.mkdir(mode=0o700)
        (root / "pause-rc").touch()
        self.assertEqual(await e.post_alert("demo", "test", payload()), e.Receipt("paused"))
        self.request.assert_not_awaited()
