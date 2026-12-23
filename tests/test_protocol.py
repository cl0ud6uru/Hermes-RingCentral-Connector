"""Offline contract tests. No network, model, account or token required."""

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import AsyncMock, MagicMock, patch

from ringcentral_connector import protocol as rc

PERSON = "301"


BOT = "777"
DM = "101"
CODE = "ping 123456"
PEOPLE = [{"id": BOT}, {"id": PERSON}]


def message(**body):
    return [
        {"type": "ServerNotification"},
        {"event": rc.POSTS, "ownerId": BOT, "subscriptionId": "test-sub",
         "body": {"eventType": "PostAdded", "type": "TextMessage", "id": "42",
                  "creatorId": PERSON, "text": CODE, "groupId": DM, **body}},
    ]


def reply(data, status=200):
    context = MagicMock()
    context.__aenter__.return_value = MagicMock(status=status, json=AsyncMock(return_value=data))
    return context


class TestCheck(unittest.IsolatedAsyncioTestCase):
    def test_event_scope(self):
        def match(pair):
            return rc.matching_chat(*pair, BOT, "test-sub", CODE, PERSON)

        self.assertEqual(match(message()), DM)
        for changed in (dict(creatorId="321"), dict(creatorId=BOT), dict(text="ping 654321"),
                        dict(attachments=[{}]), dict(groupId="1/2"), dict(id=None),
                        dict(eventType="PostChanged"), dict(type="Card")):
            self.assertIsNone(match(message(**changed)))
        for field in ("event", "ownerId", "subscriptionId"):
            event = message()
            event[1][field] = "another"
            self.assertIsNone(match(event))

    def test_rejects_teams_and_wrong_members(self):
        direct = {"type": "Direct", "id": DM, "members": PEOPLE}
        self.assertTrue(rc.verified_dm(direct, DM, BOT, PERSON))
        for changed in (dict(type="Team"), dict(type="Group"), dict(type="Personal"),
                        dict(id="102"), dict(members=None), dict(members=PEOPLE + [{"id": "3"}]),
                        dict(members=[{"id": "1"}, {"id": BOT}])):
            self.assertFalse(rc.verified_dm({**direct, **changed}, DM, BOT, PERSON))

    def test_untrusted_websocket(self):
        rc.check_socket_url("wss://ws.ringcentral.com/ws")
        for url in ("ws://ws.ringcentral.com/ws", "wss://evilringcentral.com/ws",
                    "wss://ws.ringcentral.com.attacker.invalid/", "wss://ws.ringcentral.com:9090",
                    "wss://name@ws.ringcentral.com"):
            with self.assertRaises(rc.CheckError):
                rc.check_socket_url(url)

    async def test_rejected_subscriptions(self):
        for status, data in [(403, {"id": "sub"}), (200, {"id": "sub", "status": "Blacklisted"}),
                             (200, {"id": "sub", "disabledFilters": [rc.POSTS]}), (200, {})]:
            ws = AsyncMock()
            ws.receive_json.side_effect = [
                [{"type": "ConnectionDetails", "status": 200}, {}],
                [{"type": "ClientRequest", "messageId": "test", "status": status}, data],
            ]
            with patch.object(rc.uuid, "uuid4", return_value="test"), self.assertRaises(rc.CheckError):
                await rc.subscribe(ws)

    async def test_private_dm_flow(self):
        session = MagicMock()
        session.request.side_effect = [
            reply({"id": BOT}),
            reply({"uri": "wss://ws.ringcentral.com/ws", "ws_access_token": "fake-ticket"}, 201),
            reply({"type": "Team", "id": "202", "members": PEOPLE}),
            reply({"type": "Direct", "id": DM, "members": PEOPLE}),
        ]
        ws = AsyncMock()
        session.ws_connect.return_value.__aenter__.return_value = ws
        ws.receive_json.side_effect = [
            [{"type": "ConnectionDetails", "status": 200}, {}],
            [{"type": "ClientResponse", "messageId": "unrelated", "status": 403}, {}],
            [{"type": "ClientRequest", "messageId": "test", "status": 200}, {"id": "test-sub"}],
            message(creatorId="123"), message(groupId="202"), message(),
        ]
        output = io.StringIO()
        with patch.object(rc.uuid, "uuid4", return_value="test"), redirect_stdout(output), \
                patch.object(rc.secrets, "randbelow", return_value=23456):
            await rc.check(session, "dummy-only", PERSON)
        self.assertIn("3/3  PASS", output.getvalue())
        self.assertIn(f"DM ID: {DM}", output.getvalue())
        self.assertNotIn("dummy-only", output.getvalue())
        self.assertNotIn("fake-ticket", output.getvalue())
        self.assertEqual(ws.send_json.await_count, 1)
        self.assertEqual(ws.send_json.await_args.args[0][1]["eventFilters"], [rc.POSTS])
        self.assertEqual([call.args for call in session.request.call_args_list], [
            ("GET", rc.API + "/restapi/v1.0/account/~/extension/~"),
            ("POST", rc.API + "/restapi/oauth/wstoken"),
            ("GET", rc.API + "/team-messaging/v1/conversations/202"),
            ("GET", rc.API + "/team-messaging/v1/conversations/" + DM),
        ])


if __name__ == "__main__":
    unittest.main()
