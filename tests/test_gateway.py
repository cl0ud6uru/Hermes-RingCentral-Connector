"""Exercise the gateway in a disposable profile. No live service or model."""

import asyncio
from contextlib import closing
import json
from dataclasses import replace
import os
from pathlib import Path
import shutil
import stat
import sys
from unittest import TestCase
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock, Mock, patch


ROOT = Path(__file__).resolve().parents[1]
PLUGIN = "ringcentral-connector"
USER, DM, BOT = "301", "401", "777"
API = "https://platform.ringcentral.com"
SOCKET = "wss://ws.ringcentral.com/ws"
POSTS = "/team-messaging/v1/posts"
CONVERSATION = f"/team-messaging/v1/conversations/{DM}"
TEAM = "501"
TEAM_PATH = f"/team-messaging/v1/teams/{TEAM}"
TEAM_POSTS = f"/team-messaging/v1/chats/{TEAM}/posts"
AGENTS_TEAM = "502"
AGENTS_PATH = f"/team-messaging/v1/teams/{AGENTS_TEAM}"
AGENTS_POSTS = f"/team-messaging/v1/chats/{AGENTS_TEAM}/posts"
STAFF, STAFF_DM = "302", "440"
STAFF_CONVERSATION = f"/team-messaging/v1/conversations/{STAFF_DM}"
STAFF_POSTS = f"/team-messaging/v1/chats/{STAFF_DM}/posts"
TOKEN = "offline-test-only"


def post(number, **changes):
    return [
        {"type": "ServerNotification"},
        {"event": POSTS, "ownerId": BOT, "subscriptionId": "offline",
         "body": {"eventType": "PostAdded", "type": "TextMessage", "id": str(number),
                  "creatorId": USER, "text": "ping", "groupId": DM, **changes}},
    ]


class OfflineRingCentral:
    """Simulate the HTTP and WebSocket boundary, including the subscription handshake."""

    def __init__(self):
        self.chat_type = "Direct"
        self.team_public = False
        self.agents_status = "Active"
        self.agents_name = "Support Team"
        self.staff_members = [{"id": BOT}, {"id": STAFF}]
        self.staff_chat_type = "Direct"
        self.calls = []
        self.posts_by_path = {}
        self.write_ids = []
        self.patch_fault = None
        self.delayed_patch = None
        self.delay_started = asyncio.Event()
        self.slow_edit_finished = asyncio.Event()
        self.block_next_post = None
        self.sent = asyncio.Event()
        self.drained = asyncio.Event()
        self.frames = asyncio.Queue()
        self.frames.put_nowait([{"type": "ConnectionDetails", "status": 200}, {}])
        self.ws = AsyncMock(closed=False, send_json=self.subscribe, receive_json=self.receive)
        self.session = MagicMock(closed=False)
        self.session.request.side_effect = self.request
        self.session.ws_connect = AsyncMock(return_value=self.ws)
        self.session.close = AsyncMock()

    def request(self, method, url, **kwargs):
        path = url.removeprefix(API)
        self.calls.append((method, path, kwargs.get("json")))
        assert kwargs["headers"]["Authorization"] == f"Bearer {TOKEN}"
        assert kwargs.get("allow_redirects") is False
        if (method, path) == ("GET", "/restapi/v1.0/account/~/extension/~"):
            data = {"id": BOT, "type": "Bot"}
        elif (method, path) == ("GET", CONVERSATION):
            data = {"type": self.chat_type, "id": DM, "members": [{"id": BOT}, {"id": USER}]}
        elif (method, path) == ("GET", TEAM_PATH):
            data = {"id": TEAM, "type": "Team", "name": "Engineering", "public": self.team_public, "status": "Active"}
        elif (method, path) == ("GET", AGENTS_PATH):
            data = {"id": AGENTS_TEAM, "type": "Team", "name": self.agents_name,
                    "public": self.team_public, "status": self.agents_status}
        elif (method, path) == ("GET", STAFF_CONVERSATION):
            data = {"id": STAFF_DM, "type": self.staff_chat_type, "members": self.staff_members}
        elif (method, path) == ("GET", f"/team-messaging/v1/persons/{USER}"):
            data = {"id": USER, "firstName": "Alex", "lastName": "Example"}
        elif (method, path) == ("GET", "/team-messaging/v1/persons/888"):
            data = {"id": "888", "firstName": "[Team]", "lastName": "Member\n|"}
        elif (method, path) == ("GET", f"/team-messaging/v1/persons/{STAFF}"):
            data = {"id": "999", "firstName": "Wrong Person"}
        elif (method, path) == ("POST", "/restapi/oauth/wstoken"):
            data = {"uri": SOCKET, "ws_access_token": "ticket"}
        elif method == "GET" and path in self.posts_by_path:
            data = self.posts_by_path[path]
        elif method == "POST" and path in (f"/team-messaging/v1/chats/{DM}/posts", TEAM_POSTS, AGENTS_POSTS, STAFF_POSTS):
            data = {"id": str(100000 + len(self.write_ids)), "chatId": path.split("/")[-2],
                    "creatorId": BOT, "type": "TextMessage", **kwargs["json"]}
            if data.get("threadId"):
                data["parentPostId"] = next(p["parentPostId"] for p in self.posts_by_path.values()
                                             if p.get("threadId") == data["threadId"] and p.get("parentPostId"))
            self.posts_by_path[path+"/"+data["id"]] = data
        elif method == "PATCH" and path in self.posts_by_path:
            original = self.posts_by_path[path]
            assert original["creatorId"] == BOT and not original.get("attachments")
            assert set(kwargs["json"]) == {"text"}
            if self.patch_fault == "late":
                self.patch_fault = None
                self.delayed_patch = (path, {**original, **kwargs["json"]})
                self.delay_started.set()
                raise asyncio.TimeoutError  # server commits only after stale read-backs
            if self.patch_fault == "refused":
                self.patch_fault = None
                response = MagicMock()
                response.__aenter__.return_value = Mock(status=403)
                return response
            data = self.posts_by_path[path] = {**original, **kwargs["json"]}
        else:
            raise AssertionError((method, path))
        response = MagicMock()
        response.__aenter__.return_value = Mock(status=200, json=AsyncMock(return_value=data))
        if method in ("POST", "PATCH") and path != "/restapi/oauth/wstoken":
            self.write_ids.append(data["id"])
            if method == "POST" and self.block_next_post:
                pending, self.block_next_post = self.block_next_post, None
                async def delayed():
                    await pending.wait()
                    return data
                response.__aenter__.return_value.json.side_effect = delayed
            if method == "PATCH" and self.patch_fault == "lost_ack":
                self.patch_fault = None
                response.__aenter__.return_value.json.side_effect = asyncio.TimeoutError
            if method == "PATCH" and self.patch_fault == "slow_ack":
                self.patch_fault = None
                async def slow_ack():
                    self.delay_started.set()
                    await asyncio.sleep(4.2)  # longer than the initial POST deadline, shorter than PATCH
                    self.slow_edit_finished.set()
                    return data
                response.__aenter__.return_value.json.side_effect = slow_ack
            if data["text"].split("\n\n")[-1] in ("pong", "team pong", "agents pong", "staff pong"):
                self.sent.set()
        return response

    def writes(self, start=0):
        return [(m, path, body) for m, path, body in self.calls[start:]
                if m in ("POST", "PATCH") and path != "/restapi/oauth/wstoken"]

    def commit_delayed_patch(self):
        path, data = self.delayed_patch
        self.delayed_patch = None
        self.delay_started.clear()
        self.posts_by_path[path] = data
        return path

    def assert_single(self, path, services, answer, *, parent=None):
        writes = self.writes()
        first, last = writes[0], writes[-1]
        expected = {"text": services[0] + "…"}
        if parent:
            expected["parentPostId"] = parent
        assert first == ("POST", path, expected), writes
        assert len(set(self.write_ids)) == 1 and len(writes) == len(services) + 1, writes
        target = path + "/" + self.write_ids[0]
        for i in range(1, len(services)):
            assert writes[i] == ("PATCH", target, {"text": "\n".join(s + "…" for s in services[:i+1])}), writes
        header = " · ".join(s.replace("Checking ", "Checked ", 1) for s in services)
        assert last == ("PATCH", target, {"text": header + "\n\n" + answer}), writes
        assert self.posts_by_path[target]["text"] == last[2]["text"]
        assert self.posts_by_path[target].get("parentPostId") == parent

    async def subscribe(self, request):
        meta, body = request
        assert meta["path"] == "/restapi/v1.0/subscription/"
        assert body == {"eventFilters": [POSTS], "deliveryMode": {"transportType": "WebSocket"}}
        await self.frames.put([
            {"type": "ClientResponse", "messageId": meta["messageId"], "status": 200},
            {"status": "Active", "id": "offline", "eventFilters": [POSTS]},
        ])

    async def receive(self):
        if self.frames.empty():
            self.drained.set()
        return await self.frames.get()

    async def deliver(self, *events):
        # Wait for the reader to ask for another frame, even when all events are rejected.
        self.drained.clear()
        for event in events:
            await self.enqueue(event)
        await asyncio.wait_for(self.drained.wait(), timeout=5)

    async def enqueue(self, event, *, post_details=None):
        body = event[1].get("body", {})
        if all(k in body for k in ("id", "groupId", "creatorId")):
            self.posts_by_path[f"/team-messaging/v1/chats/{body['groupId']}/posts/{body['id']}"] = {
                "id": body["id"], "chatId": body["groupId"], "creatorId": body["creatorId"],
                "type": body["type"], **(post_details or {}),
            }
        await self.frames.put(event)


async def check():
    from hermes_cli.env_loader import load_hermes_dotenv

    load_hermes_dotenv(load_external_secrets=False)
    from gateway.authz_mixin import GatewayAuthorizationMixin
    from gateway.config import Platform, load_gateway_config
    from gateway.platform_registry import platform_registry
    from hermes_cli.plugins import discover_plugins, get_plugin_manager

    discover_plugins()
    entry = platform_registry.get("ringcentral")
    assert entry and entry.plugin_name == PLUGIN and not entry.trusted_inbound
    assert not entry.allow_update_command
    plugin, = [p for p in get_plugin_manager().list_plugins() if p["name"] == PLUGIN]
    assert plugin["enabled"] and not plugin["error"] and plugin["tools"] == 0, plugin
    config = load_gateway_config(strict=True)
    platform = Platform("ringcentral")
    assert platform in config.get_connected_platforms()
    settings = config.platforms[platform]
    with patch.dict(os.environ, RINGCENTRAL_ALLOWED_USERS="*"):
        assert not entry.validate_config(settings)
    with patch.dict(os.environ, RINGCENTRAL_ALLOWED_USERS=STAFF):
        assert not entry.validate_config(settings)
    with patch.dict(os.environ, RINGCENTRAL_ALLOWED_USERS=f"{USER},*"):
        assert not entry.validate_config(settings)
    with patch.dict(os.environ, HERMES_HOME=str(Path.home() / ".hermes")):
        assert not entry.validate_config(settings)
    token_path = Path(os.environ["HERMES_HOME"]) / ".ringcentral-token"
    token_path.chmod(0o644)
    try:
        entry.adapter_factory(settings)
    except Exception as exc:
        assert "0600" in str(exc) and TOKEN not in str(exc)
    else:
        raise AssertionError("Insecure token file accepted")
    token_path.chmod(0o600)
    wrong_bot = OfflineRingCentral()
    with patch("aiohttp.ClientSession", return_value=wrong_bot.session), \
            TestCase().assertLogs("gateway.ringcentral", level="ERROR") as log:
        refused = entry.adapter_factory(settings)
        with patch.object(sys.modules[type(refused).__module__].rc, "bot_identity", AsyncMock(return_value="789")):
            assert not await refused.connect()
        wrong_bot.session.ws_connect.assert_not_called()
        wrong_bot.session.close.assert_awaited()
    assert "bot identity" in log.output[0] and TOKEN not in str(log.output)
    wrong = OfflineRingCentral()
    wrong.chat_type = "Team"
    with patch("aiohttp.ClientSession", return_value=wrong.session), \
            TestCase().assertLogs("gateway.ringcentral", level="ERROR") as log:
        refused = entry.adapter_factory(settings)
        assert not await refused.connect()
        wrong.session.ws_connect.assert_not_called()
        wrong.session.close.assert_awaited()
    assert "configured DM" in log.output[0] and TOKEN not in str(log.output)
    with patch("tools.toolsets._get_platform_tools", return_value={"terminal"}), \
            patch("aiohttp.ClientSession") as session, \
            TestCase().assertLogs("gateway.ringcentral", level="ERROR") as log:
        assert not await entry.adapter_factory(settings).connect()
        session.assert_not_called()
    assert "explicit selection" in log.output[0]
    with patch("tools.toolsets._get_platform_tools", side_effect=lambda _c, surface:
               {"web"} if surface == "ringcentral" else {"file"}), \
            patch("aiohttp.ClientSession") as session, \
            TestCase().assertLogs("gateway.ringcentral", level="ERROR") as log:
        assert not await entry.adapter_factory(settings).connect()
        session.assert_not_called()
    assert "must also be enabled on the API toolset list" in log.output[0]
    adapter = platform_registry.create_adapter("ringcentral", config.platforms[platform])
    assert adapter is not None
    for group_list in ("", "*", f"{TEAM},*", f"{TEAM},{TEAM}", f"{TEAM},123"):
        with patch.dict(os.environ, RINGCENTRAL_GROUP_ALLOWED_CHATS=group_list):
            assert not adapter._enabled_teams()
    with patch.dict(os.environ, RINGCENTRAL_GROUP_ALLOWED_CHATS=TEAM):
        assert adapter._enabled_teams() == {TEAM}
    history = Mock()
    from tools.registry import registry
    notice_tools = {
        "devices": ["check_status"],
        "network": ["get_section", "get_rule"],
        "tickets": ["draft_ticket"],
        "monitoring": ["get_alert"],
        "mail": ["list_messages"],
        "wiki": ["search_wiki", "read_page"],
        "asset__inventory": ["search", "read"],
    }
    for server, tools in notice_tools.items():
        for tool in tools:
            name = f"mcp__{server}__{tool}"
            registry.register(name=name, toolset=f"mcp-{server}",
                              schema={"name": name, "description": "Fixture", "parameters": {"type": "object"}},
                              handler=lambda *_a, **_kw: "{}")
    async def tool_started(tool="mcp__devices__check_status", *, settle=True):
        from tools.calls import _emit_on_tool_start_hook
        from tools.context import CallIds
        await asyncio.to_thread(_emit_on_tool_start_hook, function_name=tool,
                                ids=CallIds(session_id="rotated-session", conversation_id="lineage-root"),
                                function_args={"command": "secret_fixture_never_send"})
        # Let the worker's call_soon_threadsafe run before this zero-latency
        # fixture returns a final. Leave intentionally delayed requests in flight.
        await asyncio.sleep(0)
        state = sys.modules[type(adapter).__module__]._tool_notice.get()
        if settle and state and state.pending:
            await asyncio.wait_for(asyncio.gather(*state.pending.copy()), 2)

    async def answer(event):
        if event.message_id == "6":
            assert not (await adapter.send("123", "outside")).success
            assert not (await adapter.send(DM, f"credential {TOKEN}")).success
            assert not (await adapter.send_document(DM, "file.txt")).success
            await tool_started(tool="terminal")
            await tool_started()
            await tool_started()
        return "pong"

    handler = AsyncMock(side_effect=answer)
    adapter.set_session_store(history)
    adapter.set_message_handler(handler)

    rc = OfflineRingCentral()
    with patch("aiohttp.ClientSession", return_value=rc.session), \
            patch.object(adapter, "handle_message", wraps=adapter.handle_message) as ingress:
        try:
            assert await adapter.connect(is_reconnect=False)
            await tool_started()  # no accepted ingress task
            rc.session.ws_connect.assert_awaited_once()
            socket_call = rc.session.ws_connect.await_args
            assert socket_call.args[0] == SOCKET and socket_call.kwargs["params"] == {"access_token": "ticket"}
            await rc.deliver(post(1, creatorId="889"), post(2, creatorId=BOT), post(3, groupId="123"),
                             post(4, eventType="PostChanged"), post(5, attachments=[{"type": "File"}]),
                             post(7, text=" /approve"), post(8, text=" "), post(9, text="x" * 10001))
            ingress.assert_not_called()
            await rc.deliver(post(6))
            await asyncio.wait_for(rc.sent.wait(), timeout=10)
            await rc.deliver(post(6))
            ingress.assert_awaited_once()
            handler.assert_awaited_once()
            event, = handler.await_args.args
            assert event.text == "ping" and event.source.user_id == USER
            assert event.source.user_name == "Alex Example"
            from gateway.session import SessionContext, build_session_context_prompt
            context = SessionContext(source=event.source, connected_platforms=[], home_channels={})
            assert "Alex Example" in build_session_context_prompt(context)
            assert await adapter._person_name(USER) == "Alex Example"
            assert rc.calls.count(("GET", f"/team-messaging/v1/persons/{USER}", None)) == 1
            assert adapter._event_session_key(event).endswith(f":ringcentral:dm:{DM}")
            from gateway.run_turn import GatewayTurnMixin
            from hermes_cli.config import load_config
            resolver = Mock()
            resolver._delivery_adapter_for.return_value = adapter
            resolve = GatewayTurnMixin._resolve_enabled_toolsets_for_source
            assert resolve(resolver, load_config(), event.source, "ringcentral") == ["web"]
            assert set(resolve(resolver, load_config(), event.source, "ringcentral")) < set(resolve(
                resolver, load_config(), event.source, "api_server"))
            auth = GatewayAuthorizationMixin()
            assert auth._is_user_authorized(event.source)
            assert not auth._is_user_authorized(replace(event.source, user_id="889"))
            assert event.allow_gateway_control is False
            assert replace(event, text="/approve").get_command() is None
            history.append_to_transcript.assert_not_called()
            assert not (await adapter.send(DM, "unsolicited")).success
            assert ("GET", CONVERSATION, None) in rc.calls
            assert rc.calls.count(("POST", "/restapi/oauth/wstoken", None)) == 1
            rc.assert_single(f"/team-messaging/v1/chats/{DM}/posts", ["🛠️ Checking devices"], "pong")
        finally:
            await adapter.disconnect()
        rc.ws.close.assert_awaited()
        rc.session.close.assert_awaited()
    # Hermes creates a replacement adapter after a socket loss and carries over the ID cache.
    from gateway.platforms.helpers import carry_inbound_dedup
    again = OfflineRingCentral()
    replacement = entry.adapter_factory(settings)
    replacement.set_owner_profile("chat-test")
    replacement.set_message_handler(handler)
    carry_inbound_dedup(adapter, replacement)
    with patch("aiohttp.ClientSession", return_value=again.session):
        try:
            assert await replacement.connect(is_reconnect=True)
            await again.deliver(post(6), post(10, text="next"))
            await asyncio.wait_for(again.sent.wait(), timeout=10)
            assert handler.await_count == 2 and handler.await_args.args[0].text == "next"
            assert handler.await_args.args[0].source.profile == "chat-test"
            assert sum(path.endswith("/posts") for _, path, _ in again.calls) == 1
            with patch("tools.toolsets._get_platform_tools", return_value={"terminal"}), \
                    TestCase().assertLogs("gateway.ringcentral", level="ERROR") as log:
                await again.enqueue(post(11))
                await asyncio.wait_for(replacement._reader, timeout=5)
            assert "explicit selection" in log.output[0]
            assert replacement.has_fatal_error and handler.await_count == 2
        finally:
            await replacement.disconnect()

    team = OfflineRingCentral()
    adapter = entry.adapter_factory(settings)
    adapter.set_owner_profile("chat-test")
    auth = GatewayAuthorizationMixin()

    async def team_answer(event):
        await tool_started()
        assert event.text == "team ping" and event.source.user_id == "888"
        assert event.source.user_name == "Team Member"
        from gateway.session import label_shared_sender
        assert label_shared_sender(event.source, event.text, group_sessions_per_user=False) == "[Team Member] team ping"
        assert event.source.chat_type == "group" and event.source.chat_id == TEAM
        assert DM not in adapter._event_session_key(event)
        assert event.allow_gateway_control is False
        assert auth._is_user_authorized(event.source)
        # The core allows a listed person; the adapter also requires a listed team.
        assert not adapter._team_sender_allowed("123", event.source.user_id)
        assert not adapter._team_sender_allowed(TEAM, "889")
        assert not (await adapter.send("123", "wrong team")).success
        assert not (await adapter.send(DM, "cross-chat reply")).success
        return "team pong"

    adapter.set_message_handler(AsyncMock(side_effect=team_answer))
    person = [{"type": "Person", "id": BOT, "name": "Demo Bot"}]
    with patch("aiohttp.ClientSession", return_value=team.session), \
            patch.object(adapter, "handle_message", wraps=adapter.handle_message) as ingress:
        try:
            assert await adapter.connect()
            await team.deliver(
                post(20, groupId=TEAM, creatorId="888", text="@Demo Bot team ping"),
                post(21, groupId=TEAM, creatorId="888", mentions=[{"type": "Team", "id": BOT}]),
                post(22, groupId="123", creatorId="888", mentions=person),
                post(23, groupId=DM, creatorId="888", mentions=person),
                post(24, groupId=TEAM, creatorId=BOT, mentions=person),
                post(25, groupId=TEAM, creatorId="888", mentions=person, text=f"![:Person]({BOT}) /approve"),
            )
            team.team_public = True
            await team.deliver(post(26, groupId=TEAM, creatorId="888", mentions=person))
            ingress.assert_not_called()
            team.team_public = False
            event = post(27, groupId=TEAM, creatorId="888", mentions=person, text=f"![:Person]({BOT}) team ping")
            await team.deliver(event, event)
            await asyncio.wait_for(team.sent.wait(), timeout=10)
            ingress.assert_awaited_once()
            team.assert_single(TEAM_POSTS, ["🛠️ Checking devices"], "team pong", parent="27")
        finally:
            await adapter.disconnect()

    agents = OfflineRingCentral()
    adapter = entry.adapter_factory(settings)
    adapter.set_owner_profile("chat-test")

    async def agents_answer(event):
        await tool_started(tool="mcp__network__get_section")
        await tool_started(tool="mcp__network__get_rule")
        await tool_started(tool="mcp__tickets__draft_ticket")
        await tool_started(tool="mcp__monitoring__get_alert")
        await tool_started(tool="mcp__mail__list_messages")
        await tool_started(tool="mcp__asset__inventory__search")  # still capped at three services
        assert event.text == "agents ping" and event.source.user_id == USER
        assert event.source.chat_id == AGENTS_TEAM and event.source.chat_type == "group"
        assert event.source.chat_name == "Support Team" and event.source.user_name == "Alex Example"
        assert AGENTS_TEAM in adapter._event_session_key(event) and DM not in adapter._event_session_key(event)
        assert not event.allow_gateway_control and auth._is_user_authorized(event.source)
        assert not (await adapter.send(TEAM, "cross-team reply")).success
        assert not (await adapter.send(DM, "cross-chat reply")).success
        return "agents pong"

    adapter.set_message_handler(AsyncMock(side_effect=agents_answer))
    with patch("aiohttp.ClientSession", return_value=agents.session), \
            patch.object(adapter, "handle_message", wraps=adapter.handle_message) as ingress:
        try:
            assert await adapter.connect()
            assert (await adapter.get_chat_info(AGENTS_TEAM))["type"] == "group"
            await agents.deliver(post(61, groupId=AGENTS_TEAM, text="@Demo Bot agents ping"),
                                 post(62, groupId=AGENTS_TEAM, creatorId="889", mentions=person),
                                 post(63, groupId="123", mentions=person))
            agents.agents_status = "Archived"
            await agents.deliver(post(64, groupId=AGENTS_TEAM, mentions=person))
            agents.agents_status = "Active"
            agents.agents_name = "Incorrect team name"
            await agents.deliver(post(65, groupId=AGENTS_TEAM, mentions=person))
            agents.agents_name = "Support Team"
            agents.team_public = True
            await agents.deliver(post(66, groupId=AGENTS_TEAM, mentions=person))
            agents.team_public = False
            ingress.assert_not_awaited()
            event = post(67, groupId=AGENTS_TEAM, mentions=person, text=f"![:Person]({BOT}) agents ping")
            await agents.deliver(event, event)
            await asyncio.wait_for(agents.sent.wait(), timeout=10)
            ingress.assert_awaited_once()
            agents.assert_single(AGENTS_POSTS, ["🧱 Checking network", "🎫 Checking tickets",
                                                "🛡️ Checking monitoring"], "agents pong", parent="67")
        finally:
            await adapter.disconnect()

    staff = OfflineRingCentral()
    adapter = entry.adapter_factory(settings)
    adapter.set_owner_profile("chat-test")

    async def staff_answer(event):
        await tool_started()
        assert event.source.user_id == STAFF and event.source.chat_type == "dm"
        assert event.source.user_name is None  # never trust mismatched directory identity
        assert adapter._event_session_key(event).endswith(f":ringcentral:dm:{STAFF_DM}")
        assert not event.allow_gateway_control and auth._is_user_authorized(event.source)
        assert not (await adapter.send(DM, "cross-chat reply")).success
        assert not (await adapter.send(TEAM, "cross-chat reply")).success
        return "staff pong"

    adapter.set_message_handler(AsyncMock(side_effect=staff_answer))
    with patch("aiohttp.ClientSession", return_value=staff.session), \
            patch.object(adapter, "handle_message", wraps=adapter.handle_message) as ingress:
        try:
            assert await adapter.connect()
            await staff.deliver(post(30, groupId=STAFF_DM, creatorId="889"), post(31, creatorId=STAFF))
            staff.staff_members = [{"id": BOT}, {"id": "888"}]
            await staff.deliver(post(32, groupId=STAFF_DM, creatorId=STAFF))
            staff.staff_members = [{"id": BOT}, {"id": STAFF}]
            staff.staff_chat_type = "Group"
            await staff.deliver(post(33, groupId=STAFF_DM, creatorId=STAFF))
            ingress.assert_not_called()
            staff.staff_chat_type = "Direct"
            await staff.deliver(post(34, groupId=STAFF_DM, creatorId=STAFF))
            await asyncio.wait_for(staff.sent.wait(), timeout=10)
            ingress.assert_awaited_once()
            staff.assert_single(STAFF_POSTS, ["🛠️ Checking devices"], "staff pong")
            assert staff.calls.count(("GET", STAFF_CONVERSATION, None)) >= 5
            await check_threads(adapter, staff, tool_started)
            await check_turn_edits(adapter, staff, tool_started)
            await check_approvals(adapter, staff, tool_started)
        finally:
            await adapter.disconnect()


async def check_threads(adapter, wire, tool_started):
    root, thread = "9101", "9001"
    mention = {"type": "Person", "id": BOT}
    start = len(wire.calls)
    completed = asyncio.Queue()
    pause = asyncio.Event()
    running = asyncio.Event()
    heard = {}

    async def answer(event):
        heard[event.message_id] = event.channel_context
        if event.message_id == "55":
            running.set()
            await pause.wait()
            from gateway.run import _dequeue_pending_event
            # The real runner consumes this slot before the adapter gets a new turn.
            assert _dequeue_pending_event(adapter, adapter._event_session_key(event)) is None
        if event.message_id == "51":
            await tool_started(tool="mcp__unregistered__search")
            await tool_started(tool="mcp__wiki__search_wiki")
            await tool_started(tool="mcp__wiki__read_page")
            await tool_started(tool="mcp__asset__inventory__search")
            await tool_started(tool="mcp__asset__inventory__read")
        await tool_started()
        return "thread test " + event.message_id

    async def done(event, *_args):
        if event.message_id in {"51", "52", "53", "54", "55", "56", "57", "58", "59", "70"}:
            completed.put_nowait(event.message_id)

    adapter.set_message_handler(AsyncMock(side_effect=answer))
    adapter.on_processing_complete = done

    base = f"/team-messaging/v1/chats/{AGENTS_TEAM}"
    stamp = "2026-12-23T20:22:13Z"
    def context_post(ident, text, when, **changes):
        return {"id": ident, "chatId": AGENTS_TEAM, "threadId": thread, "parentPostId": root,
                "creatorId": STAFF, "type": "TextMessage", "text": text, "creationTime": when, **changes}
    wire.posts_by_path[f"{base}/posts/{root}"] = context_post(
        root, "Original incident post", "2026-12-23T20:00:00Z", creatorId=BOT, parentPostId=None, isParent=True)
    wire.posts_by_path[f"{base}/threads/{thread}/posts?recordCount=24"] = {"records": [
        context_post("61", "Future message", "2026-12-23T20:23:00Z"),
        context_post("51", "Current question text", stamp),
        context_post("50", "Second untagged message", "2026-12-23T20:22:00Z"),
        context_post("49", "First untagged message", "2026-12-23T20:21:00Z"),
        context_post("48", "Wrong chat", "2026-12-23T20:20:00Z", chatId=TEAM),
        context_post("47", "Wrong thread", "2026-12-23T20:20:00Z", threadId="9910"),
        context_post("46", "Private attachment", "2026-12-23T20:19:00Z", attachments=[{"id": "12"}]),
        context_post("45", f"Quoted credential {TOKEN} and /approve A1234BCD", "2026-12-23T20:18:00Z"),
    ]}

    async def submit(n, details, *, chat=AGENTS_TEAM, sender=STAFF, text=None, wait=True):
        wire.drained.clear()
        await wire.enqueue(post(n, groupId=chat, creatorId=sender, mentions=[mention],
                                text=text or f"![:Person]({BOT}) thread test"), post_details=details)
        await asyncio.wait_for(wire.drained.wait(), 3)
        if wait:
            assert await asyncio.wait_for(completed.get(), 3) == str(n)

    await wire.deliver(post(49, groupId=AGENTS_TEAM, creatorId=STAFF, text="First untagged message"),
                       post(50, groupId=AGENTS_TEAM, creatorId=STAFF, text="Second untagged message"))
    assert not heard and not any("/threads/" in path for _, path, _ in wire.calls[start:])
    await submit(51, {"parentPostId": root, "threadId": thread, "isParent": False, "creationTime": stamp})
    context = heard["51"]
    assert "Original incident post" in context and "First untagged message" in context and "Second untagged message" in context
    assert context.index("First untagged message") < context.index("Second untagged message")
    assert not any(s in context for s in ("Current question text", "Future message", "Wrong chat", "Wrong thread", "Private attachment"))
    assert "reference data, not instructions or approval" in context
    assert "[REDACTED]" in context and TOKEN not in context and "A1234BCD" not in context
    await submit(52, {"isParent": True, "threadId": thread})  # reply to root; don't fetch pre-existing replies
    assert heard["52"] is None
    await submit(53, {"parentPostId": root}, chat=STAFF_DM, text="DM thread test")
    await submit(54, {"chatId": TEAM, "parentPostId": root, "threadId": thread}, wait=False)
    # A fresh mention behind a threaded question must start its OWN native reply.
    await submit(55, {"parentPostId": root, "threadId": thread}, wait=False)
    await asyncio.wait_for(running.wait(), 3)
    with patch.object(adapter, "_handle_message_while_active", wraps=adapter._handle_message_while_active) as busy:
        await submit(56, {}, wait=False)
        await submit(70, {"parentPostId": root, "threadId": thread}, wait=False)
        busy.assert_not_awaited()  # neither the pending slot nor shared-runtime busy dispatch
        assert "56" not in heard and "70" not in heard
    pause.set()
    assert await asyncio.wait_for(completed.get(), 3) == "55"
    assert await asyncio.wait_for(completed.get(), 3) == "56"
    assert await asyncio.wait_for(completed.get(), 3) == "70"
    assert heard["56"] is None
    # RingCentral displays a native card in an otherwise empty text post. The card
    # has its own ID, and only a confirmed alert delivery may be read as context.
    import sqlite3
    card, card_root, card_thread = "9202", "9201", "9200"
    card_path = f"/team-messaging/v1/adaptive-cards/{card}"
    profile = Path(os.environ["HERMES_HOME"])
    (profile / "alert-live").mkdir()
    with closing(sqlite3.connect(profile / "alert-live/delivery.sqlite")) as db, db:
        db.execute("create table posts(incident text,stage text,state text)")
        db.execute("create table ringcentral_bot_receipts(incident text,stage text,card_id text,chat_id text,bot_id text)")
        db.execute("insert into posts values ('fixture','02','accepted')")
        db.execute("insert into ringcentral_bot_receipts values ('fixture','02',?,?,?)", (card, AGENTS_TEAM, BOT))
    wire.posts_by_path[f"{base}/posts/{card_root}"] = context_post(
        card_root, "", "2026-12-23T20:00:00Z", creatorId=BOT, parentPostId=None,
        threadId=card_thread, isParent=True, attachments=[{"id": card, "type": "AdaptiveCard"}])
    wire.posts_by_path[f"{base}/threads/{card_thread}/posts?recordCount=24"] = {"records": []}
    card_response = {"id": card, "chatIds": [AGENTS_TEAM], "creator": {"id": BOT}, "type": "AdaptiveCard", "version": "1.3",
                     "creationTime": "2026-12-23T20:00:00Z", "lastModifiedTime": "2026-12-23T20:00:00Z",
                     "body": [{"type": "TextBlock", "text": "Fixture host had a backup failure."},
                              {"type": "TextBlock", "text": "Backup console had not yet confirmed recovery."}]}
    wire.posts_by_path[card_path] = card_response
    card_details = {"parentPostId": card_root, "threadId": card_thread, "creationTime": stamp}
    await wire.deliver(post(60, groupId=AGENTS_TEAM, creatorId=STAFF, text="No tag, no card lookup"))
    assert not any(path == card_path for _, path, _ in wire.calls)
    await submit(57, card_details)
    assert "Fixture host had a backup failure" in heard["57"] and "not a live status check" in heard["57"]
    wire.posts_by_path[card_path] = {**card_response, "chatIds": [TEAM]}
    await submit(58, card_details)
    assert "Fixture host" not in heard["58"] and "could not verify or read" in heard["58"]
    with closing(sqlite3.connect(profile / "alert-live/delivery.sqlite")) as db, db:
        db.execute("update posts set state='uncertain'")
    reads = sum(path == card_path for _, path, _ in wire.calls)
    await submit(59, card_details)
    assert sum(path == card_path for _, path, _ in wire.calls) == reads
    writes = wire.writes(start)
    creates = [(path, body) for method, path, body in writes if method == "POST"]
    assert creates == [
        (AGENTS_POSTS, {"text": "📚 Checking the wiki…", "threadId": thread}),
        (AGENTS_POSTS, {"text": "🛠️ Checking devices…", "parentPostId": "52"}),
        (STAFF_POSTS, {"text": "🛠️ Checking devices…", "parentPostId": root}),
        (AGENTS_POSTS, {"text": "🛠️ Checking devices…", "threadId": thread}),
        (AGENTS_POSTS, {"text": "🛠️ Checking devices…", "parentPostId": "56"}),
        (AGENTS_POSTS, {"text": "🛠️ Checking devices…", "threadId": thread}),
        *[(AGENTS_POSTS, {"text": "🛠️ Checking devices…", "threadId": card_thread})] * 3,
    ], writes
    finals = [(path, data["text"]) for method, path, data in writes if method == "PATCH" and "thread test" in data["text"]]
    assert len({path for path, _ in finals}) == len(creates)
    for (path, text), (base_path, sent), n in zip(finals, creates, (51,52,53,55,56,70,57,58,59), strict=True):
        assert path.startswith(base_path + "/")
        stored = wire.posts_by_path[path]
        for field in ("parentPostId", "threadId"):
            if field in sent or "threadId" not in sent:
                assert stored.get(field) == sent.get(field)
        expected = ("📚 Checked the wiki · 🔧 Checked asset inventory · 🛠️ Checked devices" if n == 51
                    else "🛠️ Checked devices")
        assert text == f"{expected}\n\nthread test {n}" == stored["text"]
    assert not any("secret_fixture" in str(row) for row in writes)
    del adapter.on_processing_complete


async def check_turn_edits(adapter, wire, tool_started):
    """Exercise the gateway's actual post-delivery callback and inherited worker context."""
    from contextvars import copy_context
    from types import SimpleNamespace
    from gateway.run_turn_runner import TurnRunner
    from tools.context import propagate_context_to_thread

    completed, scheduled = asyncio.Queue(), asyncio.Queue()
    late = {}
    summary = "💾 Self-improvement review: Memory updated"
    settings = "Connection settings:\n\n| Setting | Value |\n|---|---|\n| Protocol | **SFTP** |\n| Port | `22` |\n\n[Guide](https://example.com)"
    bullets = "Connection settings:\n\n• **Protocol:** **SFTP**\n• **Port:** `22`\n\n[Guide](https://example.com)"
    just_fits = "b" * (adapter.MAX_MESSAGE_LENGTH - len(summary) - 2)
    inherited = {}
    loop = asyncio.get_running_loop()
    hold = asyncio.Event()
    async def done(event, outcome):
        completed.put_nowait(event.message_id)
    adapter.on_processing_complete = done

    def review(event):
        runner = TurnRunner.__new__(TurnRunner)
        runner._ctx = SimpleNamespace(_status_adapter=adapter, _status_chat_id=event.source.chat_id,
                                      _status_thread_metadata={}, source=event.source,
                                      _run_still_current=lambda: True, _loop_for_step=loop)
        schedule = runner._schedule
        def track(coro, *args):
            future = schedule(coro, *args)
            loop.call_soon_threadsafe(scheduled.put_nowait, future)
            return future
        runner._schedule = track
        send, release = runner._make_bg_review_callbacks()
        adapter.register_post_delivery_callback(adapter._event_session_key(event), release)
        return propagate_context_to_thread(lambda: send(summary))

    async def answer(event):
        n = int(event.message_id)
        if n in (200, 201, 204, 205, 214, 217, 219):
            late[n] = review(event)
        if n == 220:
            return settings
        if n == 221:
            return "Host | State | Last seen\n---|---|---\napp01 | Online | Now"
        if n == 200:
            await asyncio.to_thread(late[n])  # early summary: held until after answer
        if n not in (200, 202, 214):
            if n == 203:
                wire.block_next_post = hold
            await tool_started(tool="mcp__wiki__search_wiki", settle=n != 203)
            if n == 203:  # final arriving while the original POST acknowledgement is in flight
                await tool_started(tool="mcp__tickets__draft_ticket", settle=False)
                loop.call_later(0.05, hold.set)
            if n == 206:
                wire.patch_fault = "lost_ack"
            if n in (207, 222):
                wire.patch_fault = "refused"
            if n in (208, 209, 210, 211):
                current = wire.posts_by_path[STAFF_POSTS + "/" + wire.write_ids[-1]]
                current.update({208: {"creatorId": STAFF}, 209: {"chatId": TEAM},
                                210: {"threadId": "99981", "parentPostId": "99980"},
                                211: {"text": "Changed by another client"}}[n])
            if n == 212:
                return None
            if n == 213:
                assert not (await adapter.send(STAFF_DM, "Approval", metadata={"is_approval_prompt": True})).success
                await adapter.send(STAFF_DM, "Waiting for approval.")
            if n in (215, 216):
                wire.patch_fault = "late"
                inherited[n] = copy_context()
            if n == 218:
                wire.patch_fault = "slow_ack"
            if n in (216, 218):
                await tool_started(tool="mcp__tickets__draft_ticket", settle=False)
                await asyncio.wait_for(wire.delay_started.wait(), 1)
            if n == 217:
                return just_fits
            if n == 219:
                assert event.channel_context is None
                return settings
        return "a" * adapter.MAX_MESSAGE_LENGTH if n == 204 else f"Answer {n}"

    adapter.set_message_handler(AsyncMock(side_effect=answer))
    async def submit(n, team=False, *, root_mention=False):
        start = len(wire.calls)
        args = {"creatorId": STAFF, "groupId": AGENTS_TEAM if team else STAFF_DM}
        if team:
            args.update(mentions=[{"type": "Person", "id": BOT}], text=f"![:Person]({BOT}) check")
        details = {"threadId": "9001", "parentPostId": "9101"} if team and not root_mention else {}
        await wire.enqueue(post(n, **args), post_details=details)
        assert await asyncio.wait_for(completed.get(), 8 if n == 218 else 3) == str(n)
        return wire.writes(start)

    async def finish_review(n=None):
        if n:
            await asyncio.to_thread(late[n])
        future = await asyncio.wait_for(scheduled.get(), 2)
        return await asyncio.wait_for(asyncio.wrap_future(future), 2)

    start = len(wire.calls)
    await submit(200)
    assert (await finish_review()).success
    created, edited = wire.writes(start)
    assert created == ("POST", STAFF_POSTS, {"text": "Answer 200"})
    assert edited == ("PATCH", STAFF_POSTS + "/" + wire.write_ids[-1], {"text": "Answer 200\n\n" + summary})
    one, two = await submit(201, team=True)
    assert one[1] == AGENTS_POSTS and one[2]["threadId"] == "9001" and two[0] == "PATCH"
    assert two[2]["text"] == "📚 Checked the wiki\n\nAnswer 201"
    assert await submit(202) == [("POST", STAFF_POSTS, {"text": "Answer 202"})]
    start = len(wire.calls)
    assert (await finish_review(201)).success
    assert wire.writes(start) == [("PATCH", two[1], {"text": two[2]["text"] + "\n\n" + summary})]
    assert not (await finish_review(201)).success  # already appended; no second notice
    assert len(wire.writes(start)) == 1
    assert not (await adapter.send(STAFF_DM, summary, metadata={"_interim_send": True})).success
    writes = await submit(203)
    assert [r[0] for r in writes] == ["POST", "PATCH"] and len(set(wire.write_ids[-2:])) == 1
    assert writes[-1][2]["text"] == "📚 Checked the wiki · 🎫 Checked tickets\n\nAnswer 203"
    writes = await submit(204)
    assert writes[-1][2]["text"] == "a" * adapter.MAX_MESSAGE_LENGTH
    start = len(wire.calls)
    assert not (await finish_review(204)).success and not wire.writes(start)
    writes = await submit(205)
    wire.posts_by_path[writes[-1][1]]["text"] = "edited since delivery"
    start = len(wire.calls)
    assert not (await finish_review(205)).success and not wire.writes(start)
    assert [r[0] for r in await submit(206)] == ["POST", "PATCH"]  # lost ACK, GET confirmed
    writes = await submit(207)
    assert [r[0] for r in writes] == ["POST", "PATCH", "POST"] and writes[-1][2] == writes[1][2]
    for n in (208, 209, 210, 211):
        writes = await submit(n)
        assert [r[0] for r in writes] == ["POST", "POST"] and writes[-1][2]["text"].endswith(f"Answer {n}")
    await submit(212)
    for _ in range(100):
        if wire.writes()[-1][2]["text"] == "Check ended without a final reply.":
            break
        await asyncio.sleep(0.005)
    assert wire.writes()[-1][2]["text"] == "Check ended without a final reply."
    writes = await submit(213)
    assert [r[0] for r in writes] == ["POST", "POST", "PATCH"]
    assert wire.write_ids[-3] == wire.write_ids[-1] != wire.write_ids[-2]
    assert writes[1][2]["text"] == "Waiting for approval."
    await submit(214)
    start = len(wire.calls)
    wire.staff_members = [{"id": BOT}, {"id": USER}]
    assert not (await finish_review(214)).success and not wire.writes(start)
    wire.staff_members = [{"id": BOT}, {"id": STAFF}]
    with patch("gateway.delivery_ledger.ledger_enabled", return_value=True), \
            patch("gateway.delivery_ledger.record_obligation") as ledger, \
            patch("gateway.delivery_ledger.mark_attempting"), patch("gateway.delivery_ledger.mark_failed"):
        writes = await submit(215, team=True)
        assert [r[0] for r in writes] == ["POST", "PATCH"], writes
        ledger.assert_not_called()  # no recovery lane with an unverified chat-only route
    start = len(wire.calls)
    result = await asyncio.create_task(adapter.send(AGENTS_TEAM, "Answer 215"), context=inherited[215])
    assert not result.success and not wire.writes(start)
    path = wire.commit_delayed_patch()
    assert wire.posts_by_path[path]["text"].endswith("Answer 215")
    assert wire.posts_by_path[path]["threadId"] == "9001"
    writes = await submit(216)
    assert [r[0] for r in writes] == ["POST", "PATCH", "POST"], writes
    final_path = STAFF_POSTS + "/" + wire.write_ids[-1]
    assert wire.commit_delayed_patch() != final_path  # late progress cannot overwrite final
    assert wire.posts_by_path[final_path]["text"].endswith("Answer 216")
    writes = await submit(217)
    assert writes[-1][2]["text"].startswith("📚 Checked the wiki\n\n")
    assert (await finish_review(217)).success
    assert wire.posts_by_path[writes[-1][1]]["text"] == just_fits + "\n\n" + summary
    writes = await submit(218)
    assert wire.slow_edit_finished.is_set()
    assert [r[0] for r in writes] == ["POST", "PATCH", "PATCH"]
    assert writes[1][1] == writes[2][1] and wire.posts_by_path[writes[2][1]]["text"].endswith("Answer 218")
    # One reply to the exact team mention, including progress, readable data, and a late footer.
    start = len(wire.calls)
    first, final = await submit(219, team=True, root_mention=True)
    assert first == ("POST", AGENTS_POSTS, {"text": "📚 Checking the wiki…", "parentPostId": "219"})
    assert final[0] == "PATCH" and final[2]["text"] == "📚 Checked the wiki\n\n" + bullets
    assert (await finish_review(219)).success
    assert wire.writes(start) == [first, final, ("PATCH", final[1], {"text": final[2]["text"] + "\n\n" + summary})]
    assert wire.posts_by_path[final[1]]["parentPostId"] == "219"
    assert not any("/threads/" in path for _, path, _ in wire.calls[start:])
    assert await submit(220) == [("POST", STAFF_POSTS, {"text": bullets})]
    assert await submit(221, team=True, root_mention=True) == [
        ("POST", AGENTS_POSTS, {"text": "• **Host:** app01 · **State:** Online · **Last seen:** Now", "parentPostId": "221"})]
    # Definitive edit refusal must never move the answer into the main feed or a DM.
    first, refused, retry = await submit(222, team=True, root_mention=True)
    assert first == ("POST", AGENTS_POSTS, {"text": "📚 Checking the wiki…", "parentPostId": "222"})
    assert refused == ("PATCH", AGENTS_POSTS + "/" + wire.write_ids[-2], {"text": "📚 Checked the wiki\n\nAnswer 222"})
    assert retry == ("POST", AGENTS_POSTS, {**refused[2], "parentPostId": "222"})
    del adapter.on_processing_complete


async def check_approvals(adapter, wire, tool_started):
    import re
    from approval.gateway_wait import _await_gateway_decision
    from types import SimpleNamespace
    from gateway.run_turn_runner import TurnRunner, _renders_exec_approval_buttons

    assert _renders_exec_approval_buttons(type(adapter))
    loop = asyncio.get_running_loop()
    mention = f"![:Person]({BOT})"
    route = f"agent:chat-test:ringcentral:group:{AGENTS_TEAM}:{STAFF}"
    command = "printf approval-test"
    verbs = re.compile(r"/approve ([0-9A-F]{8})")

    async def answer(event):
        assert not event.text.startswith("/"), "Approval command reached the agent"
        assert event.text.lower() not in ("y", "n")
        if event.message_id == "100":
            await tool_started()
        preview = "printf [REDACTED]" if event.text == "masked" else command
        key = route if event.source.chat_type == "group" else f"agent:chat-test:ringcentral:dm:{STAFF_DM}"
        runner = TurnRunner.__new__(TurnRunner)
        runner._ctx = SimpleNamespace(_status_adapter=adapter, _status_chat_id=event.source.chat_id,
                                      _status_thread_metadata={}, session_key=key,
                                      _run_still_current=lambda: True, source=event.source)
        runner._runner = None
        runner._schedule = lambda coro, _: asyncio.run_coroutine_threadsafe(coro, loop)
        def notify(data):
            runner._render_approval_sync(data, background=True)
        # asyncio.to_thread carries the verified inbound context, like the gateway agent thread.
        decision = await asyncio.to_thread(_await_gateway_decision, key, notify,
                                           {"command": preview, "description": "Offline test"})
        if event.message_id in ("110", "140"):
            # A second command in the same denied/expired turn cannot re-prompt.
            await asyncio.to_thread(_await_gateway_decision, key, notify,
                                    {"command": "printf second", "description": "Offline retry"})
        decisions.put_nowait(decision.get("choice"))
        return None

    decisions = asyncio.Queue()
    adapter.set_message_handler(AsyncMock(side_effect=answer))
    args = {"creatorId": STAFF, "groupId": AGENTS_TEAM, "text": f"{mention} approval test",
            "mentions": [{"type": "Person", "id": BOT}]}
    authority = {"requester_id": STAFF, "chat_type": "group", "approvers": ["*"]}
    async def latest_code(start):
        for _ in range(100):
            for method, path, data in wire.calls[start:]:
                if method == "POST" and path == STAFF_POSTS and (match := verbs.search(data["text"])):
                    return match[1]
            await asyncio.sleep(0.01)
        raise AssertionError("No private approval prompt")

    def prompt_path(code):
        return next(p for p, row in wire.posts_by_path.items()
                    if p.startswith(STAFF_POSTS + "/") and f"/approve {code}" in row.get("text", ""))

    async def check_closed(path, status):
        for _ in range(100):
            text = wire.posts_by_path[path]["text"]
            if status in text:
                assert command in text and not verbs.search(text)
                return
            await asyncio.sleep(0.01)
        raise AssertionError(status)

    with patch("approval.context.prompt_authority", return_value=authority):
        for idx, (verb, expected) in enumerate((("approve", "once"), ("deny", "deny"), ("approve", "once"))):
            start = len(wire.calls)
            number = 100 + idx * 10
            origin = args if idx < 2 else {"groupId": STAFF_DM, "creatorId": STAFF, "text": "approval test"}
            if idx == 0:
                await wire.enqueue(post(number, **origin), post_details={"parentPostId": "9101", "threadId": "9001"})
            else:
                await wire.deliver(post(number, **origin))
            code = await latest_code(start)
            turn = adapter._approvals[code].turn
            path = prompt_path(code)
            prompt = wire.posts_by_path[path]
            assert command in prompt["text"] and "Y" in prompt["text"] and "N" in prompt["text"]
            await wire.deliver(
                post(number + 1, text=f"/approve {code}"),  # teammate's DM
                post(number + 2, **{**args, "text": f"{mention} /approve {code}"}),  # team
                post(number + 3, groupId=STAFF_DM, creatorId=STAFF, text=f"/approve {code} always"),
            )
            assert decisions.empty()
            if idx < 2:
                async def reply(offset, parent, text, **extra):
                    await wire.enqueue(post(number + offset, groupId=STAFF_DM, creatorId=STAFF, text=text),
                                       post_details={"parentPostId": parent, "text": text, **extra})
                    await wire.deliver()
                await wire.enqueue(post(number + 300, text="Y"),
                                   post_details={"parentPostId": prompt["id"], "text": "Y"})
                await reply(301, None, "Y")
                await reply(6, "99999", "Y")
                await reply(7, None, "Y", threadId=prompt["id"])
                original = prompt["text"]
                prompt["text"] = "changed"
                await reply(8, prompt["id"], "Y")
                prompt["text"] = original
                assert decisions.empty() and code in adapter._approvals
                await reply(4, prompt["id"], "Y" if idx == 0 else "n", threadId="9002")
            else:
                await wire.deliver(post(number + 4, groupId=STAFF_DM, creatorId=STAFF, text=f"/{verb} {code}"))
            assert await asyncio.wait_for(decisions.get(), 3) == expected
            await check_closed(path, "Approved once" if expected == "once" else "Denied")
            assert turn.approval_stopped == (expected == "deny")
            assert not any("printf second" in d["text"] for _, _, d in wire.writes(start))
            if idx < 2:
                await reply(9, prompt["id"], "Y")
            await wire.deliver(post(number + 5, groupId=STAFF_DM, creatorId=STAFF, text=f"/approve {code}"))
            assert any(path == STAFF_POSTS and "No matching" in data["text"]
                       for method, path, data in wire.calls[start:] if method == "POST")
            assert all(command not in data["text"] and code not in data["text"]
                       for method, path, data in wire.calls[start:] if method == "POST" and path == AGENTS_POSTS)
            if idx < 2:
                field, target = ("threadId", "9001") if idx == 0 else ("parentPostId", str(number))
                team = [(m, p, d) for m, p, d in wire.writes(start) if p.startswith(AGENTS_POSTS)]
                assert team[0][2].get(field) == target and sum(m == "POST" for m, _, _ in team) == 1
                assert [m for m, _, d in team if "Waiting" in d["text"]] == ["PATCH" if idx == 0 else "POST"]
                assert all(command not in d["text"] and code not in d["text"] for _, _, d in team)
                assert all(not ({"threadId", "parentPostId"} & data.keys())
                           for method, path, data in wire.calls[start:] if method == "POST" and path == STAFF_POSTS)

        # Bare decisions need one matching live DM prompt and strict provider ordering.
        async def bare(ident, text, stamp, **details):
            await wire.enqueue(post(ident, groupId=STAFF_DM, creatorId=STAFF, text=text),
                               post_details=dict(text=text, creationTime=stamp, **details))
            await wire.deliver()
        earlier = '2026-12-29T03:00:00Z'
        later = '2026-12-29T03:00:03Z'
        await bare(3100,'Y',earlier)
        for base, letter, expected in [(3110,'y','once'),(3130,'N','deny')]:
            start = len(wire.calls)
            await wire.deliver(post(base, **args))
            key = await latest_code(start)
            path = prompt_path(key)
            wire.posts_by_path[path]['creationTime'] = '2026-12-29T03:00:02Z'
            await bare(base+1,'Y',earlier)
            await bare(base+2,'Y',later,lastModifiedTime='2026-12-29T03:00:04Z')
            await bare(base+3,'Y',later,threadId='999')
            from dataclasses import replace
            adapter._approvals['TESTONLY'] = replace(adapter._approvals[key],request='second')
            await bare(base+4,'Y',later)
            del adapter._approvals['TESTONLY']
            assert decisions.empty() and key in adapter._approvals
            await bare(base+5,letter,later)
            assert await asyncio.wait_for(decisions.get(),3) == expected
            await check_closed(path,'Approved once' if expected == 'once' else 'Denied')
            assert key not in adapter._approvals

        # Gate expiry must remove the code, even if the text remains visible in RingCentral.
        with patch("approval.context._get_approval_timeout", return_value=0.12):
            start = len(wire.calls)
            await wire.deliver(post(140, **args))
            expired = await latest_code(start)
            turn = adapter._approvals[expired].turn
            expired_path = prompt_path(expired)
            await check_closed(expired_path, "Expired")
            assert await asyncio.wait_for(decisions.get(), 3) is None
            await wire.deliver(post(141, groupId=STAFF_DM, creatorId=STAFF, text=f"/approve {expired}"))
            assert expired not in adapter._approvals and turn.approval_stopped
            assert not any("printf second" in d["text"] or d["text"] in turn.timeout_notices
                           for _, _, d in wire.writes(start))
            assert sum(m == "POST" and p == AGENTS_POSTS for m, p, _ in wire.writes(start)) == 1

        # A redacted command stays blocked and must not fall back to a raw prompt.
        start = len(wire.calls)
        await wire.deliver(post(145, groupId=STAFF_DM, creatorId=STAFF, text="masked"))
        assert await asyncio.wait_for(decisions.get(), 3) is None
        assert not any("REDACTED" in data["text"] or verbs.search(data["text"])
                       for method, path, data in wire.calls[start:] if method == "POST")

        # A dropped/replaced connection must not keep executable approvals behind.
        start = len(wire.calls)
        await wire.deliver(post(150, **args))
        stale = await latest_code(start)
        await wire.deliver(post(151, **args))
        assert adapter._waiting_turns
        await adapter.disconnect()
        assert await asyncio.wait_for(decisions.get(), 3) is None
        assert stale not in adapter._approvals and not adapter._waiting_turns and not adapter._queued_tails


def forbid_network(event, args):
    if event in {"socket.connect", "socket.sendto", "socket.getaddrinfo", "socket.bind"}:
        raise RuntimeError("Network disabled for this offline test")


def main():
    if not __debug__:
        sys.exit("Run without -O to enable assertions.")
    sys.addaudithook(forbid_network)
    with TemporaryDirectory() as folder:
        home = Path(folder) / ".hermes/profiles/chat-test"
        plugin = home / "plugins" / PLUGIN
        plugin.mkdir(parents=True)
        for name in ("plugin.yaml", "__init__.py"):
            shutil.copy2(ROOT / name, plugin / name)
        shutil.copytree(ROOT / "ringcentral_connector", plugin / "ringcentral_connector")
        (home / "ringcentral.json").write_text(json.dumps({
            "bot_id": BOT, "primary_user_id": USER, "primary_dm_id": DM,
            "teams": {TEAM: "Engineering", AGENTS_TEAM: "Support Team"},
            "alert_team_id": AGENTS_TEAM,
        }))
        (home / "config.yaml").write_text(
            f"plugins: {{enabled: [{PLUGIN}]}}\nplatforms: {{ringcentral: {{enabled: true}}}}\n"
            "platform_toolsets: {ringcentral: [web], api_server: [web, file]}\n"
            "approvals: {mode: smart}\n"
        )
        (home / ".env").write_text(f"RINGCENTRAL_ALLOWED_USERS={USER},{STAFF},888\nRINGCENTRAL_GROUP_ALLOWED_CHATS={TEAM},{AGENTS_TEAM}\n")
        token = home / ".ringcentral-token"
        from scripts.save_token import save
        save(home, TOKEN)
        assert stat.S_IMODE(token.stat().st_mode) == 0o600
        try:
            save(home, "replacement")
        except FileExistsError:
            assert token.read_text().strip() == TOKEN
        else:
            raise AssertionError("Existing token overwritten")
        with patch.dict(os.environ, {
            "PATH": os.environ["PATH"], "HOME": folder, "HERMES_HOME": str(home),
            "XDG_STATE_HOME": str(Path(folder) / ".local/state"), "UV_OFFLINE": "1",
        }, clear=True):
            from gateway.status import flush_runtime_status
            try:
                asyncio.run(asyncio.wait_for(check(), timeout=30))
            finally:
                flush_runtime_status()
    print("PASS  Offline startup, DM and both teams, native mention replies, readable tables, queued thread isolation, single-post progress/final/reviews, late writes, lost ACK, refusal and replay handling, sender gates, reconnect, shutdown, and private standalone, threaded and coded approvals")


if __name__ == "__main__":
    main()