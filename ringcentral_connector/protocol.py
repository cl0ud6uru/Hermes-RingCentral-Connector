"""RingCentral API helpers and a read-only, interactive DM enrollment check."""

import asyncio
import getpass
import importlib.util
import re
import secrets
import sys
import uuid
import warnings
from urllib.parse import urlsplit


API = "https://platform.ringcentral.com"
POSTS = "/team-messaging/v1/posts"


class CheckError(Exception):
    """Safe to show in the terminal. Never include API response data or URLs."""


class HTTPError(CheckError):
    """A definite HTTP response, distinct from a timeout or a malformed receipt."""
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def valid_id(value):
    return bool(re.fullmatch(r"[1-9][0-9]{0,29}", str(value)))


def check_socket_url(url):
    uri = urlsplit(url)
    if (uri.scheme != "wss" or not (uri.hostname or "").endswith(".ringcentral.com")
            or uri.port not in (None, 443) or uri.username is not None
            or uri.password is not None or uri.fragment):
        raise CheckError("Unexpected WebSocket destination. No connection made.")


async def request(session, token, method, path, step, *, data=None):
    options = {} if data is None else {"json": data}
    async with session.request(method, API + path, allow_redirects=False,
                               headers={"Authorization": f"Bearer {token}"}, **options) as response:
        if not 200 <= response.status < 300:
            hint = {
                401: "Use the installed bot's access token.",
                403: "Check the app permissions.",
                429: "Wait for the RingCentral rate limit to reset.",
            }.get(response.status, "Check the API status and permissions.")
            raise HTTPError(response.status, f"{step} returned HTTP {response.status}. {hint}")
        result = await response.json()
        if not isinstance(result, dict):
            raise CheckError(f"Unexpected response during {step}.")
        return result


async def frame(ws):
    data = await ws.receive_json()
    if not (isinstance(data, list) and len(data) == 2 and all(isinstance(x, dict) for x in data)):
        raise CheckError("Unexpected RingCentral WebSocket response.")
    return data


async def subscribe(ws):
    meta, _ = await frame(ws)
    if meta.get("type") != "ConnectionDetails" or meta.get("status") != 200:
        raise CheckError("WebSocket connection was not confirmed.")
    key = str(uuid.uuid4())
    await ws.send_json([
        {"type": "ClientRequest", "messageId": key, "method": "POST",
         "path": "/restapi/v1.0/subscription/"},
        {"eventFilters": [POSTS], "deliveryMode": {"transportType": "WebSocket"}},
    ])
    while True:
        meta, result = await frame(ws)
        if meta.get("type") not in ("ClientRequest", "ClientResponse") or meta.get("messageId") != key:
            continue
        if not (200 <= int(meta.get("status", 0)) < 300 and result.get("id")
                and result.get("status", "Active") == "Active" and not result.get("disabledFilters")
                and POSTS in result.get("eventFilters", [POSTS])):
            raise CheckError("Subscription rejected. Check Team Messaging and WebSocket Subscriptions.")
        return str(result["id"])


def incoming_text(meta, payload, bot, subscription):
    body = payload.get("body")
    if not (
        meta.get("type") == "ServerNotification" and payload.get("event") == POSTS
        and str(payload.get("subscriptionId")) == subscription
        and str(payload.get("ownerId")) == bot and isinstance(body, dict)
        and valid_id(body.get("creatorId")) and str(body["creatorId"]) != bot
        and body.get("eventType") == "PostAdded" and body.get("type") == "TextMessage"
        and valid_id(body.get("id")) and valid_id(body.get("groupId"))
        and not body.get("attachments") and isinstance(body.get("text"), str)
    ):
        return None
    return body


def incoming_chat(meta, payload, bot, subscription, person):
    body = incoming_text(meta, payload, bot, subscription)
    if body and str(body["creatorId"]) == person:
        return str(body["groupId"])
    return None


def mentions_bot(body, bot):
    mentions = body.get("mentions")
    return isinstance(mentions, list) and any(
        isinstance(item, dict) and item.get("type") == "Person" and str(item.get("id")) == bot
        for item in mentions
    )


def verified_private_team(team, team_id, name):
    return (str(team.get("id")) == team_id and team.get("name") == name
            and team.get("type") == "Team" and team.get("public") is False
            and team.get("status") == "Active")


def matching_chat(meta, payload, bot, subscription, challenge, person):
    chat_id = incoming_chat(meta, payload, bot, subscription, person)
    if chat_id and payload["body"]["text"] == challenge:
        return chat_id
    return None


def verified_dm(chat, chat_id, bot, sender):
    members = chat.get("members")
    return (bot != sender and str(chat.get("id")) == chat_id
            and chat.get("type") == "Direct" and isinstance(members, list)
            and len(members) == 2
            and {str(m.get("id")) for m in members if isinstance(m, dict)} == {bot, sender})


async def wait_for_dm(session, token, ws, bot, subscription, challenge, person):
    while True:
        meta, payload = await frame(ws)
        chat_id = matching_chat(meta, payload, bot, subscription, challenge, person)
        if chat_id:
            chat = await request(session, token, "GET",
                                 f"/team-messaging/v1/conversations/{chat_id}", "DM verification")
            if verified_dm(chat, chat_id, bot, person):
                return chat_id


async def bot_identity(session, token):
    identity = await request(session, token, "GET", "/restapi/v1.0/account/~/extension/~",
                             "Bot identity (Read Accounts)")
    bot = str(identity.get("id"))
    if not valid_id(bot):
        raise CheckError("Unexpected identity. Use the installed bot access token.")
    return bot


async def socket_ticket(session, token):
    ticket = await request(session, token, "POST", "/restapi/oauth/wstoken", "WebSocket token")
    check_socket_url(ticket["uri"])
    if not ticket.get("ws_access_token"):
        raise CheckError("RingCentral did not issue a WebSocket token.")
    return ticket


async def check(session, token, person):
    bot = await bot_identity(session, token)
    if not valid_id(person) or bot == person:
        raise CheckError("The bot and the person must be distinct numeric IDs.")
    print("1/3  RingCentral accepted the credential.")
    ticket = await socket_ticket(session, token)
    async with session.ws_connect(ticket["uri"], params={"access_token": ticket["ws_access_token"]},
                                  heartbeat=30) as ws:
        subscription = await asyncio.wait_for(subscribe(ws), timeout=20)
        challenge = f"ping {secrets.randbelow(900000) + 100000}"
        print("2/3  WebSocket subscribed. Within 2 minutes, DM your bot exactly this line:")
        print(challenge, flush=True)
        dm = await asyncio.wait_for(wait_for_dm(session, token, ws, bot, subscription, challenge, person), 120)
        print("3/3  PASS. Verified your one-to-one chat. No reply sent.")
        print(f"Bot ID: {bot}\nDM ID: {dm}")


def make_session():
    import aiohttp

    async def reject_redirect(*args):
        raise CheckError("RingCentral redirected the request. Stopping.")

    trace = aiohttp.TraceConfig()
    trace.on_request_redirect.append(reject_redirect)
    return aiohttp.ClientSession(trace_configs=[trace], trust_env=False,
                                 timeout=aiohttp.ClientTimeout(total=20))


async def run(token, person):
    async with make_session() as session:
        await check(session, token, person)

def main():
    if len(sys.argv) != 2 or not valid_id(sys.argv[1]):
        sys.exit("Supply only your numeric RingCentral person ID. Never put a token on the command line.")
    if not sys.stdin.isatty():
        sys.exit("Run interactively in a private Linux terminal.")
    if not importlib.util.find_spec("aiohttp"):
        sys.exit("Missing aiohttp. Use the Hermes Python interpreter.")
    warnings.simplefilter("error", getpass.GetPassWarning)
    try:
        token = getpass.getpass("Bot access token (hidden): ").strip()
        if not token or not token.isascii() or any(c.isspace() for c in token):
            raise CheckError("Enter the access token alone.")
        asyncio.run(run(token, sys.argv[1]))
    except (KeyboardInterrupt, EOFError, getpass.GetPassWarning):
        sys.exit("Stopped. Use a private terminal with hidden input.")
    except CheckError as error:
        sys.exit(str(error))
    except asyncio.TimeoutError:
        sys.exit("Timed out. Check outbound HTTPS/WSS and send the new code in your DM after step 2.")
    except Exception as error:
        # Network errors can include a short-lived token in the WebSocket URL.
        sys.exit(f"Check stopped ({type(error).__name__}). No error details printed to protect credentials.")


if __name__ == "__main__":
    main()
