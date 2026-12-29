# Hermes RingCentral Connector

Talk to [Hermes Agent](https://hermes-agent.nousresearch.com/docs) from RingCentral Team Messaging. Send the bot a direct message or @mention it in a private team. The plugin connects over outbound HTTPS and WebSockets. No inbound webhook, public listener, or changes to Hermes core are needed for chat.

**One question, one reply.** When a registered MCP tool starts, the bot can show a short notice such as “📚 Checking the wiki…”. It edits that same reply with the answer and, if available, a self-improvement summary. In a team the reply is attached to the question, not sent to a DM. Existing threads stay in their thread.

- Uses numeric person IDs and checks the actual participants in a DM. Team access additionally requires an approved private team and a structured bot mention.
- Shows up to three distinct MCP service labels without tool arguments or raw output. A notice means a lookup started, not that it succeeded. Choose aliases that are safe for the audience to see.
- Converts Markdown tables into labeled lines. Keeps short, verified excerpts from the current thread separate from the user's request.
- Routes supported command approvals to the requester's own verified DM. Team members never receive the approval prompt in the team.
- Rejects detached sends, file delivery and ordinary slash commands. Suppresses duplicate inbound posts across gateway reconnects.

This is a community plugin. It uses gateway interfaces tested with **Hermes Agent 1.1.2 on Linux**. Run the offline checks below before changing Hermes versions.

## Start with one DM

You need a dedicated Hermes profile with a working model, an installed RingCentral bot and its access token, and your numeric RingCentral **person ID** (not a phone number, extension number or display name). The bot needs account identity lookup, Team Messaging read/write and WebSocket Subscriptions. Use the [RingCentral developer console](https://developers.ringcentral.com/) to provision the bot. The connector uses the production RingCentral API.

### 1. Get the connector and verify your DM

Run these commands as the account that runs the gateway, in a private Linux terminal. Use Python with `aiohttp` installed. Replace `301` with your person ID.

```bash
git clone https://github.com/cl0ud6uru/Hermes-RingCentral-Connector.git
cd Hermes-RingCentral-Connector
hermes plugins doctor "$PWD" --ci
python3 -I -B ringcentral_connector/protocol.py 301
```

Enter the **bot access token** at the hidden prompt, not in a command or chat. Within two minutes, send the displayed challenge to the bot in a one-to-one DM. The check prints the verified bot and DM IDs without saving the token or posting a reply.

### 2. Install in a dedicated profile

The example uses an existing profile called `rc-chat`. For a new one, run `hermes profile create rc-chat`, then configure its model before continuing. Change `profile` if your profile directory differs. Keep it **outside the checkout**. Do not run two connectors for the same bot.

```bash
profile="$HOME/.hermes/profiles/rc-chat"
plugin="$profile/plugins/ringcentral-connector"
(
  set -eu
  umask 077
  test -f "$profile/config.yaml"
  test ! -e "$profile/ringcentral.json"
  mkdir -p "$profile/plugins"
  mkdir "$plugin"
  cp -R __init__.py plugin.yaml ringcentral_connector "$plugin/"
  cp ringcentral.example.json "$profile/ringcentral.json"
)
```

Edit **`$profile/ringcentral.json`**. Replace all three example values with the verified IDs, keeping them as strings. Leave `teams` empty at first.

```json
{
  "bot_id": "777",
  "primary_user_id": "301",
  "primary_dm_id": "401",
  "teams": {}
}
```

Save the same bot token at a hidden prompt. The helper creates a new `0600` file named `.ringcentral-token` in the profile and refuses to overwrite an existing file. The plugin does not refresh tokens automatically.

```bash
python3 -I -B scripts/save_token.py "$profile"
```

### 3. Enable the plugin

In the profile's `.env`, set `RINGCENTRAL_ALLOWED_USERS` to your actual primary person ID. There are no wildcards. Leave `RINGCENTRAL_GROUP_ALLOWED_CHATS` unset for DM-only use.

```dotenv
RINGCENTRAL_ALLOWED_USERS=301
```

Merge these keys into the profile's `config.yaml` without replacing existing model settings or duplicating YAML keys. Start with **no tools**:

```yaml
plugins:
  enabled: [ringcentral-connector]
platforms:
  ringcentral:
    enabled: true
platform_toolsets:
  ringcentral: []
approvals:
  mode: manual
```

For a standalone profile, run `hermes -p rc-chat gateway run` and DM the bot a short question. If a gateway already manages that profile, use its normal profile reload procedure instead. Look for `private DM verified and WebSocket subscription confirmed` in the profile log. A successful subscription verifies connectivity; an actual DM and reply verify the full conversation.

## Add a private team

1. Add the bot to the team. Verify its numeric team ID, exact name and private, active status. Verify each additional person's ID independently.
2. Change `teams` in `ringcentral.json`, for example to `{"502": "Support Team"}`.
3. Update the profile's `.env` and reload the profile:

```dotenv
RINGCENTRAL_ALLOWED_USERS=301,302
RINGCENTRAL_GROUP_ALLOWED_CHATS=502
```

4. Select the bot from RingCentral's mention picker and ask a question. Typing the display name as plain text won't trigger it.

**Everyone in that team can read its replies**, even if they cannot invoke the bot. Only listed users can invoke it. For team approvals, additional users should DM the bot first so it can verify their private conversation. Keep private information out of shared questions.

## Tools and approvals

The explicit `platform_toolsets.ringcentral` list must resolve exactly as written and be a subset of the profile's `api_server` toolsets. This is a permissions check; you do not need to start an API server. Check which MCP servers the profile automatically includes. Begin with only the read-only tools appropriate for the entire audience. Start with `approvals.mode: manual`. Version 0.7.1 also accepts `smart`, which lets Hermes review eligible actions automatically. This is a profile-wide setting, not a RingCentral-only switch. Keep explicit human approval rules for sensitive tools. The connector rejects other modes when tools are enabled.

If a supported command needs confirmation, review the full command in the bot's DM. Choose one of these options:

- **One pending request:** send `Y` to approve once or `N` to deny as a new DM. Lowercase works too. The message must be newer than the prompt. A standalone letter targets the only pending request, so check the latest prompt first.
- **One or more requests:** use RingCentral's **Reply** on the exact approval message and type `Y` or `N`. A thread ID alone is not enough. If the client doesn't supply a parent ID, use the code instead.
- **Fallback:** send `/approve CODE` or `/deny CODE` in the DM using the code from that prompt.

The connector ignores standalone letters when there are no pending requests or more than one. Team messages cannot authorize a request. The bot edits the private prompt with the outcome and keeps waiting notices in the existing team reply.

The original requester, DM, pending request and deadline must match. If the connector can't safely display the command or verify the recipient, it won't offer approval. Approval prompts are separate from the main reply.

## Optional: Adaptive Card alerts

A trusted local producer running in the configured Hermes profile can call `ringcentral_connector.alerts.post_alert`. This is a Python library, **not** a tool exposed to the agent. Set `alert_team_id` in `ringcentral.json` to an ID already in both team lists. No destination is taken from the message payload.

```python
from ringcentral_connector.alerts import post_alert

async def report_recovery(incident_id):
    return await post_alert(incident_id, "recovered", {
        "title": "Service restored",
        "attachments": [{
            "type": "AdaptiveCard", "version": "1.0",
            "body": [{"type": "TextBlock", "text": "The health check passed.", "wrap": True}],
        }],
    })
```

Use a stable incident ID and stage. The sender records a claim in the profile's `alert-live/delivery.sqlite` before attempting delivery and reads the exact card back to confirm its bot and destination. Repeating the same incident and stage returns the stored result, including uncertain outcomes, rather than risking duplicate posts. Inspect ambiguous deliveries manually. A tagged reply can include verified card text as historical context, not as authorization or a live status check. Interactive card submissions are not supported.

## Offline tests

Use the Python executable from `hermes --print-runtime-command` in place of `python3` if your shell uses a different interpreter. If your Hermes source isn't under `~/.hermes/hermes-agent`, add `--hermes-root /path/to/hermes-agent` to each test command.

```bash
python3 -I -B run_tests.py unit
python3 -I -B run_tests.py gateway
```

The gateway suite uses the real plugin loader and a temporary profile with simulated RingCentral traffic. It exercises DM and team authorization, native replies, queued questions, in-place progress and review edits, failed writes, reconnects and one-time approvals. No live bot, model calls or real messages are needed.

## Troubleshooting

- **Enrollment fails:** Check the installed bot token, permissions, outbound HTTPS/WSS and sender ID. Never share the token, WebSocket URL or a full credential-bearing log.
- **DM works but a team is silent:** Check both allowlists, team name, privacy, active status and the mention chip. Team configuration is deliberately fail-closed.
- **The answer appears separately:** If the connector cannot safely edit a progress post, it prioritizes delivering the answer. It won't blindly repeat a final write whose outcome is unknown. Long answers may also need more than one post.
- **Plugin won't start:** Check the active profile, actual plugin directory, numeric ID strings, credential permissions and resolved toolsets. Don't symlink the plugin into a different profile.
