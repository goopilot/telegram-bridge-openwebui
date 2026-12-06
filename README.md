<div align="center">

# Telegram Bride for Open WebUI

**Two-way Telegram bridge that proxies conversations through Open WebUI's native chat API.**
Replies on Telegram appear in your real Open WebUI chat history — and vice versa.

[![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/)
[![python-telegram-bot 21.x](https://img.shields.io/badge/python--telegram--bot-21.x-blue.svg)](https://docs.python-telegram-bot.org/)
[![Docker](https://img.shields.io/badge/docker-ready-blue.svg)](Dockerfile)
[![v1.1.0](https://img.shields.io/badge/version-1.1.0-blue.svg)](CHANGELOG.md)

[Features](#features) • [How it works](#how-it-works) • [Quick start](#quick-start) • [Configuration](#configuration) • [Commands](#commands) • [Troubleshooting](#troubleshooting)

</div>

---

## Why this exists

Open WebUI has a built-in Telegram *tool* that lets the model push notifications to your phone — perfect for "ping me when you find something". But there's no built-in way to **reply** to those notifications and have the answer flow back into the same chat in Open WebUI.

This bridge fills that gap. It runs as a small sidecar service that:

- Receives your Telegram messages (long polling by default, webhooks optional)
- Creates real, persistent chats in Open WebUI via its native `/api/v1/chats/new` endpoint
- Streams the model's reply back to Telegram with a clickable link to the conversation
- Continues the same Open WebUI chat when you reply to one of the bot's messages
- Uses the model ID configured in `DEFAULT_MODEL`

The result: Telegram becomes a remote control for Open WebUI, and every chat you have over Telegram shows up in your sidebar with full history, tools, system prompts, and RAG — exactly as if you typed it in the web UI.

## Features

- 🚀 **Zero-friction setup** — single container, ~5 env vars, done
- 🔁 **True two-way sync** — every Telegram reply becomes a user message in your Open WebUI chat history
- 🔗 **Clickable backlinks** — every bot reply includes a `https://your-host/c/<chat-id>` link so you can jump straight back to the web UI
- 🧬 **Agent continuity** — when an OWUI agent sends you a Telegram message, your reply continues *that* chat, not a new one (v1.2.0)
- 🧠 **Model fidelity** — uses the selected Open WebUI model's own system prompt and generation settings
- ⚡ **Streaming responses** — replies appear token-by-token in Telegram via `editMessageText`, throttled to respect rate limits
- 📦 **Multi-message chunking** — long replies split at paragraph boundaries, not truncated
- 🖼️ **Image support** — send a photo on Telegram, it gets uploaded to OWUI and attached to a new chat
- 🎯 **Open WebUI prompt authority** — Telegram does not override the model's system prompt
- 🧠 **Per-session model switching** — `/model <name>` to change models mid-conversation
- 💾 **Persistent sessions** — chat pointers survive container restarts via a JSON file
- 🩺 **HTTP `/health` endpoint** — for Docker healthchecks, Uptime Kuma, K8s liveness probes
- 🔒 **Required per-user allowlist** — native model tools are available only to allowlisted Telegram users
- 🛠️ **Native tool execution** — passes configured model tool IDs/features to Open WebUI's saved-chat completion, including Workspace and exposed MCP tools
- 🐳 **Tiny footprint** — `python:3.12-slim` base, runs on ~50 MB RAM

## How it works

```
                                   OWUI agent or user
                                          │
                                          │ tool call (send_telegram)
                                          ▼
┌────────────┐    updates    ┌─────────────────────┐    REST     ┌──────────────┐
│  Telegram  │ ────────────► │  telegram-bridge    │ ──────────► │  Open WebUI  │
│  (your     │               │  (this container)   │             │  /api/v1/... │
│   phone)   │ ◄──────────── │                     │ ◄────────── │              │
└────────────┘   bot reply   └─────────────────────┘  completion  └──────────────┘
        ▲                          │  ▲
        │                          │  │
        │      /api/outbound       │  │ /api/chat/completions (streamed)
        └──────────────────────────┘  │
                                     │
                                     │ creates / appends to a real chat
                                     ▼
                              Open WebUI chat DB
                              (visible in your sidebar)
```

**Inbound** (phone → OWUI): Telegram updates → bridge → `/api/v1/chats/new` + `/api/chat/completions`. The bridge creates real, persistent chats.

**Outbound** (OWUI → phone, optional): the companion `send_telegram` OWUI tool (in `owui_send_telegram_tool.py`) POSTs to the bridge's `/api/outbound`. The bridge forwards to Telegram and remembers the `telegram_chat_id + telegram_message_id → owui_chat_id` route so replies are scoped to the correct recipient chat.

| Event | Open WebUI call |
|---|---|
| Telegram: new message | `POST /api/v1/chats/new` → `POST /api/chat/completions` (streamed) |
| Telegram: reply to bridge's message | `POST /api/chat/completions` (streamed, continues existing chat) |
| Telegram: reply to **agent-sent** message | `POST /api/chat/completions` (streamed, continues the *agent's* chat via outbound map) |
| Telegram: photo upload | `POST /api/v1/files/` → `POST /api/v1/chats/new` with file ref → `POST /api/chat/completions` |
| OWUI tool: `send_telegram` | `POST /api/outbound` on bridge → Telegram Bot API → bridge records `msg_id → chat_id` |

## Quick start

This bridge supports both Docker Compose and a local Python runtime. On the Mac
described by the workspace architecture guide, the active setup is local Python
supervised by launchd; Docker Compose is an alternative. Run only one instance
for a bot token, since running multiple polling instances can cause conflicts.

### Prerequisites

- A running [Open WebUI](https://github.com/open-webui/open-webui) instance (v0.13.5+)
- A Telegram bot token (get one from [@BotFather](https://t.me/BotFather))
- Your Telegram user ID (get it from [@userinfobot](https://t.me/userinfobot))
- Docker + Docker Compose (or Python 3.12+ if you prefer to run it bare)

### 1. Clone

```bash
git clone https://github.com/NopeNix/telegram-bridge-openwebui.git
cd telegram-bridge-openwebui
```

### 2. Configure

```bash
cp .env.example .env
```

Edit `.env` and fill in the **required** values:

```dotenv
TELEGRAM_BOT_TOKEN=123456789:ABCdefGHIjklMNOpqrsTUVwxyz
OPENWEBUI_API_KEY=sk-xxxxxxxxxxxxxxxxxxxxxxxx
OPENWEBUI_BASE_URL=http://host.docker.internal:3000
ALLOWED_USER_IDS=123456789
```

`OPENWEBUI_BASE_URL` notes:

| Open WebUI location | Use this value |
|---|---|
| On the host (not in Docker) | `http://host.docker.internal:3000` |
| Sibling container (same Docker network) | `http://open-webui:8080` |
| Remote server | `https://openwebui.your-domain.com` |
| Both running bare metal | `http://localhost:3000` |

Set `DEFAULT_MODEL` to the exact Open WebUI model ID the bridge should use. The `/model` command remains available for an explicit temporary model switch.

### 3. Run with Docker Compose

```bash
docker compose up -d
```

Watch the logs:

```bash
docker compose logs -f telegram-bridge
```

You should see:

```
INFO  owui-telegram: Resolving DEFAULT_MODEL…
INFO  owui-telegram: ✓ Model resolved: qwen3 (from env DEFAULT_MODEL)
INFO  owui-telegram: Application started
```

### 4. Test

Open Telegram, find your bot, send `/start`. Then send any message — within a few seconds you'll get a streamed reply with a link to your brand new Open WebUI chat.

## Configuration

All configuration is via environment variables (see [`.env.example`](.env.example)).

| Variable | Required | Default | Description |
|---|---|---|---|
| `TELEGRAM_BOT_TOKEN` | ✅ | — | Bot token from [@BotFather](https://t.me/BotFather) |
| `OPENWEBUI_API_KEY` | ✅ | — | Open WebUI API key (Settings → Account → API Keys) |
| `OPENWEBUI_BASE_URL` | | `http://localhost:3000` | Base URL of your Open WebUI instance |
| `DEFAULT_MODEL` | ✅ | — | Exact model ID to use from Open WebUI |
| `ALLOWED_USER_IDS` | ✅ | — | Comma-separated Telegram user IDs allowed to use the bot. Required because model tools execute with the bridge's Open WebUI account. |
| `REQUEST_TIMEOUT` | | `120` | HTTP timeout in seconds for OWUI API calls |
| `SESSIONS_FILE` | | `/app/data/sessions.json` | Persistent session storage path |
| `LOG_LEVEL` | | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `STREAM_THROTTLE_SECONDS` | | `1.0` | Min seconds between Telegram message edits while streaming |
| `WEBHOOK_URL` | | (polling) | When set, switches from long polling to webhook mode |
| `WEBHOOK_PORT` | | `8089` | Port to listen on for Telegram webhooks |
| `HEALTH_PORT` | | `8088` | Port for the HTTP `/health` endpoint |

### Model resolution

At startup the bridge validates that Open WebUI is version 0.13.5 or newer, then validates `DEFAULT_MODEL` against the models available to its API key. Older versions do not provide the saved-chat task contract required for native tool execution. If validation fails temporarily, readiness remains 503 while the bridge retries with backoff; it never silently chooses another model. The selected Open WebUI model supplies its system prompt and generation settings; the bridge reads its configured tool IDs, feature defaults, filters, and machine metadata for server-side tool execution.

The bridge shows live saved-response snapshots when Open WebUI publishes partial
deltas (for example, deployments with Redis-backed response state). On standalone
Open WebUI deployments that publish no deltas, Telegram may remain on the
processing placeholder until the saved assistant message reaches `done: true`;
the final snapshot is then sent normally.

### Bare-metal / non-Docker run

Use this option when Open WebUI and the bridge run directly on the same Mac.
The macOS LaunchAgent described below supervises this local Python runtime.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export $(grep -v '^#' .env | xargs)
# Use a writable path for a local runtime (the Compose default is /app/data).
export SESSIONS_FILE="$PWD/data/sessions.json"
python telegram_bot.py
```

### macOS autostart with launchd

The LaunchAgent runs the bridge's existing Python virtualenv and reads the
private `.env` file at startup. It starts at user login, stays running while
the `.env` file on `/Volumes/Data` is available, and writes logs under
`~/Library/Logs/local-ai-agent/`.

```bash
sh ../launchd/start-telegram-bridge.sh
launchctl list | grep com.local-ai-agent.telegram-bridge
curl http://127.0.0.1:8088/health
```

Stop and remove the LaunchAgent with:

```bash
sh ../launchd/stop-telegram-bridge.sh
```

The LaunchAgent and wrapper are under `../launchd/` and use this machine's
`/Volumes/Data` workspace path. Update their paths if the workspace is moved.

## Commands

| Command | Description |
|---|---|
| `/start` | Show usage help |
| `/newchat` | Start a fresh chat on the next message |
| `/id` | Show a link to the current chat |
| `/model` | List available models + show current model |
| `/model <name>` | Switch the active model mid-session |
| `/system` | Explain that system prompts are managed by the active Open WebUI model |

### Conversation flow

```
You:        "What's the best Python ORM in 2025?"
Bot:        "SQLAlchemy 2.0 and SQLModel..."   ← streamed, new chat created
            🔗 http://host:3000/c/abc-123

You:        (reply to that message) "Show me a SQLModel example"
Bot:        "Here's a quick example..."         ← streamed, same chat continued
            🔗 http://host:3000/c/abc-123

You:        /newchat
Bot:        "🆕 Next message will start a fresh chat."

You:        /model llama3.1
Bot:        "✅ Switched to: llama3.1"

You:        (sends a photo of code with caption "what does this do?")
Bot:        "This code reads a CSV file..."     ← image uploaded, new chat
            🔗 http://host:3000/c/def-456
```

### Health endpoint

```bash
curl http://localhost:8088/health
# {"status": "ok", "model": "qwen3 (from env DEFAULT_MODEL)"}
```

Returns `200` when the bot is fully initialized, `503` while still booting.

## Troubleshooting

### Bot doesn't reply

1. Check `docker compose logs telegram-bridge` for errors.
2. Verify `TELEGRAM_BOT_TOKEN` is correct — `/start` should always respond even if OWUI is down.
3. Verify `ALLOWED_USER_IDS` contains your Telegram user ID. The bridge will not start without at least one allowlisted ID.

### Open WebUI version is unsupported

The bridge requires Open WebUI v0.13.5 or newer for saved-chat task polling and native tool execution. Upgrade Open WebUI, then check `/health` again.

### Selected model unavailable

Set `DEFAULT_MODEL` to a model ID available to the API key. The bridge does not select a model from user settings or silently choose another model. To intentionally switch models, use `/model <existing-model-id>`.

### `❌ Open WebUI returned 401`

Wrong or expired `OPENWEBUI_API_KEY`. Generate a new one in Settings → Account → API Keys.

### `❌ Open WebUI returned 403`

The API key's user lacks permission. Make sure the key belongs to an admin or has the required group permissions.

### `❌ Open WebUI returned 404`

`OPENWEBUI_BASE_URL` doesn't resolve from inside the container. Try `http://host.docker.internal:3000` (host deployment) or the Docker service name (sibling container).

### Bot works, links don't open

`OPENWEBUI_BASE_URL` is set to a URL that isn't reachable from your phone. If your OWUI is behind a domain like `https://openwebui.example.com`, use that — not `http://localhost:3000`.

### Sessions forgotten after restart

You're not mounting the `data/` volume. `docker-compose.yml` includes `./data:/app/data` — check that directory exists and is writable by the container user.

## Limitations

- **Voice messages** are not yet handled. (Image support shipped in v1.1.0; voice is next.)
- **Single active chat per Telegram user.** Use `/newchat` to switch contexts.
- **Long polling by default** — fine for single-user setups. Webhook mode available via `WEBHOOK_URL`.

## Contributing

Contributions are welcome. Please open an issue first to discuss substantial changes.

```bash
git clone https://github.com/NopeNix/telegram-bridge-openwebui.git
cd telegram-bridge-openwebui
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env  # then fill in your values
python telegram_bot.py
```

## Security

- **Set `ALLOWED_USER_IDS`.** The bridge refuses to start without an allowlist because model tools execute with the bridge's Open WebUI account.
- The bot reads/writes your Open WebUI data. Treat `OPENWEBUI_API_KEY` like a password.
- The image runs as a non-root user (`uid 1000`) inside the container.
- No data is logged except operational metadata (user IDs, error responses).
- The `/health` endpoint exposes the current model name. Don't expose port `8088` to the public internet.

## Companion: OWUI `send_telegram` tool

The repo ships a companion OWUI tool at [`owui_send_telegram_tool.py`](owui_send_telegram_tool.py). It defaults to **bridge mode** and POSTs to `bridge_url/api/outbound`. Its code-level default is `http://host.docker.internal:8089`, which is not correct for every deployment; configure the URL using the table below. It falls back to direct Telegram Bot API calls if `bridge_url` is empty.

Install it in OWUI:
1. Workspace → Tools → + Create
2. Paste the contents of `owui_send_telegram_tool.py`
3. Save and configure the **Valves**:
   - Set `bridge_url` for your deployment using the table below. Do not assume
     the default `host.docker.internal` address is reachable in every topology.
   - `bridge_token` = the value of `BRIDGE_OUTBOUND_TOKEN`. Set the same token
     in both places whenever another host or container can reach the listener.
   - `openwebui_url` = `https://openwebui.example.com` (your OWUI base URL)
   - For a single-user setup, `telegram_chat_id` can be empty; the bridge uses
     the sole ID in `ALLOWED_USER_IDS`.
4. Enable the tool on your model or per-chat

| Bridge runtime and Open WebUI location | Bridge listener / networking | Tool `bridge_url` |
|---|---|---|
| Both run locally on the Mac | Keep `OUTBOUND_LISTEN=127.0.0.1`; no port mapping | `http://127.0.0.1:8089` |
| Bridge in Docker; Open WebUI on the Mac | Set `OUTBOUND_LISTEN=0.0.0.0`; publish `127.0.0.1:8089:8089` | `http://127.0.0.1:8089` |
| Both run in Docker | Put both containers on the same private Docker network; set `OUTBOUND_LISTEN=0.0.0.0` and a shared `BRIDGE_OUTBOUND_TOKEN`; do not publish the port | `http://telegram-bridge:8089` (or the bridge's service name) |

The included Compose file does not publish port 8089 by default. For the
Docker-bridge/Mac-hosted-Open-WebUI option, add
`127.0.0.1:8089:8089` to the bridge service's `ports` and set
`OUTBOUND_LISTEN=0.0.0.0` in its environment. Keep the host binding on
`127.0.0.1`; do not expose this endpoint publicly. Use a bearer token whenever
the endpoint is reachable from another host or container. A private Docker
network does not replace the bearer token; only trusted same-host loopback may
run without one.

With this tool installed, OWUI agents can ping you on Telegram **and** when you reply, the bridge routes your reply back into the same chat the agent was working in.

## CI/CD

Every push to `main` (and every `v*` tag) triggers [`.github/workflows/docker-publish.yml`](.github/workflows/docker-publish.yml), which builds the image with Docker Buildx and pushes it to Docker Hub as `nopenix/telegram-bridge-openwebui`.

Tags pushed:
- `latest` — every build from `main`
- `1.2.0`, `1.2`, etc. — on `v*` tag pushes
- short SHA — every build

**One-time setup for the repo maintainer:**

1. Create a Docker Hub access token: https://hub.docker.com/settings/security → New Access Token.
2. Add it to GitHub: repo → Settings → Secrets and variables → Actions → New repository secret.
   - Name: `DOCKER_HUB_TOKEN`
   - Value: the token from step 1
3. That's it. The next push to `main` will trigger the build.

To pull the published image:

```bash
docker pull nopenix/telegram-bridge-openwebui:latest
```

## Changelog

### v1.2.0
- **`POST /api/outbound`** endpoint on the bridge — OWUI tool proxies here instead of calling Telegram directly
- **Recipient-scoped `telegram_chat_id + telegram_message_id → owui_chat_id` mapping** persisted in `sessions.json`
- **Reply routing** checks the outbound map first, so replies to agent-sent messages continue the agent's chat
- One-time migration from v1.1's flat session layout
- Optional bearer-token auth (`BRIDGE_OUTBOUND_TOKEN`) for cross-host deployments
- Companion `send_telegram` tool v2.0.0 (in `owui_send_telegram_tool.py`)

### v1.1.0

- **Auto model resolution** — env var → OWUI user default → first available
- **Streaming responses** with throttled message edits
- **Multi-message chunking** for replies over 3500 chars
- **Image (photo) support** via OWUI file upload
- **`/model [name]`** command to list and switch models
- **`/system <prompt>`** command for per-chat system prompts
- **Persistent sessions** via JSON file (`/app/data/sessions.json`)
- **HTTP `/health` endpoint** on port 8088
- **Webhook mode** via `WEBHOOK_URL` env var
- **Better error messages** showing model name and OWUI response body
- **Real healthcheck** in docker-compose (probes `/api/models`)

### v1.0.0

- Initial release: long polling, text only, single chat per user

## License

[MIT](LICENSE) — do whatever you want, no warranty.

## Acknowledgements

- [Open WebUI](https://github.com/open-webui/open-webui) — the platform this bridges to
- [python-telegram-bot](https://github.com/python-telegram-bot/python-telegram-bot) — the Telegram client library
- Inspired by the gap left by [Sid-Sun/openwebui-telegram](https://github.com/Sid-Sun/openwebui-telegram), which uses the OpenAI-compatible API and therefore doesn't create persistent chats in Open WebUI.

---

<div align="center">

Made with too much coffee and a stubborn refusal to switch apps mid-thought.

</div>
