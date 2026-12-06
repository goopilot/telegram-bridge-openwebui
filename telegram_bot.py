"""
Open WebUI Telegram Bridge (v1.2.4).

Two-way Telegram bot that proxies conversations through Open WebUI's native
chat API. Replies on Telegram appear in your real Open WebUI chat history
and vice versa.

Inbound:  Telegram updates -> OWUI /api/v1/chats/new + /api/chat/completions
Outbound: OWUI tool -> bridge /api/outbound -> Telegram Bot API

The outbound path is critical for continuity: when an OWUI agent sends a
Telegram message via the tool, the bridge remembers which Telegram message
id was used. When the user replies to that message, the bridge looks up
the originating OWUI chat id and continues the conversation there.

Features:
- Uses DEFAULT_MODEL as its sole default model selection
- Streaming responses with throttled message edits
- Multi-message chunking for long replies
- Image (photo) support via OWUI file upload
- Model system prompt and settings are managed in Open WebUI
- Model switching at runtime (/model)
- Persistent sessions across container restarts
- Real HTTP /health endpoint for container orchestration
- Optional webhook mode (set WEBHOOK_URL)
- Optional bearer-token auth on /api/outbound
"""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import re
import threading
import time
import uuid
from collections.abc import Awaitable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, AsyncIterator, Optional

import httpx
import requests
from telegram import Update
from telegram.constants import ChatAction, ParseMode
from telegram.ext import (
    Application,
    BaseUpdateProcessor,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ---------------------------------------------------------------------------
# Configuration (environment variables)
# ---------------------------------------------------------------------------
TELEGRAM_BOT_TOKEN: str = os.environ["TELEGRAM_BOT_TOKEN"]
OPENWEBUI_BASE_URL: str = os.environ.get("OPENWEBUI_BASE_URL", "http://localhost:3000").rstrip("/")
OPENWEBUI_API_KEY: str = os.environ["OPENWEBUI_API_KEY"]
DEFAULT_MODEL: str = os.environ.get("DEFAULT_MODEL", "").strip()
ALLOWED_USER_IDS: set[int] = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").split(",") if x.strip()
}
REQUEST_TIMEOUT: float = float(os.environ.get("REQUEST_TIMEOUT", "120"))
CHAT_TASK_TIMEOUT: float = 600.0
CHAT_TASK_POLL_INTERVAL: float = 1.0
MINIMUM_OPENWEBUI_VERSION = (0, 13, 5)
MODEL_RETRY_INITIAL_DELAY: float = 5.0
MODEL_RETRY_MAX_DELAY: float = 60.0
SESSIONS_FILE: str = os.environ.get("SESSIONS_FILE", "/app/data/sessions.json")
WEBHOOK_URL: str = os.environ.get("WEBHOOK_URL", "").rstrip("/")
WEBHOOK_PORT: int = int(os.environ.get("WEBHOOK_PORT", "8089"))
WEBHOOK_LISTEN: str = os.environ.get("WEBHOOK_LISTEN", "0.0.0.0")
HEALTH_PORT: int = int(os.environ.get("HEALTH_PORT", "8088"))
OUTBOUND_PORT: int = int(os.environ.get("OUTBOUND_PORT", "8089"))
OUTBOUND_LISTEN: str = os.environ.get("OUTBOUND_LISTEN", "127.0.0.1")
BRIDGE_OUTBOUND_TOKEN: str = os.environ.get("BRIDGE_OUTBOUND_TOKEN", "")
STREAM_THROTTLE: float = float(os.environ.get("STREAM_THROTTLE_SECONDS", "1.0"))
LOG_LEVEL: str = os.environ.get("LOG_LEVEL", "INFO")
# How long after the bridge sends a message on a user's behalf we keep treating
# that chat as "current" (so a plain non-reply message continues it).
# 24h by default. Use /newchat to reset manually.
LAST_OUTBOUND_TTL_SECONDS: int = int(os.environ.get("LAST_OUTBOUND_TTL_SECONDS", str(24 * 3600)))

log = logging.getLogger("owui-telegram")
logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def chunk_message(text: str, max_len: int = 3500) -> list[str]:
    """
    Split long text at paragraph / line / word boundaries.
    Telegram's message cap is 4096 chars; we leave headroom for the backlink.
    """
    if len(text) <= max_len:
        return [text]
    chunks: list[str] = []
    remaining = text
    while remaining:
        if len(remaining) <= max_len:
            chunks.append(remaining)
            break
        split_at = remaining.rfind("\n\n", 0, max_len)
        if split_at < max_len // 2:
            split_at = remaining.rfind("\n", 0, max_len)
        if split_at < max_len // 2:
            split_at = remaining.rfind(" ", 0, max_len)
        if split_at < max_len // 2:
            split_at = max_len
        chunks.append(remaining[:split_at].rstrip())
        remaining = remaining[split_at:].lstrip()
    return chunks


def image_file_ref(file_id: str) -> dict[str, str]:
    """Build an Open WebUI chat reference for an uploaded image."""
    # Some Open WebUI versions return the content URL in `id` rather than a
    # bare file id. Reduce either form to the actual id before building URLs.
    file_id = str(file_id).strip()
    if "/api/v1/files/" in file_id:
        file_id = file_id.rsplit("/api/v1/files/", 1)[1].split("/", 1)[0]
    return {
        "type": "image",
        "id": file_id,
        # Open WebUI's chat UI builds /api/v1/files/{url}/content itself.
        "url": file_id,
        "content_type": "image/jpeg",
    }


def model_request_options(model_record: Optional[dict[str, Any]]) -> dict[str, Any]:
    """Translate Open WebUI model defaults into chat-completion request fields."""
    meta = (model_record or {}).get("meta", {})
    if not isinstance(meta, dict):
        return {}

    options: dict[str, Any] = {}
    tool_ids = meta.get("toolIds")
    if isinstance(tool_ids, list):
        configured_tools = [
            tool_id for tool_id in tool_ids if isinstance(tool_id, str) and tool_id
        ]
        if configured_tools:
            options["tool_ids"] = configured_tools

    feature_ids = meta.get("defaultFeatureIds")
    if isinstance(feature_ids, list):
        configured_features = {
            feature_id: True
            for feature_id in feature_ids
            if isinstance(feature_id, str) and feature_id
        }
        if configured_features:
            options["features"] = configured_features

    filter_ids = meta.get("defaultFilterIds")
    if isinstance(filter_ids, list):
        configured_filters = [
            filter_id for filter_id in filter_ids if isinstance(filter_id, str) and filter_id
        ]
        if configured_filters:
            options["filter_ids"] = configured_filters

    machine_id = meta.get("machineId")
    if isinstance(machine_id, str) and machine_id:
        options["machine_id"] = machine_id

    return options


def chat_branch_messages(
    history: dict[str, Any], parent_message_id: Optional[str]
) -> list[dict[str, Any]]:
    """Return conversation and tool messages on the active branch through its parent."""
    stored_messages = history.get("messages", {})
    if not isinstance(stored_messages, dict):
        return []

    branch: list[dict[str, Any]] = []
    seen: set[str] = set()
    current_id = parent_message_id
    while current_id and current_id not in seen:
        seen.add(current_id)
        message = stored_messages.get(current_id)
        if not isinstance(message, dict):
            break
        branch.append(message)
        parent_id = message.get("parentId")
        current_id = str(parent_id) if parent_id else None
    branch.reverse()

    result: list[dict[str, Any]] = []
    for message in branch:
        role = message.get("role")
        content = message.get("content")
        if role not in ("user", "assistant", "tool"):
            continue

        api_message: dict[str, Any] = {"role": role}
        if isinstance(content, (str, list)):
            api_message["content"] = content
        for field in ("name", "tool_call_id", "tool_calls", "function_call", "refusal"):
            if field in message:
                api_message[field] = message[field]

        if "content" in api_message or "tool_calls" in api_message or "function_call" in api_message:
            result.append(api_message)
    return result


def _pending_tool_approval(message: dict[str, Any]) -> bool:
    for key in ("pending_approval", "requires_approval", "approval_pending"):
        if message.get(key) is True:
            return True

    status = message.get("status")
    if isinstance(status, str) and status.lower() in {
        "pending_approval",
        "awaiting_approval",
        "approval_required",
    }:
        return True

    content = message.get("content")
    if isinstance(content, str):
        return bool(
            re.search(
                r"\b(pending approval|awaiting approval|approval (is )?required)\b",
                content,
                re.IGNORECASE,
            )
        )
    return False


# ---------------------------------------------------------------------------
# Open WebUI client
# ---------------------------------------------------------------------------
class OpenWebUI:
    """Async client for Open WebUI's chat & admin APIs."""

    def __init__(self, base_url: str, api_key: str) -> None:
        self.base_url = base_url
        self._client = httpx.AsyncClient(
            base_url=base_url,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            timeout=REQUEST_TIMEOUT,
        )
        self._validated_openwebui_version: Optional[str] = None

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _get_with_retry(
        self,
        path: str,
        *,
        params: Optional[dict[str, str]] = None,
        timeout: Optional[httpx.Timeout] = None,
    ) -> httpx.Response:
        delay = 0.25
        for attempt in range(3):
            try:
                options: dict[str, Any] = {}
                if params is not None:
                    options["params"] = params
                if timeout is not None:
                    options["timeout"] = timeout
                response = await self._client.get(path, **options)
                response.raise_for_status()
                return response
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code < 500 or attempt == 2:
                    raise
            except httpx.RequestError:
                if attempt == 2:
                    raise
            await asyncio.sleep(delay)
            delay *= 2
        raise RuntimeError("Open WebUI GET retry loop ended unexpectedly.")

    async def healthcheck(self) -> bool:
        try:
            r = await self._client.get("/api/models", timeout=5.0)
            return r.status_code == 200
        except Exception:
            return False

    async def ensure_supported_version(self) -> str:
        """Require the saved-chat task API available in Open WebUI 0.13.5+."""
        if self._validated_openwebui_version:
            return self._validated_openwebui_version

        response = await self._get_with_retry(
            "/api/version", timeout=httpx.Timeout(15.0, connect=5.0)
        )
        data = response.json()
        version = data.get("version") if isinstance(data, dict) else None
        match = re.fullmatch(
            r"v?(\d+)\.(\d+)\.(\d+)(?:[-+][0-9A-Za-z.-]+)?",
            version if isinstance(version, str) else "",
        )
        if not match:
            raise RuntimeError("Open WebUI returned an unrecognized version.")

        version_parts = tuple(int(part) for part in match.groups())
        if version_parts < MINIMUM_OPENWEBUI_VERSION:
            minimum = ".".join(str(part) for part in MINIMUM_OPENWEBUI_VERSION)
            raise RuntimeError(
                f"Open WebUI {minimum} or newer is required for saved-chat tool execution; "
                f"found {version}."
            )

        self._validated_openwebui_version = version
        return version

    async def list_models(self) -> list[dict[str, Any]]:
        """Return available models (handles both flat and wrapped response shapes)."""
        r = await self._get_with_retry(
            "/api/models", timeout=httpx.Timeout(15.0, connect=5.0)
        )
        data = r.json()
        if isinstance(data, dict) and isinstance(data.get("data"), list):
            return data["data"]
        if isinstance(data, list):
            return data
        return []

    async def get_model_record(self, model: str) -> Optional[dict[str, Any]]:
        """Fetch the workspace model settings used by the Open WebUI chat UI."""
        try:
            response = await self._get_with_retry(
                "/api/v1/models/model",
                params={"id": model},
                timeout=httpx.Timeout(15.0, connect=5.0),
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                return None
            raise

        data = response.json()
        return data if isinstance(data, dict) else None

    async def get_account_tool_approval_mode(self) -> Optional[str]:
        """Read the signed-in Open WebUI account's native tool approval mode."""
        for path in ("/api/v1/users/user/settings", "/api/v1/auths/"):
            try:
                response = await self._get_with_retry(
                    path, timeout=httpx.Timeout(15.0, connect=5.0)
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code in (404, 405):
                    continue
                raise

            data = response.json()
            if not isinstance(data, dict):
                continue

            pending: list[Any] = [data]
            while pending:
                item = pending.pop()
                if not isinstance(item, dict):
                    continue
                for key in ("tool_approval_mode", "toolApprovalMode"):
                    value = item.get(key)
                    if isinstance(value, str) and value:
                        return value
                pending.extend(value for value in item.values() if isinstance(value, dict))
        return None

    async def new_chat(
        self,
        model: str,
        content: str,
        file_ids: Optional[list[str]] = None,
    ) -> tuple[str, str, dict[str, Any]]:
        """
        Create a chat with a user message and empty assistant placeholder.
        Returns (server_chat_id, assistant_message_id, user_message).
        """
        chat_id = str(uuid.uuid4())
        user_msg_id = str(uuid.uuid4())
        assistant_msg_id = str(uuid.uuid4())
        now = int(time.time())

        user_msg: dict[str, Any] = {
            "id": user_msg_id,
            "parentId": None,
            "childrenIds": [assistant_msg_id],
            "role": "user",
            "content": content,
            "models": [model] if model else [],
            "timestamp": now,
        }
        image_files = [image_file_ref(fid) for fid in (file_ids or [])]
        if image_files:
            user_msg["files"] = image_files

        history: dict[str, dict[str, Any]] = {
            user_msg_id: user_msg,
            assistant_msg_id: {
                "id": assistant_msg_id,
                "parentId": user_msg_id,
                "childrenIds": [],
                "role": "assistant",
                "content": "",
                "model": model,
                "modelName": model,
                "modelIdx": 0,
                "done": False,
                "timestamp": now,
            },
        }

        payload: dict[str, Any] = {
            "chat": {
                "id": chat_id,
                "title": content[:50] + ("…" if len(content) > 50 else ""),
                "models": [model] if model else [],
                "params": {},
                "files": image_files,
                "history": {"messages": history, "currentId": assistant_msg_id},
                "messages": [
                    {
                        "id": user_msg_id,
                        "role": "user",
                        "content": content,
                        "models": [model] if model else [],
                        "childrenIds": [assistant_msg_id],
                        **({"files": image_files} if image_files else {}),
                    },
                    {
                        "id": assistant_msg_id,
                        "role": "assistant",
                        "content": "",
                        "parentId": user_msg_id,
                        "childrenIds": [],
                        "model": model,
                        "modelName": model,
                        "modelIdx": 0,
                        "done": False,
                    },
                ],
                "tags": [],
                "timestamp": now,
            },
        }
        r = await self._client.post("/api/v1/chats/new", json=payload)
        r.raise_for_status()
        response_data = r.json()
        server_chat_id = response_data.get("id")
        if not server_chat_id:
            server_chat_id = (response_data.get("chat") or {}).get("id")
        if not server_chat_id:
            raise RuntimeError(
                "Open WebUI created a chat but returned no chat id; "
                "cannot safely start completion"
            )
        if server_chat_id != chat_id:
            log.info(
                "Open WebUI assigned chat id %s (requested %s)",
                server_chat_id, chat_id,
            )
        return str(server_chat_id), assistant_msg_id, user_msg

    async def complete(
        self,
        chat_id: str,
        model: str,
        content: str,
        file_ids: Optional[list[str]] = None,
        assistant_message_id: Optional[str] = None,
        user_message: Optional[dict[str, Any]] = None,
        stream: bool = False,
    ) -> Any:
        """
        Run Open WebUI's native saved-chat completion and yield persisted text updates.
        """
        if not stream:
            raise ValueError("Open WebUI's native tool execution requires streaming mode.")
        if not assistant_message_id or not user_message:
            raise ValueError("A saved chat completion requires message ids and user_message.")

        model_record = await self.get_model_record(model)
        chat = await self.get_chat(
            chat_id, timeout=httpx.Timeout(15.0, connect=5.0)
        )
        parent_message_id = user_message.get("parentId")
        history = chat.get("history", {})
        messages = chat_branch_messages(
            history if isinstance(history, dict) else {},
            str(parent_message_id) if parent_message_id else None,
        )
        messages.append({"role": "user", "content": content})

        payload: dict[str, Any] = {
            "model": model,
            "messages": messages,
            "chat_id": chat_id,
            "stream": True,
            "session_id": str(uuid.uuid4()),
            "background_tasks": {
                "title_generation": False,
                "tags_generation": False,
                "follow_up_generation": False,
            },
        }
        chat_params = chat.get("params")
        approval_mode: Optional[str] = None
        if isinstance(chat_params, dict):
            saved_approval = (
                chat_params.get("tool_approval_mode")
                or chat_params.get("toolApprovalMode")
            )
            if isinstance(saved_approval, str) and saved_approval:
                approval_mode = saved_approval
        if approval_mode is None:
            try:
                approval_mode = await self.get_account_tool_approval_mode()
            except (httpx.RequestError, httpx.HTTPStatusError, ValueError):
                approval_mode = "ask"
        payload["params"] = {"tool_approval_mode": approval_mode or "ask"}

        payload.update(model_request_options(model_record))
        if "machine_id" in chat:
            saved_machine = chat["machine_id"]
            machine_was_set = True
        elif isinstance(chat_params, dict) and (
            "machine_id" in chat_params or "machineId" in chat_params
        ):
            saved_machine = (
                chat_params.get("machine_id")
                if "machine_id" in chat_params
                else chat_params.get("machineId")
            )
            machine_was_set = True
        else:
            saved_machine = None
            machine_was_set = False
        if machine_was_set:
            if isinstance(saved_machine, str) and saved_machine:
                payload["machine_id"] = saved_machine
            elif saved_machine is None:
                payload.pop("machine_id", None)
        payload["id"] = assistant_message_id
        payload["user_message"] = user_message
        if file_ids:
            payload["files"] = [image_file_ref(fid) for fid in file_ids]

        return self._stream_saved_completion(payload, chat_id, assistant_message_id)

    async def _stream_saved_completion(
        self, payload: dict[str, Any], chat_id: str, assistant_message_id: str
    ) -> AsyncIterator[str]:
        try:
            response = await self._client.post("/api/chat/completions", json=payload)
            response.raise_for_status()
        except httpx.RequestError as exc:
            raise RuntimeError(
                "Open WebUI completion transport failed after submission may have occurred. "
                f"Check the saved chat before resending: "
                f"{OPENWEBUI_BASE_URL}/c/{chat_id}"
            ) from exc
        result = response.json()
        if not isinstance(result, dict) or result.get("status") is not True:
            raise RuntimeError("Open WebUI did not accept the saved-chat completion.")
        if result.get("chat_id") and result["chat_id"] != chat_id:
            raise RuntimeError("Open WebUI returned a different chat for the completion.")
        completion_task_ids = result.get("task_ids", [])
        if (
            not isinstance(completion_task_ids, list)
            or any(not isinstance(task_id, str) or not task_id for task_id in completion_task_ids)
        ):
            raise RuntimeError("Open WebUI returned invalid completion task IDs.")
        completion_task_ids = set(completion_task_ids)

        deadline = time.monotonic() + CHAT_TASK_TIMEOUT
        last_text = ""
        poll_interval = CHAT_TASK_POLL_INTERVAL
        request_timeout = httpx.Timeout(10.0, connect=5.0)

        while time.monotonic() < deadline:
            try:
                task_response = await self._get_with_retry(
                    f"/api/tasks/chat/{chat_id}", timeout=request_timeout
                )
            except httpx.RequestError as exc:
                raise RuntimeError(
                    "Open WebUI completion status could not be confirmed after the "
                    f"request was submitted. Check the saved chat before resending: "
                    f"{OPENWEBUI_BASE_URL}/c/{chat_id}"
                ) from exc
            task_state = task_response.json()
            active_task_ids = (
                task_state.get("task_ids", []) if isinstance(task_state, dict) else None
            )
            if (
                not isinstance(active_task_ids, list)
                or any(not isinstance(task_id, str) for task_id in active_task_ids)
            ):
                raise RuntimeError("Open WebUI returned an invalid chat-task status.")

            try:
                chat = await self.get_chat(chat_id, timeout=request_timeout)
            except httpx.RequestError as exc:
                raise RuntimeError(
                    "Open WebUI completion status could not be confirmed after the "
                    f"request was submitted. Check the saved chat before resending: "
                    f"{OPENWEBUI_BASE_URL}/c/{chat_id}"
                ) from exc
            history = chat.get("history", {})
            stored_messages = history.get("messages", {}) if isinstance(history, dict) else {}
            assistant = (
                stored_messages.get(assistant_message_id, {})
                if isinstance(stored_messages, dict)
                else {}
            )
            if not isinstance(assistant, dict):
                assistant = {}

            if assistant.get("error"):
                raise RuntimeError(
                    "Open WebUI reported a completion error. Check the saved chat for details."
                )

            text = assistant.get("content")
            if isinstance(text, str) and text != last_text:
                yield text
                last_text = text

            if (
                assistant.get("done") is True
                and not completion_task_ids.intersection(active_task_ids)
            ):
                if _pending_tool_approval(assistant):
                    raise RuntimeError(
                        "A tool call is awaiting approval. "
                        f"Open the saved chat to approve or reject it: "
                        f"{OPENWEBUI_BASE_URL}/c/{chat_id}"
                    )
                if not last_text.strip():
                    raise RuntimeError(
                        "Open WebUI finished without a readable assistant response."
                    )
                return

            await asyncio.sleep(poll_interval)
            poll_interval = min(poll_interval * 1.5, 5.0)

        raise RuntimeError(
            "Open WebUI completion outcome is unknown because the saved-chat "
            f"poll exceeded {int(CHAT_TASK_TIMEOUT)} seconds. "
            f"Check the saved chat before resending: {OPENWEBUI_BASE_URL}/c/{chat_id}"
        )

    async def upload_file(self, file_bytes: bytes, filename: str) -> str:
        """Upload a binary file to OWUI and return its file id."""
        async with httpx.AsyncClient(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {OPENWEBUI_API_KEY}"},
            timeout=REQUEST_TIMEOUT,
        ) as c:
            files = {"file": (filename, file_bytes)}
            r = await c.post("/api/v1/files/", files=files)
            r.raise_for_status()
            file_id = str(r.json()["id"])
            if "/api/v1/files/" in file_id:
                file_id = file_id.rsplit("/api/v1/files/", 1)[1].split("/", 1)[0]
            return file_id

    async def get_chat(
        self, chat_id: str, timeout: Optional[httpx.Timeout] = None
    ) -> dict[str, Any]:
        """Fetch a saved chat from Open WebUI."""
        r = await self._get_with_retry(f"/api/v1/chats/{chat_id}", timeout=timeout)
        data = r.json()
        chat = data.get("chat", data)
        if not isinstance(chat, dict):
            raise RuntimeError("Open WebUI returned an invalid chat record.")
        return chat

    async def get_assistant_message(
        self, chat_id: str, assistant_message_id: str
    ) -> dict[str, Any]:
        """Read a specific assistant message saved in a chat."""
        chat = await self.get_chat(chat_id)
        history = chat.get("history", {})
        messages = history.get("messages", {}) if isinstance(history, dict) else {}
        message = messages.get(assistant_message_id) if isinstance(messages, dict) else None
        if not isinstance(message, dict):
            raise RuntimeError("Open WebUI did not save the requested assistant message.")
        return message

    async def get_current_message_id(self, chat_id: str) -> Optional[str]:
        """Return the active leaf message ID to use as the next turn's parent."""
        chat = await self.get_chat(chat_id)
        history = chat.get("history", {})
        current_id = history.get("currentId")
        if current_id:
            return str(current_id)

        messages = history.get("messages", {})
        if isinstance(messages, dict):
            assistant_messages = [
                message for message in messages.values()
                if isinstance(message, dict)
                and message.get("role") == "assistant"
                and message.get("id")
            ]
            if assistant_messages:
                latest = max(assistant_messages, key=lambda item: item.get("timestamp", 0))
                return str(latest["id"])

        messages = chat.get("messages", [])
        if isinstance(messages, list):
            for message in reversed(messages):
                if isinstance(message, dict) and message.get("role") == "assistant" and message.get("id"):
                    return str(message["id"])
        return None


owui = OpenWebUI(OPENWEBUI_BASE_URL, OPENWEBUI_API_KEY)


# ---------------------------------------------------------------------------
# Model resolution
# ---------------------------------------------------------------------------
@dataclass
class ResolvedModel:
    name: str
    source: str

    def __str__(self) -> str:
        return f"{self.name} (from {self.source})"


_current_model: Optional[ResolvedModel] = None
_current_model_lock = threading.Lock()


async def resolve_model(specific: Optional[str] = None) -> ResolvedModel:
    """Resolve the configured model or an explicit /model selection."""
    model_id = specific or DEFAULT_MODEL
    if not model_id:
        raise RuntimeError("DEFAULT_MODEL is required.")

    await owui.ensure_supported_version()
    models = await owui.list_models()
    valid_ids = {model.get("id") for model in models}
    if model_id not in valid_ids:
        raise RuntimeError(f"Open WebUI does not expose model {model_id!r}.")

    source = "explicit (/model command)" if specific else "env DEFAULT_MODEL"
    return ResolvedModel(model_id, source)


def current_model() -> ResolvedModel:
    if _current_model is None:
        raise RuntimeError("No model resolved. Set DEFAULT_MODEL.")
    return _current_model


def set_current_model(model: ResolvedModel) -> None:
    global _current_model
    with _current_model_lock:
        _current_model = model


# ---------------------------------------------------------------------------
# Persistent session store
# ---------------------------------------------------------------------------
@dataclass
class UserSession:
    chat_id: Optional[str] = None
    system_prompt: Optional[str] = None


class SessionStore:
    """
    JSON-backed per-user session storage with atomic writes.

    Stores two kinds of state:
    - Per-user session: telegram_user_id -> { chat_id, system_prompt }
    - Outbound message map: telegram_chat_id + telegram_message_id -> owui_chat_id
      (used to route Telegram replies back to the originating OWUI chat)
    """

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._write_lock = threading.Lock()
        self._save_timer: Optional[threading.Timer] = None
        self._data: dict[str, Any] = self._load()
        # Ensure subkeys exist
        self._data.setdefault("sessions", {})
        self._data.setdefault("outbound", {})

    def _load(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"sessions": {}, "outbound": {}}
        try:
            data = json.loads(self.path.read_text())
        except Exception as e:
            log.warning("Could not load sessions from %s: %s", self.path, e)
            return {"sessions": {}, "outbound": {}}

        # One-time migration from v1.0/v1.1 format (root keys were user ids)
        # to v1.2 format (everything nested under "sessions" / "outbound").
        if not isinstance(data, dict):
            return {"sessions": {}, "outbound": {}}
        legacy = {
            k: v for k, v in data.items()
            if k not in ("sessions", "outbound", "last_outbound")
            and isinstance(v, dict)
            and not v.get("outbound")  # avoid false positives
        }
        if legacy:
            log.info("Migrating %d legacy session entries to v1.2 layout", len(legacy))
            data.setdefault("sessions", {}).update(
                {uid: {"chat_id": e.get("chat_id"), "system_prompt": e.get("system_prompt")}
                 for uid, e in legacy.items()}
            )
            for k in legacy:
                data.pop(k, None)
        data.setdefault("sessions", {})
        data.setdefault("outbound", {})
        # Persist migration immediately so the file is clean from boot 1.
        if legacy:
            try:
                tmp = self.path.with_suffix(".tmp")
                tmp.write_text(json.dumps(data, indent=2))
                tmp.replace(self.path)
            except Exception as e:
                log.warning("Could not persist migration: %s", e)
        return data

    def _save(self, *, debounce: bool = False) -> None:
        if debounce:
            if self._save_timer is None:
                self._save_timer = threading.Timer(0.5, self._flush_debounced_save)
                self._save_timer.daemon = True
                self._save_timer.start()
            return
        self._write_snapshot(json.dumps(self._data, indent=2))

    def _flush_debounced_save(self) -> None:
        with self._lock:
            self._save_timer = None
        self._write_snapshot(snapshot)

    def _write_snapshot(self, snapshot: str) -> None:
        try:
            with self._write_lock:
                tmp = self.path.with_suffix(".tmp")
                tmp.write_text(snapshot)
                tmp.replace(self.path)
        except Exception as e:
            log.warning("Could not save sessions: %s", e)

    # ---- user sessions ----------------------------------------------------
    def get(self, user_id: int) -> UserSession:
        with self._lock:
            entry = self._data["sessions"].setdefault(str(user_id), {})
            return UserSession(
                chat_id=entry.get("chat_id"),
                system_prompt=entry.get("system_prompt") or None,
            )

    def update(self, user_id: int, *, chat_id: Optional[str] = None,
               system_prompt: Optional[str] = None,
               clear_system_prompt: bool = False) -> UserSession:
        with self._lock:
            entry = self._data["sessions"].setdefault(str(user_id), {})
            if chat_id is not None:
                entry["chat_id"] = chat_id
            if clear_system_prompt:
                entry["system_prompt"] = None
            elif system_prompt is not None:
                entry["system_prompt"] = system_prompt
            self._save()
            return UserSession(
                chat_id=entry.get("chat_id"),
                system_prompt=entry.get("system_prompt"),
            )

    # ---- outbound message map --------------------------------------------
    def remember_outbound(
        self, telegram_chat_id: int | str, telegram_message_id: int, owui_chat_id: str
    ) -> None:
        """Record which Open WebUI chat produced a Telegram message."""
        with self._lock:
            self._data["outbound"][f"{telegram_chat_id}:{telegram_message_id}"] = {
                "telegram_chat_id": str(telegram_chat_id),
                "owui_chat_id": owui_chat_id,
            }
            # Bound the on-disk routing table and batch writes. The in-memory
            # route is available immediately for replies to newly sent messages.
            outbound = self._data["outbound"]
            while len(outbound) > 2000:
                outbound.pop(next(iter(outbound)))
            self._save(debounce=True)

    def lookup_outbound(
        self, telegram_chat_id: int | str, telegram_message_id: int
    ) -> Optional[str]:
        """Return a mapped OWUI chat only for the same Telegram recipient."""
        with self._lock:
            entry = self._data["outbound"].get(
                f"{telegram_chat_id}:{telegram_message_id}"
            )
            if (
                not isinstance(entry, dict)
                or entry.get("telegram_chat_id") != str(telegram_chat_id)
            ):
                return None
            chat_id = entry.get("owui_chat_id")
            return chat_id if isinstance(chat_id, str) else None

    def remember_last_outbound_for(
        self,
        user_id: int,
        telegram_chat_id: int | str,
        telegram_message_id: int,
        owui_chat_id: str,
    ) -> None:
        """Stamp the user's last outbound for one Telegram chat."""
        with self._lock:
            self._data.setdefault("last_outbound", {})
            self._data["last_outbound"][f"{user_id}:{telegram_chat_id}"] = {
                "ts": time.time(),
                "telegram_chat_id": str(telegram_chat_id),
                "telegram_message_id": telegram_message_id,
                "owui_chat_id": owui_chat_id,
            }
            # This single per-turn pointer is read immediately by a new turn
            # and is small; keep its persistence synchronous. Per-message
            # outbound records above remain batched.
            self._save()

    def get_last_outbound_for(
        self, user_id: int, telegram_chat_id: int | str, ttl_seconds: int
    ) -> Optional[dict]:
        """Return the user's last outbound in this chat, ignoring legacy routes."""
        with self._lock:
            entry = self._data.get("last_outbound", {}).get(
                f"{user_id}:{telegram_chat_id}"
            )
            if (
                not isinstance(entry, dict)
                or entry.get("telegram_chat_id") != str(telegram_chat_id)
            ):
                return None
            age = time.time() - float(entry.get("ts", 0))
            if age > ttl_seconds:
                return None
            return entry

    def clear_last_outbound_for(self, user_id: int) -> None:
        """Used by /newchat to force the next message to start a fresh chat."""
        with self._lock:
            last_outbound = self._data.get("last_outbound", {})
            for key in list(last_outbound):
                if key == str(user_id) or key.startswith(f"{user_id}:"):
                    last_outbound.pop(key, None)
            self._save()


sessions = SessionStore(SESSIONS_FILE)


# ---------------------------------------------------------------------------
# HTTP health + outbound server
# ---------------------------------------------------------------------------
class _JSONHandler(BaseHTTPRequestHandler):
    """Base HTTP handler with JSON response helpers."""

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        # Silence the default request logger; we have our own.
        return

    def _write_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class _HealthHandler(_JSONHandler):
    def do_GET(self) -> None:  # noqa: N802 (BaseHTTPRequestHandler API)
        if self.path == "/health":
            ready = _current_model is not None
            self._write_json(
                200 if ready else 503,
                {
                    "status": "ok" if ready else "starting",
                    "model": str(_current_model) if _current_model else None,
                },
            )
            return
        self._write_json(404, {"error": "not found"})


class _OutboundHandler(_JSONHandler):
    def do_POST(self) -> None:  # noqa: N802
        if self.path == "/api/outbound":
            self._handle_outbound()
            return
        self._write_json(404, {"error": "not found"})

    def _handle_outbound(self) -> None:
        """Receive a message from the OWUI tool, send via Telegram, remember the mapping."""
        # Auth check (only enforced when BRIDGE_OUTBOUND_TOKEN is set)
        if BRIDGE_OUTBOUND_TOKEN:
            auth = self.headers.get("Authorization", "")
            if auth != f"Bearer {BRIDGE_OUTBOUND_TOKEN}":
                log.warning("Rejected /api/outbound: bad/missing auth header")
                self._write_json(401, {"error": "unauthorized"})
                return

        # Parse body
        length = int(self.headers.get("Content-Length", "0"))
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError as e:
            self._write_json(400, {"error": f"invalid JSON: {e}"})
            return

        chat_id = body.get("chat_id", "").strip()
        message = body.get("message", "").strip()
        title = body.get("title", "").strip() or None
        include_backlink = bool(body.get("include_backlink", True))
        openwebui_url = body.get("openwebui_url", "").strip().rstrip("/") or OPENWEBUI_BASE_URL

        if not chat_id:
            self._write_json(400, {"error": "chat_id is required"})
            return
        if not message:
            self._write_json(400, {"error": "message is required"})
            return

        # Compose the text (same format the v1.0 tool used, for compat)
        parts: list[str] = []
        if title:
            parts.append(f"*{title}*\n")
        parts.append(message)
        if include_backlink:
            parts.append(f"\n🔗 Open conversation in Open WebUI →: {openwebui_url}/c/{chat_id}")
        text = "\n".join(parts).strip()

        # Determine the Telegram recipient chat_id.
        # Priority: explicit telegram_chat_id in body > single ALLOWED_USER_IDS entry.
        # Multi-user setups MUST pass telegram_chat_id explicitly — there's no
        # other way for the bridge to know which Telegram user the OWUI agent
        # is sending on behalf of.
        telegram_chat_id = str(body.get("telegram_chat_id", "") or "").strip()
        if not telegram_chat_id:
            if len(ALLOWED_USER_IDS) == 1:
                # Single-user deployment: fall back to the allowed user.
                telegram_chat_id = str(next(iter(ALLOWED_USER_IDS)))
                log.info(
                    "Outbound: telegram_chat_id not in body, "
                    "using sole ALLOWED_USER_IDS=%s", telegram_chat_id,
                )
            else:
                # Empty or multi-user: we have no way to pick. Bail out cleanly.
                err = (
                    "telegram_chat_id is required in the request body "
                    "(or set ALLOWED_USER_IDS to a single Telegram user id)"
                )
                log.error("Outbound rejected: %s", err)
                self._write_json(400, {"error": err})
                return

        # Send via Telegram Bot API (sync, since we run in a thread)
        try:
            resp = requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                data={
                    "chat_id": telegram_chat_id,
                    "text": text,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": "true",
                },
                timeout=REQUEST_TIMEOUT,
            )
        except Exception as e:
            log.error("Telegram send failed (%s)", type(e).__name__)
            self._write_json(502, {"error": "telegram request failed"})
            return

        if resp.status_code != 200:
            log.error("Telegram API returned HTTP %s", resp.status_code)
            self._write_json(502, {"error": "telegram API request failed"})
            return

        result = resp.json()["result"]
        telegram_message_id = result["message_id"]
        result_chat = result.get("chat")
        canonical_chat_id = (
            str(result_chat["id"])
            if isinstance(result_chat, dict) and result_chat.get("id") is not None
            else telegram_chat_id
        )
        # Remember the mapping so a Telegram reply routes back to the OWUI chat
        sessions.remember_outbound(
            canonical_chat_id, telegram_message_id, chat_id
        )
        log.info(
            "Outbound: telegram_msg_id=%s -> owui_chat_id=%s (%d chars)",
            telegram_message_id, chat_id, len(text),
        )
        self._write_json(
            200,
            {"ok": True, "telegram_message_id": telegram_message_id, "chat_id": chat_id},
        )


def start_http_server() -> None:
    """
    Start two HTTP listeners:
    - /health on HEALTH_PORT (default 8088) bound to all interfaces, so Docker healthchecks work.
    - /api/outbound on OUTBOUND_PORT (default 8089) bound to OUTBOUND_LISTEN (default 127.0.0.1)
      so the OWUI tool inside the same host can reach it but the internet can't.
    """
    # Health server — public-ish, read-only
    health_server = HTTPServer(("0.0.0.0", HEALTH_PORT), _HealthHandler)
    threading.Thread(
        target=health_server.serve_forever, daemon=True, name="health-server",
    ).start()
    log.info("Health endpoint: http://0.0.0.0:%d/health", HEALTH_PORT)

    # Outbound API — loopback by default for safety
    outbound_server = HTTPServer((OUTBOUND_LISTEN, OUTBOUND_PORT), _OutboundHandler)
    threading.Thread(
        target=outbound_server.serve_forever, daemon=True, name="outbound-server",
    ).start()
    log.info(
        "Outbound API:   http://%s:%d/api/outbound (auth: %s)",
        OUTBOUND_LISTEN, OUTBOUND_PORT,
        "bearer token" if BRIDGE_OUTBOUND_TOKEN else "disabled — relies on bind address",
    )


# ---------------------------------------------------------------------------
# Authorization decorator
# ---------------------------------------------------------------------------
def authorized(func: Any) -> Any:
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE) -> Any:
        user = update.effective_user
        if not ALLOWED_USER_IDS or user is None or user.id not in ALLOWED_USER_IDS:
            log.warning("Rejected Telegram update because the user is not allowlisted.")
            return
        return await func(update, context)
    return wrapper


class TelegramChatUpdateProcessor(BaseUpdateProcessor):
    """Queue each chat's updates before consuming a global execution slot."""

    def __init__(self, max_concurrent_updates: int) -> None:
        super().__init__(max_concurrent_updates)
        self._chat_locks: dict[int, tuple[asyncio.Lock, int]] = {}
        self._execution_slots = asyncio.Semaphore(max_concurrent_updates)

    # Queue by chat before acquiring an execution slot; the base implementation
    # takes its global semaphore before calling do_process_update.
    async def process_update(  # type: ignore[override]
        self, update: object, coroutine: Awaitable[Any]
    ) -> None:
        effective_chat = getattr(update, "effective_chat", None)
        chat_id = getattr(effective_chat, "id", None)
        effective_user = getattr(update, "effective_user", None)
        user_id = getattr(effective_user, "id", None)
        # Rejected users must not populate either lock registry.
        if user_id is not None and user_id not in ALLOWED_USER_IDS:
            await coroutine
            return

        if chat_id is None:
            await self._run_with_route_lock(update, user_id, coroutine)
            return

        lock, users = self._chat_locks.get(chat_id, (None, 0))
        if lock is None:
            lock = asyncio.Lock()
        self._chat_locks[chat_id] = (lock, users + 1)
        try:
            async with lock:
                await self._run_with_route_lock(update, user_id, coroutine)
        finally:
            current_lock, users = self._chat_locks[chat_id]
            if users <= 1:
                self._chat_locks.pop(chat_id, None)
            else:
                self._chat_locks[chat_id] = (current_lock, users - 1)

    async def _run_with_route_lock(
        self, update: object, user_id: Optional[int], coroutine: Awaitable[Any]
    ) -> None:
        target_chat_id = _resolved_target_chat_id.get()
        if target_chat_id is _unresolved_target:
            target_chat_id = (
                _resolve_target_chat_id(update, user_id) if user_id is not None else None
            )
        token = _resolved_target_chat_id.set(target_chat_id)
        try:
            if target_chat_id is not None:
                async with _openwebui_chat_lock(target_chat_id):
                    async with self._execution_slots:
                        await coroutine
            else:
                async with self._execution_slots:
                    await coroutine
        finally:
            _resolved_target_chat_id.reset(token)

    async def do_process_update(
        self, update: object, coroutine: Awaitable[Any]
    ) -> None:
        await coroutine

    async def initialize(self) -> None:
        return None

    async def shutdown(self) -> None:
        return None


class _ReentrantAsyncLock:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._owner: Optional[asyncio.Task[Any]] = None
        self._depth = 0
        self._users = 0

    async def __aenter__(self) -> "_ReentrantAsyncLock":
        task = asyncio.current_task()
        if task is not None and task is self._owner:
            self._depth += 1
            return self
        self._users += 1
        try:
            await self._lock.acquire()
        except BaseException:
            self._users -= 1
            if self._users == 0 and _openwebui_chat_locks.get(self._chat_id) is self:
                _openwebui_chat_locks.pop(self._chat_id, None)
            raise
        self._owner = task
        self._depth = 1
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._depth -= 1
        if self._depth == 0:
            self._owner = None
            self._lock.release()
            self._users -= 1
            if self._users == 0 and _openwebui_chat_locks.get(self._chat_id) is self:
                _openwebui_chat_locks.pop(self._chat_id, None)


_openwebui_chat_locks: dict[str, _ReentrantAsyncLock] = {}
_unresolved_target = object()
_resolved_target_chat_id: contextvars.ContextVar[Any] = contextvars.ContextVar(
    "resolved_target_chat_id", default=_unresolved_target
)


def _openwebui_chat_lock(chat_id: str) -> _ReentrantAsyncLock:
    lock = _openwebui_chat_locks.get(chat_id)
    if lock is None:
        lock = _ReentrantAsyncLock()
        lock._chat_id = chat_id
        _openwebui_chat_locks[chat_id] = lock
    return lock


# ---------------------------------------------------------------------------
# Telegram command handlers
# ---------------------------------------------------------------------------
@authorized
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(
        "👋 Connected to your Open WebUI.\n\n"
        "• Send any message — starts a new chat.\n"
        "• Reply to one of my messages — continues that chat.\n"
        "• Send a photo with caption — image gets attached to a new chat.\n"
        "• /newchat — start a fresh chat.\n"
        "• /id — show a link to the current chat.\n"
        "• /model [name] — show or switch the active model.\n"
        "• /system [show|clear|<prompt>] — manage per-chat system prompt.\n"
    )


@authorized
async def cmd_newchat(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    sessions.update(update.effective_user.id, chat_id=None)
    sessions.clear_last_outbound_for(update.effective_user.id)
    await update.message.reply_text("🆕 Next message will start a fresh chat.")


@authorized
async def cmd_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    s = sessions.get(update.effective_user.id)
    if not s.chat_id:
        await update.message.reply_text("No active chat yet — send a message to start one.")
        return
    url = f"{OPENWEBUI_BASE_URL}/c/{s.chat_id}"
    await update.message.reply_text(f"Current chat: {url}", disable_web_page_preview=True)


@authorized
async def cmd_model(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    args = context.args or []

    if not args:
        try:
            models = await owui.list_models()
            active_model = current_model()
        except Exception as e:
            log.error("Model listing failed (%s)", type(e).__name__)
            await update.message.reply_text(
                telegram_error_message(e, "listing Open WebUI models")
            )
            return
        model_lines = "\n".join(f"  • `{m.get('id')}`" for m in models[:25])
        await update.message.reply_text(
            f"Current model: `{active_model.name}`\n"
            f"Source: {active_model.source}\n\n"
            f"Available models (first 25):\n{model_lines}\n\n"
            f"Use `/model <name>` to switch.",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    requested = args[0]
    try:
        new_model = await resolve_model(specific=requested)
        set_current_model(new_model)
        await update.message.reply_text(
            f"✅ Switched to: `{new_model.name}`",
            parse_mode=ParseMode.MARKDOWN,
        )
    except Exception as e:
        log.error("Model switch failed (%s)", type(e).__name__)
        await update.message.reply_text(
            telegram_error_message(e, "switching the model")
        )


@authorized
async def cmd_system(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    args = context.args or []

    if not args or args[0].lower() == "show":
        await update.message.reply_text(
            "The active model's system prompt is managed in Open WebUI. "
            "Telegram does not override it."
        )
        return

    await update.message.reply_text(
        "Telegram-side system prompt overrides are disabled so Open WebUI remains "
        "the source of truth. Edit the model prompt in Open WebUI instead."
    )


# ---------------------------------------------------------------------------
# Message handlers
# ---------------------------------------------------------------------------
def _resolve_target_chat_id(update: Update, user_id: int) -> Optional[str]:
    """
    Decide which OWUI chat a Telegram message should be appended to.

    Priority:
    1. Explicit Telegram reply to a known outbound message (from outbound map).
    2. Explicit Telegram reply to any bot message AND we have a current chat.
    3. Plain (non-reply) message BUT the bridge recently sent something on
       the user's behalf within LAST_OUTBOUND_TTL_SECONDS — continue that chat.
       This is the default behavior the user wants: send any text on Telegram,
       bridge figures out the current chat from context.
    4. Otherwise None → on_message will create a new chat.
    """
    msg = update.message
    telegram_chat_id = update.effective_chat.id if update.effective_chat else None

    # ---- (1) + (2): explicit Telegram reply ---------------------------
    reply_to_message = getattr(msg, "reply_to_message", None) if msg else None
    if reply_to_message and telegram_chat_id is not None:
        reply_id = reply_to_message.message_id
        mapped = sessions.lookup_outbound(telegram_chat_id, reply_id)
        if mapped:
            log.info(
                "Routing reply via outbound map: tg_msg=%s -> owui_chat=%s",
                reply_id, mapped,
            )
            return mapped

        # An explicit reply must not fall through to the plain-message
        # recency route: the reply target did not prove this conversation.
        log.info(
            "Reply has no scoped outbound mapping: tg_msg=%s",
            reply_id,
        )
        return None

    # ---- (3): plain message, fall back to last outbound within TTL ----
    if telegram_chat_id is None:
        return None
    last = sessions.get_last_outbound_for(
        user_id, telegram_chat_id, LAST_OUTBOUND_TTL_SECONDS
    )
    if last:
        log.info(
            "Routing plain message via last_outbound (tg_msg=%s, age=%ds): owui_chat=%s",
            last.get("telegram_message_id"),
            int(time.time() - float(last.get("ts", 0))),
            last.get("owui_chat_id"),
        )
        return last.get("owui_chat_id")

    return None


async def _stream_reply_to_telegram(
    update: Update,
    chat_id: str,
    assistant_message_id: str,
    stream: AsyncIterator[str],
) -> Optional[int]:
    """Edit a placeholder message as tokens arrive, then chunk if needed.

    Returns the message_id of the LAST message sent (the backlink), so the
    caller can record it as the user's "last outbound" for continuity.
    """
    placeholder = await update.message.reply_text("…")

    def remember(message: Any) -> None:
        telegram_chat = update.effective_chat
        if telegram_chat is not None:
            sessions.remember_outbound(
                telegram_chat.id, message.message_id, chat_id
            )

    remember(placeholder)
    accumulated = ""
    last_edit = 0.0

    async for chunk in stream:
        accumulated = chunk
        now = time.monotonic()
        if now - last_edit >= STREAM_THROTTLE:
            preview = accumulated if len(accumulated) <= 4000 else accumulated[-4000:]
            try:
                await placeholder.edit_text(preview + " …")
            except Exception as e:
                log.warning(
                    "Could not update Telegram response preview (%s)",
                    type(e).__name__,
                )
            last_edit = now

    if not accumulated.strip():
        log.warning(
            "Open WebUI stream contained no text for chat %s; checking saved chat",
            chat_id,
        )
        try:
            assistant = await owui.get_assistant_message(chat_id, assistant_message_id)
            content = assistant.get("content")
            accumulated = content if isinstance(content, str) else ""
        except Exception as e:
            log.warning(
                "Could not retrieve saved Open WebUI response (%s)",
                type(e).__name__,
            )

    if not accumulated.strip():
        log.error("No assistant text was available for Telegram (chat %s)", chat_id)
        await placeholder.edit_text("⚠️ Open WebUI returned no readable response text.")
        chunks = []
    else:
        chunks = chunk_message(accumulated)
        try:
            await placeholder.edit_text(chunks[0])
        except Exception as e:
            log.warning(
                "Could not replace Telegram response placeholder (%s)",
                type(e).__name__,
            )
            replacement = await update.message.reply_text(chunks[0])
            remember(replacement)

    for extra in chunks[1:]:
        continuation = await update.message.reply_text(extra)
        remember(continuation)

    chat_url = f"{OPENWEBUI_BASE_URL}/c/{chat_id}"
    backlink_msg = await update.message.reply_text(
        f"🔗 {chat_url}", disable_web_page_preview=True,
    )
    remember(backlink_msg)
    return backlink_msg.message_id


def telegram_error_message(error: Exception, operation: str) -> str:
    if isinstance(error, httpx.HTTPStatusError):
        return (
            f"❌ Open WebUI returned HTTP {error.response.status_code} while "
            f"{operation}. Check Open WebUI availability and API permissions."
        )
    if isinstance(error, (httpx.TimeoutException, TimeoutError)):
        return f"❌ Open WebUI timed out while {operation}. Please try again."
    if isinstance(error, httpx.RequestError):
        return f"❌ Could not connect to Open WebUI while {operation}. Please try again."
    if isinstance(error, RuntimeError):
        return f"❌ {error}"
    return f"❌ {operation.capitalize()} failed ({type(error).__name__}). Check bridge logs."


async def _process_text_turn(
    update: Update,
    user: Any,
    text: str,
    target_chat_id: Optional[str],
    model: ResolvedModel,
) -> tuple[str, Optional[int]]:
    async def execute_turn(chat_id: str) -> tuple[str, Optional[int]]:
        chat_id, assistant_message_id, user_message = await _prepare_text_turn(
            chat_id, user, text, model
        )
        stream = await owui.complete(
            chat_id, model.name, text,
            assistant_message_id=assistant_message_id,
            user_message=user_message,
            stream=True,
        )
        last_tg_msg_id = await _stream_reply_to_telegram(
            update, chat_id, assistant_message_id, stream
        )
        return chat_id, last_tg_msg_id

    async def execute_new_turn() -> tuple[str, Optional[int]]:
        chat_id, assistant_message_id, user_message = await owui.new_chat(
            model.name, text
        )
        sessions.update(user.id, chat_id=chat_id)
        async with _openwebui_chat_lock(chat_id):
            stream = await owui.complete(
                chat_id, model.name, text,
                assistant_message_id=assistant_message_id,
                user_message=user_message,
                stream=True,
            )
            last_tg_msg_id = await _stream_reply_to_telegram(
                update, chat_id, assistant_message_id, stream
            )
        return chat_id, last_tg_msg_id

    if target_chat_id:
        async with _openwebui_chat_lock(target_chat_id):
            return await execute_turn(target_chat_id)
    return await execute_new_turn()


async def _prepare_text_turn(
    chat_id: str,
    user: Any,
    text: str,
    model: ResolvedModel,
) -> tuple[str, str, dict[str, Any]]:
    sessions.update(user.id, chat_id=chat_id)
    parent_message_id = await owui.get_current_message_id(chat_id)
    if not parent_message_id:
        raise RuntimeError(
            f"Open WebUI chat {chat_id} has no active message to continue"
        )
    assistant_message_id = str(uuid.uuid4())
    user_message = {
        "id": str(uuid.uuid4()),
        "parentId": parent_message_id,
        "childrenIds": [assistant_message_id],
        "role": "user",
        "content": text,
        "models": [model.name],
        "timestamp": int(time.time()),
    }
    return chat_id, assistant_message_id, user_message


@authorized
async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.effective_user
    text = update.message.text or ""
    if not text:
        return

    target_chat_id = _resolved_target_chat_id.get()
    if target_chat_id is _unresolved_target:
        target_chat_id = _resolve_target_chat_id(update, user.id)

    await context.bot.send_chat_action(
        chat_id=update.effective_chat.id, action=ChatAction.TYPING
    )

    try:
        model = current_model()
        chat_id, last_tg_msg_id = await _process_text_turn(
            update, user, text, target_chat_id, model
        )
    except httpx.HTTPStatusError as e:
        log.error("Open WebUI request failed with HTTP %s", e.response.status_code)
        await update.message.reply_text(
            telegram_error_message(e, "processing your message")
        )
        return
    except Exception as e:
        log.error("Message handling failed (%s)", type(e).__name__)
        await update.message.reply_text(
            telegram_error_message(e, "processing your message")
        )
        return
    # Stamp this as the user's "last outbound" so a future plain (non-reply)
    # message within LAST_OUTBOUND_TTL_SECONDS continues this chat.
    if last_tg_msg_id:
        sessions.remember_last_outbound_for(
            user.id, update.effective_chat.id, last_tg_msg_id, chat_id,
        )


@authorized
async def on_photo(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Download the largest photo, upload to OWUI, attach to a new chat."""
    user = update.effective_user
    caption = update.message.caption or "What's in this image?"

    await context.bot.send_chat_action(
        chat_id=update.effective_chat.id, action=ChatAction.TYPING
    )

    try:
        model = current_model()
        photo = update.message.photo[-1]
        tg_file = await context.bot.get_file(photo.file_id)
        file_bytes = bytes(await tg_file.download_as_bytearray())
        file_id = await owui.upload_file(file_bytes, f"tg-{photo.file_unique_id}.jpg")
        log.info("Uploaded photo, OWUI file_id=%s (%d bytes)", file_id, len(file_bytes))

        chat_id, assistant_message_id, user_message = await owui.new_chat(
            model.name, caption, file_ids=[file_id],
        )
        sessions.update(user.id, chat_id=chat_id)

        async with _openwebui_chat_lock(chat_id):
            stream = await owui.complete(
                chat_id, model.name, caption,
                file_ids=[file_id],
                assistant_message_id=assistant_message_id,
                user_message=user_message,
                stream=True,
            )
            last_tg_msg_id = await _stream_reply_to_telegram(
                update, chat_id, assistant_message_id, stream
            )
        if last_tg_msg_id:
            sessions.remember_last_outbound_for(
                user.id, update.effective_chat.id, last_tg_msg_id, chat_id,
            )
    except Exception as e:
        log.error("Photo handling failed (%s)", type(e).__name__)
        await update.message.reply_text(
            telegram_error_message(e, "processing your photo")
        )


# ---------------------------------------------------------------------------
# Lifecycle hooks & entry point
# ---------------------------------------------------------------------------
_model_retry_task: Optional[asyncio.Task[Any]] = None


async def post_init(app: Application) -> None:
    """
    Resolve the model before the bot starts processing messages.

    If the configured agent is unavailable, the bot remains unhealthy rather
    than silently selecting a different model.
    """
    global _model_retry_task
    log.info("Resolving DEFAULT_MODEL…")
    try:
        resolved = await resolve_model()
        set_current_model(resolved)
        log.info("✓ Model resolved: %s", resolved)
    except httpx.HTTPStatusError as e:
        log.error(
            "Model resolution failed: upstream HTTP %s",
            e.response.status_code,
        )
        log.error("The bot will remain unhealthy and retry DEFAULT_MODEL validation.")
        _model_retry_task = app.create_task(_retry_model_resolution())
    except Exception as e:
        log.error("Model resolution failed: %s (%s)", str(e), type(e).__name__)
        log.error("The bot will remain unhealthy and retry DEFAULT_MODEL validation.")
        _model_retry_task = app.create_task(_retry_model_resolution())


async def _retry_model_resolution() -> None:
    global _current_model
    delay = MODEL_RETRY_INITIAL_DELAY
    while True:
        await asyncio.sleep(delay)
        with _current_model_lock:
            if _current_model is not None:
                return

        try:
            resolved = await resolve_model()
        except httpx.HTTPStatusError as e:
            log.warning(
                "Configured model validation retry failed with upstream HTTP %s; "
                "retrying in %s seconds.",
                e.response.status_code,
                int(delay),
            )
            delay = min(delay * 2, MODEL_RETRY_MAX_DELAY)
            continue
        except Exception as e:
            log.warning(
                "Configured model validation retry failed: %s (%s); retrying in %s seconds.",
                str(e),
                type(e).__name__,
                int(delay),
            )
            delay = min(delay * 2, MODEL_RETRY_MAX_DELAY)
            continue

        with _current_model_lock:
            if _current_model is None:
                _current_model = resolved
        log.info("✓ Model resolved after retry: %s", current_model())
        return


async def post_shutdown(app: Application) -> None:
    global _model_retry_task
    task = _model_retry_task
    _model_retry_task = None
    if task is not None and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    await owui.aclose()


def main() -> None:
    if not TELEGRAM_BOT_TOKEN:
        raise SystemExit("TELEGRAM_BOT_TOKEN is required")
    if not OPENWEBUI_API_KEY:
        raise SystemExit("OPENWEBUI_API_KEY is required")
    if not DEFAULT_MODEL:
        raise SystemExit("DEFAULT_MODEL is required")
    if not ALLOWED_USER_IDS:
        raise SystemExit(
            "ALLOWED_USER_IDS is required because the configured Open WebUI model can execute tools"
        )

    log.info("Starting Telegram → Open WebUI bridge (v1.2.4)")
    log.info("Open WebUI:    %s", OPENWEBUI_BASE_URL)
    log.info("Sessions file: %s", SESSIONS_FILE)
    
    log.info(
        "Allowed users: %s",
        sorted(ALLOWED_USER_IDS),
    )

    start_http_server()

    app = (
        Application.builder()
        .token(TELEGRAM_BOT_TOKEN)
        .concurrent_updates(TelegramChatUpdateProcessor(4))
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("newchat", cmd_newchat))
    app.add_handler(CommandHandler("id", cmd_id))
    app.add_handler(CommandHandler("model", cmd_model))
    app.add_handler(CommandHandler("system", cmd_system))
    app.add_handler(MessageHandler(filters.PHOTO, on_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_message))

    if WEBHOOK_URL:
        log.info("Mode: webhook (%s)", WEBHOOK_URL)
        app.run_webhook(
            listen=WEBHOOK_LISTEN,
            port=WEBHOOK_PORT,
            url_path=TELEGRAM_BOT_TOKEN,
            webhook_url=f"{WEBHOOK_URL}/{TELEGRAM_BOT_TOKEN}",
            allowed_updates=Update.ALL_TYPES,
        )
    else:
        log.info("Mode: polling (set WEBHOOK_URL to switch)")
        app.run_polling(
            allowed_updates=Update.ALL_TYPES,
            # Drop any pending updates AND force Telegram to release the
            # previous bot's polling session. Without this, fast restarts
            # trigger a 409 Conflict that can persist for several minutes.
            drop_pending_updates=True,
        )


if __name__ == "__main__":
    main()
