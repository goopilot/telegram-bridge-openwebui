import asyncio
import importlib.util
import json
import os
import sys
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import httpx


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_bridge_for_tests():
    module_name = f"_telegram_bot_tests_{uuid.uuid4().hex}"
    test_environment = {
        "TELEGRAM_BOT_TOKEN": "test-telegram-token",
        "OPENWEBUI_API_KEY": "test-openwebui-key",
        "OPENWEBUI_BASE_URL": "http://open-webui.test",
        "DEFAULT_MODEL": "",
        "ALLOWED_USER_IDS": "12345",
        "SESSIONS_FILE": str(
            Path(tempfile.gettempdir())
            / f"telegram-bridge-test-{uuid.uuid4().hex}.json"
        ),
    }
    spec = importlib.util.spec_from_file_location(
        module_name, PROJECT_ROOT / "telegram_bot.py"
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("Could not load telegram_bot.py for tests.")
    module = importlib.util.module_from_spec(spec)
    with patch.dict(os.environ, test_environment):
        sys.modules[module_name] = module
        try:
            spec.loader.exec_module(module)
        finally:
            sys.modules.pop(module_name, None)
    return module


bridge = load_bridge_for_tests()


class TestModuleIsolationTests(unittest.TestCase):
    def test_loading_bridge_preserves_process_environment_and_import_path(self):
        original_path = tuple(sys.path)
        with patch.dict(os.environ, {"TELEGRAM_BRIDGE_TEST_SENTINEL": "preserved"}):
            load_bridge_for_tests()
            self.assertEqual(
                os.environ.get("TELEGRAM_BRIDGE_TEST_SENTINEL"), "preserved"
            )
        self.assertEqual(tuple(sys.path), original_path)


class ModelRequestOptionsTests(unittest.TestCase):
    def test_reads_only_configured_tool_and_feature_values(self):
        options = bridge.model_request_options(
            {
                "meta": {
                    "toolIds": ["weather", "", None],
                    "defaultFeatureIds": ["web_search"],
                    "defaultFilterIds": [],
                    "machineId": "machine-1",
                }
            }
        )

        self.assertEqual(
            options,
            {
                "tool_ids": ["weather"],
                "features": {"web_search": True},
                "machine_id": "machine-1",
            },
        )
        self.assertEqual(bridge.model_request_options({"meta": {}}), {})


class ChatHistoryTests(unittest.TestCase):
    def test_keeps_tool_exchange_on_active_branch(self):
        history = {
            "messages": {
                "user-1": {
                    "id": "user-1",
                    "parentId": None,
                    "role": "user",
                    "content": "Search",
                },
                "assistant-1": {
                    "id": "assistant-1",
                    "parentId": "user-1",
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{"id": "call-1"}],
                },
                "tool-1": {
                    "id": "tool-1",
                    "parentId": "assistant-1",
                    "role": "tool",
                    "tool_call_id": "call-1",
                    "content": "Found",
                },
                "user-2": {
                    "id": "user-2",
                    "parentId": "tool-1",
                    "role": "user",
                    "content": "Summarize",
                },
                "other": {
                    "id": "other",
                    "parentId": None,
                    "role": "user",
                    "content": "Unrelated branch",
                },
            }
        }

        branch = bridge.chat_branch_messages(history, "user-2")

        self.assertEqual(
            [message["role"] for message in branch],
            ["user", "assistant", "tool", "user"],
        )
        self.assertEqual(branch[1]["tool_calls"], [{"id": "call-1"}])
        self.assertEqual(branch[2]["tool_call_id"], "call-1")


class RoutingTests(unittest.TestCase):
    def test_outbound_routes_are_scoped_to_telegram_chat_and_message(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bridge.SessionStore(str(Path(directory) / "sessions.json"))
            store.remember_outbound(100, 25, "owui-chat")

            self.assertEqual(store.lookup_outbound(100, 25), "owui-chat")
            self.assertIsNone(store.lookup_outbound(200, 25))

    def test_legacy_outbound_routes_without_recipient_are_ignored(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sessions.json"
            path.write_text(json.dumps({"outbound": {"25": "legacy-chat"}}))
            store = bridge.SessionStore(str(path))

            self.assertIsNone(store.lookup_outbound(100, 25))

    def test_last_outbound_routes_are_scoped_to_telegram_chat(self):
        with tempfile.TemporaryDirectory() as directory:
            store = bridge.SessionStore(str(Path(directory) / "sessions.json"))
            store.remember_last_outbound_for(7, 100, 25, "owui-chat")

            self.assertEqual(
                store.get_last_outbound_for(7, 100, 60)["owui_chat_id"],
                "owui-chat",
            )
            self.assertIsNone(store.get_last_outbound_for(7, 200, 60))

    def test_last_outbound_map_survives_store_reload(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sessions.json"
            store = bridge.SessionStore(str(path))
            store.remember_last_outbound_for(7, 100, 25, "owui-chat")

            reopened = bridge.SessionStore(str(path))

            self.assertEqual(
                reopened.get_last_outbound_for(7, 100, 60)["owui_chat_id"],
                "owui-chat",
            )


class UpdateConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def update(chat_id):
        return type(
            "UpdateStub",
            (),
            {"effective_chat": type("ChatStub", (), {"id": chat_id})()},
        )()

    def test_unmapped_explicit_reply_does_not_use_recency_fallback(self):
        update = type(
            "UpdateStub",
            (),
            {
                "effective_chat": type("ChatStub", (), {"id": 100})(),
                "message": type(
                    "MessageStub",
                    (),
                    {
                        "reply_to_message": type(
                            "ReplyStub", (), {"message_id": 25}
                        )()
                    },
                )(),
            },
        )()
        with (
            patch.object(bridge.sessions, "lookup_outbound", return_value=None),
            patch.object(bridge.sessions, "get_last_outbound_for") as last_outbound,
        ):
            self.assertIsNone(bridge._resolve_target_chat_id(update, 7))
        last_outbound.assert_not_called()

    async def test_same_chat_waiters_do_not_consume_global_slots(self):
        processor = bridge.TelegramChatUpdateProcessor(2)
        first_started = asyncio.Event()
        first_finished = asyncio.Event()
        release_first = asyncio.Event()
        same_chat_started = asyncio.Event()
        other_chat_started = asyncio.Event()

        async def first_turn():
            first_started.set()
            try:
                await release_first.wait()
            finally:
                first_finished.set()

        async def same_chat_turn():
            self.assertTrue(first_finished.is_set())
            same_chat_started.set()

        async def other_chat_turn():
            other_chat_started.set()

        first = asyncio.create_task(
            processor.process_update(self.update(1), first_turn())
        )
        await asyncio.wait_for(first_started.wait(), timeout=1)
        same_chat = asyncio.create_task(
            processor.process_update(self.update(1), same_chat_turn())
        )
        await asyncio.sleep(0)
        other_chat = asyncio.create_task(
            processor.process_update(self.update(2), other_chat_turn())
        )
        try:
            await asyncio.wait_for(other_chat_started.wait(), timeout=1)
            self.assertFalse(same_chat_started.is_set())
        finally:
            release_first.set()
            await asyncio.gather(first, same_chat, other_chat)

        self.assertTrue(same_chat_started.is_set())

    async def test_same_openwebui_chat_waiters_do_not_consume_global_slots(self):
        bridge._openwebui_chat_locks.clear()
        processor = bridge.TelegramChatUpdateProcessor(2)
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        unrelated_started = asyncio.Event()
        first_user = type("UserStub", (), {"id": 11})()
        second_user = type("UserStub", (), {"id": 22})()
        unrelated_user = type("UserStub", (), {"id": 33})()

        def update(chat_id, user):
            return type(
                "UpdateStub",
                (),
                {
                    "effective_chat": type("ChatStub", (), {"id": chat_id})(),
                    "effective_user": user,
                    "message": type(
                        "MessageStub", (), {"reply_to_message": None}
                    )(),
                },
            )()

        async def first_turn():
            first_started.set()
            await release_first.wait()

        async def unrelated_turn():
            unrelated_started.set()

        async def same_chat_turn():
            return None

        def last_outbound(user_id, telegram_chat_id, ttl):
            if user_id in (11, 22):
                return {"owui_chat_id": "shared-chat"}
            return None

        with patch.object(
            bridge.sessions, "get_last_outbound_for", side_effect=last_outbound
        ):
            first = asyncio.create_task(
                processor.process_update(update(101, first_user), first_turn())
            )
            await asyncio.wait_for(first_started.wait(), timeout=1)
            same_openwebui = asyncio.create_task(
                processor.process_update(
                    update(202, second_user),
                    same_chat_turn(),
                )
            )
            await asyncio.sleep(0)
            unrelated = asyncio.create_task(
                processor.process_update(
                    update(303, unrelated_user), unrelated_turn()
                )
            )
            try:
                await asyncio.wait_for(unrelated_started.wait(), timeout=1)
            finally:
                release_first.set()
                await asyncio.gather(first, same_openwebui, unrelated)

    async def test_newchat_waits_for_in_flight_turn_in_same_telegram_chat(self):
        processor = bridge.TelegramChatUpdateProcessor(2)
        turn_started = asyncio.Event()
        release_turn = asyncio.Event()
        user = type("UserStub", (), {"id": 12345})()

        class MessageStub:
            async def reply_text(self, text):
                return None

        update = type(
            "UpdateStub",
            (),
            {
                "effective_chat": type("ChatStub", (), {"id": 100})(),
                "effective_user": user,
                "message": MessageStub(),
            },
        )()
        bridge.sessions.update(user.id, chat_id="before")

        async def in_flight_turn():
            turn_started.set()
            await release_turn.wait()
            bridge.sessions.remember_last_outbound_for(
                user.id, 100, 25, "stale-turn"
            )

        async def reset_chat():
            await bridge.cmd_newchat(update, object())

        first = asyncio.create_task(processor.process_update(update, in_flight_turn()))
        await asyncio.wait_for(turn_started.wait(), timeout=1)
        reset = asyncio.create_task(processor.process_update(update, reset_chat()))
        await asyncio.sleep(0)
        self.assertEqual(bridge.sessions.get(user.id).chat_id, "before")

        release_turn.set()
        await asyncio.gather(first, reset)

        self.assertIsNone(bridge.sessions.get_last_outbound_for(user.id, 100, 60))

    async def test_same_openwebui_chat_turns_are_serialized_across_telegram_chats(self):
        first_streaming = asyncio.Event()
        release_first = asyncio.Event()
        parent_calls = []
        model = bridge.ResolvedModel("configured-model", "test")

        async def get_parent(chat_id):
            parent_calls.append(chat_id)
            return f"parent-{len(parent_calls)}"

        async def render(update, chat_id, assistant_message_id, stream):
            if update.turn == "first":
                first_streaming.set()
                await release_first.wait()
            return 500 if update.turn == "first" else 600

        first_update = type("UpdateStub", (), {"turn": "first"})()
        second_update = type("UpdateStub", (), {"turn": "second"})()
        first_user = type("UserStub", (), {"id": 10})()
        second_user = type("UserStub", (), {"id": 20})()

        with (
            patch.object(bridge.sessions, "update"),
            patch.object(
                bridge.owui, "get_current_message_id", new_callable=AsyncMock,
                side_effect=get_parent,
            ),
            patch.object(
                bridge.owui, "complete", new_callable=AsyncMock, return_value=object()
            ) as complete,
            patch.object(
                bridge, "_stream_reply_to_telegram", side_effect=render
            ),
        ):
            first = asyncio.create_task(
                bridge._process_text_turn(
                    first_update, first_user, "one", "shared-chat", model
                )
            )
            await asyncio.wait_for(first_streaming.wait(), timeout=1)
            second = asyncio.create_task(
                bridge._process_text_turn(
                    second_update, second_user, "two", "shared-chat", model
                )
            )
            await asyncio.sleep(0)
            self.assertEqual(parent_calls, ["shared-chat"])

            release_first.set()
            results = await asyncio.gather(first, second)

        self.assertEqual(parent_calls, ["shared-chat", "shared-chat"])
        self.assertEqual([result[1] for result in results], [500, 600])
        self.assertEqual(
            [
                call.kwargs["user_message"]["parentId"]
                for call in complete.await_args_list
            ],
            ["parent-1", "parent-2"],
        )


class AuthorizationTests(unittest.IsolatedAsyncioTestCase):
    async def test_empty_allowlist_denies_access_and_blocks_startup(self):
        called = False

        async def handler(update, context):
            nonlocal called
            called = True

        wrapped = bridge.authorized(handler)
        update = type(
            "UpdateStub",
            (),
            {"effective_user": type("UserStub", (), {"id": 12345})()},
        )()
        with patch.object(bridge, "ALLOWED_USER_IDS", set()):
            await wrapped(update, object())
            self.assertFalse(called)
            with (
                patch.object(bridge, "DEFAULT_MODEL", "configured-model"),
                self.assertRaisesRegex(SystemExit, "ALLOWED_USER_IDS is required"),
            ):
                bridge.main()


class OpenWebUIRequestTests(unittest.IsolatedAsyncioTestCase):
    def test_pending_tool_approval_is_detected(self):
        self.assertTrue(
            bridge._pending_tool_approval(
                {"done": True, "status": "awaiting_approval"}
            )
        )
        self.assertTrue(
            bridge._pending_tool_approval(
                {"done": True, "content": "A tool call is pending approval"}
            )
        )
        self.assertFalse(
            bridge._pending_tool_approval(
                {"done": True, "content": "Completed"}
            )
        )

    async def test_post_init_schedules_retry_after_initial_validation_failure(self):
        app = Mock()
        with patch.object(
            bridge,
            "resolve_model",
            new_callable=AsyncMock,
            side_effect=RuntimeError("temporary outage"),
        ):
            await bridge.post_init(app)

        app.create_task.assert_called_once()
        app.create_task.call_args.args[0].close()

    async def test_environment_model_is_used_when_configured(self):
        with (
            patch.object(
                bridge.owui,
                "ensure_supported_version",
                new_callable=AsyncMock,
            ),
            patch.object(
                bridge.owui,
                "list_models",
                new_callable=AsyncMock,
                return_value=[{"id": "configured-model"}],
            ),
            patch.object(bridge, "DEFAULT_MODEL", "configured-model"),
        ):
            model = await bridge.resolve_model()

        self.assertEqual(model.name, "configured-model")
        self.assertEqual(model.source, "env DEFAULT_MODEL")

    async def test_rejects_openwebui_older_than_saved_chat_api_minimum(self):
        def handler(request):
            if request.url.path == "/api/version":
                return httpx.Response(200, json={"version": "0.4.0"})
            return httpx.Response(404)

        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        await client.aclose()
        client._client = httpx.AsyncClient(
            base_url="http://open-webui.test",
            transport=httpx.MockTransport(handler),
        )
        try:
            with self.assertRaisesRegex(RuntimeError, "0.13.5 or newer is required"):
                await client.ensure_supported_version()
        finally:
            await client.aclose()

    async def test_default_model_is_required(self):
        with (
            patch.object(bridge, "DEFAULT_MODEL", ""),
            patch.object(
                bridge.owui, "list_models", new_callable=AsyncMock
            ) as list_models,
        ):
            with self.assertRaisesRegex(RuntimeError, "DEFAULT_MODEL is required"):
                await bridge.resolve_model()

        list_models.assert_not_awaited()

    async def test_completion_uses_saved_chat_and_model_tool_configuration(self):
        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        await client.aclose()
        history = {
            "params": {"tool_approval_mode": "ask"},
            "history": {
                "messages": {
                    "user-1": {
                        "id": "user-1",
                        "parentId": None,
                        "role": "user",
                        "content": "Search",
                    },
                    "assistant-1": {
                        "id": "assistant-1",
                        "parentId": "user-1",
                        "role": "assistant",
                        "content": "",
                        "tool_calls": [{"id": "call-1"}],
                    },
                    "tool-1": {
                        "id": "tool-1",
                        "parentId": "assistant-1",
                        "role": "tool",
                        "tool_call_id": "call-1",
                        "content": "Found",
                    },
                }
            }
        }
        captured_payload = {}

        def capture_payload(payload, chat_id, assistant_message_id):
            captured_payload.update(payload)
            return payload

        try:
            with (
                patch.object(
                    client,
                    "get_model_record",
                    new_callable=AsyncMock,
                    return_value={
                        "meta": {
                            "toolIds": ["web-search"],
                            "defaultFeatureIds": ["web_search"],
                            "defaultFilterIds": ["filter-1"],
                            "machineId": "machine-1",
                        }
                    },
                ),
                patch.object(
                    client,
                    "get_chat",
                    new_callable=AsyncMock,
                    return_value=history,
                ),
                patch.object(
                    client,
                    "_stream_saved_completion",
                    new=capture_payload,
                ),
            ):
                await client.complete(
                    "chat-1",
                    "configured-model",
                    "Summarize",
                    assistant_message_id="assistant-2",
                    user_message={
                        "id": "user-2",
                        "parentId": "tool-1",
                        "role": "user",
                        "content": "Summarize",
                    },
                    stream=True,
                )
        finally:
            await client.aclose()

        self.assertEqual(captured_payload["chat_id"], "chat-1")
        self.assertEqual(captured_payload["id"], "assistant-2")
        self.assertEqual(captured_payload["user_message"]["id"], "user-2")
        self.assertTrue(captured_payload["session_id"])
        self.assertTrue(captured_payload["stream"])
        self.assertEqual(captured_payload["tool_ids"], ["web-search"])
        self.assertEqual(captured_payload["features"], {"web_search": True})
        self.assertEqual(captured_payload["filter_ids"], ["filter-1"])
        self.assertEqual(captured_payload["machine_id"], "machine-1")
        self.assertEqual(captured_payload["params"], {"tool_approval_mode": "ask"})
        self.assertNotIn("tools", captured_payload)
        self.assertEqual(
            [message["role"] for message in captured_payload["messages"]],
            ["user", "assistant", "tool", "user"],
        )

    async def test_completion_inherits_account_approval_when_chat_has_no_override(self):
        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        history = {"params": {}, "history": {"messages": {}}}
        captured_payload = {}

        def capture_payload(payload, chat_id, assistant_message_id):
            captured_payload.update(payload)
            return payload

        try:
            with (
                patch.object(
                    client,
                    "get_model_record",
                    new_callable=AsyncMock,
                    return_value=None,
                ),
                patch.object(
                    client,
                    "get_chat",
                    new_callable=AsyncMock,
                    return_value=history,
                ),
                patch.object(
                    client,
                    "get_account_tool_approval_mode",
                    new_callable=AsyncMock,
                    return_value="full",
                ),
                patch.object(
                    client,
                    "_stream_saved_completion",
                    new=capture_payload,
                ),
            ):
                await client.complete(
                    "chat-1",
                    "configured-model",
                    "Run",
                    assistant_message_id="assistant-2",
                    user_message={"id": "user-2", "parentId": None},
                    stream=True,
                )
        finally:
            await client.aclose()

        self.assertEqual(
            captured_payload["params"],
            {"tool_approval_mode": "full"},
        )

    async def test_completion_explicit_saved_null_machine_overrides_model_default(self):
        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        history = {
            "machine_id": None,
            "params": {"tool_approval_mode": "ask"},
            "history": {"messages": {}},
        }
        captured_payload = {}

        def capture_payload(payload, chat_id, assistant_message_id):
            captured_payload.update(payload)
            return payload

        try:
            with (
                patch.object(
                    client,
                    "get_model_record",
                    new_callable=AsyncMock,
                    return_value={"meta": {"machineId": "model-machine"}},
                ),
                patch.object(
                    client,
                    "get_chat",
                    new_callable=AsyncMock,
                    return_value=history,
                ),
                patch.object(
                    client,
                    "_stream_saved_completion",
                    new=capture_payload,
                ),
            ):
                await client.complete(
                    "chat-1",
                    "configured-model",
                    "Run",
                    assistant_message_id="assistant-2",
                    user_message={"id": "user-2", "parentId": None},
                    stream=True,
                )
        finally:
            await client.aclose()

        self.assertNotIn("machine_id", captured_payload)

    async def test_completion_prefers_saved_chat_machine_over_model_default(self):
        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        history = {
            "machine_id": "chat-machine",
            "params": {},
            "history": {"messages": {}},
        }
        captured_payload = {}

        def capture_payload(payload, chat_id, assistant_message_id):
            captured_payload.update(payload)
            return payload

        try:
            with (
                patch.object(
                    client,
                    "get_model_record",
                    new_callable=AsyncMock,
                    return_value={"meta": {"machineId": "model-machine"}},
                ),
                patch.object(
                    client,
                    "get_chat",
                    new_callable=AsyncMock,
                    return_value=history,
                ),
                patch.object(
                    client,
                    "get_account_tool_approval_mode",
                    new_callable=AsyncMock,
                    return_value="ask",
                ),
                patch.object(
                    client,
                    "_stream_saved_completion",
                    new=capture_payload,
                ),
            ):
                await client.complete(
                    "chat-1",
                    "configured-model",
                    "Run",
                    assistant_message_id="assistant-2",
                    user_message={"id": "user-2", "parentId": None},
                    stream=True,
                )
        finally:
            await client.aclose()

        self.assertEqual(captured_payload["machine_id"], "chat-machine")

    async def test_polls_task_and_reads_the_exact_saved_assistant_message(self):
        state = {"task": 0, "chat": 0}
        submitted_payload = {}

        def handler(request):
            if request.method == "POST" and request.url.path == "/api/chat/completions":
                submitted_payload.update(json.loads(request.content))
                return httpx.Response(
                    200,
                    json={
                        "status": True,
                        "chat_id": "chat-1",
                        "task_ids": ["completion-task"],
                    },
                )

            if request.url.path == "/api/tasks/chat/chat-1":
                state["task"] += 1
                task_ids = (
                    ["completion-task", "unrelated-task"]
                    if state["task"] == 1
                    else ["unrelated-task"]
                )
                return httpx.Response(200, json={"task_ids": task_ids})

            if request.url.path == "/api/v1/chats/chat-1":
                state["chat"] += 1
                message = {
                    "id": "assistant-1",
                    "role": "assistant",
                    "content": "Hel" if state["chat"] == 1 else "Hello",
                    "done": True,
                }
                return httpx.Response(
                    200,
                    json={"chat": {"history": {"messages": {"assistant-1": message}}}},
                )

            return httpx.Response(404)

        client = bridge.OpenWebUI("http://open-webui.test", "test-key")
        await client.aclose()
        client._client = httpx.AsyncClient(
            base_url="http://open-webui.test",
            transport=httpx.MockTransport(handler),
        )
        previous_interval = bridge.CHAT_TASK_POLL_INTERVAL
        previous_timeout = bridge.CHAT_TASK_TIMEOUT
        bridge.CHAT_TASK_POLL_INTERVAL = 0
        bridge.CHAT_TASK_TIMEOUT = 0.2
        payload = {
            "model": "configured-model",
            "messages": [{"role": "user", "content": "hi"}],
            "chat_id": "chat-1",
            "id": "assistant-1",
            "user_message": {"id": "user-1"},
            "stream": True,
            "session_id": "session-1",
            "tool_ids": ["weather"],
        }

        try:
            chunks = [
                chunk
                async for chunk in client._stream_saved_completion(
                    payload, "chat-1", "assistant-1"
                )
            ]
        finally:
            bridge.CHAT_TASK_POLL_INTERVAL = previous_interval
            bridge.CHAT_TASK_TIMEOUT = previous_timeout
            await client.aclose()

        self.assertEqual(chunks, ["Hel", "Hello"])
        self.assertTrue(submitted_payload["stream"])
        self.assertEqual(submitted_payload["id"], "assistant-1")
        self.assertEqual(submitted_payload["tool_ids"], ["weather"])
        self.assertEqual(state, {"task": 2, "chat": 2})

    async def test_renderer_replaces_preview_with_final_snapshot(self):
        class FakeTelegramMessage:
            def __init__(self):
                self.edits = []
                self.replies = []
                self.message_id = len(messages) + 1

            async def edit_text(self, text, **kwargs):
                self.edits.append(text)

            async def reply_text(self, text, **kwargs):
                self.replies.append(text)
                message = FakeTelegramMessage()
                messages.append(message)
                return message

        class FakeStream:
            def __init__(self, values):
                self.values = iter(values)

            def __aiter__(self):
                return self

            async def __anext__(self):
                try:
                    return next(self.values)
                except StopIteration:
                    raise StopAsyncIteration

        messages = []
        incoming = FakeTelegramMessage()
        messages.append(incoming)
        update = type(
            "UpdateStub",
            (),
            {
                "message": incoming,
                "effective_chat": type("ChatStub", (), {"id": 100})(),
            },
        )()
        final_snapshot = "R" * 3600
        previous_throttle = bridge.STREAM_THROTTLE
        bridge.STREAM_THROTTLE = 0
        try:
            await bridge._stream_reply_to_telegram(
                update,
                "chat-1",
                "assistant-1",
                FakeStream(["draft", final_snapshot]),
            )
        finally:
            bridge.STREAM_THROTTLE = previous_throttle

        expected_chunks = bridge.chunk_message(final_snapshot)
        placeholder = messages[1]
        self.assertEqual(placeholder.edits[-1], expected_chunks[0])
        self.assertNotIn("draft", placeholder.edits[-1])
        self.assertIn(expected_chunks[1], incoming.replies)

    async def test_renderer_maps_placeholder_continuations_and_backlink(self):
        class FakeTelegramMessage:
            def __init__(self, fail_edits=False):
                self.edits = []
                self.replies = []
                self.message_id = len(messages) + 1
                self.fail_edits = fail_edits

            async def edit_text(self, text, **kwargs):
                self.edits.append(text)
                if self.fail_edits:
                    raise RuntimeError("edit failed")

            async def reply_text(self, text, **kwargs):
                self.replies.append(text)
                message = FakeTelegramMessage()
                messages.append(message)
                return message

        class FakeStream:
            def __init__(self):
                self.values = iter(["answer"])

            def __aiter__(self):
                return self

            async def __anext__(self):
                try:
                    return next(self.values)
                except StopIteration:
                    raise StopAsyncIteration

        messages = []
        incoming = FakeTelegramMessage()
        messages.append(incoming)
        update = type(
            "UpdateStub",
            (),
            {
                "message": incoming,
                "effective_chat": type("ChatStub", (), {"id": 100})(),
            },
        )()
        async def reply_text(text, **kwargs):
            message = FakeTelegramMessage(fail_edits=len(messages) == 1)
            messages.append(message)
            return message

        incoming.reply_text = reply_text
        previous_throttle = bridge.STREAM_THROTTLE
        bridge.STREAM_THROTTLE = 3600
        try:
            with patch.object(bridge.sessions, "remember_outbound") as remember:
                await bridge._stream_reply_to_telegram(
                    update, "chat-1", "assistant-1", FakeStream()
                )
        finally:
            bridge.STREAM_THROTTLE = previous_throttle

        self.assertEqual(
            [call.args for call in remember.call_args_list],
            [
                (100, messages[1].message_id, "chat-1"),
                (100, messages[2].message_id, "chat-1"),
                (100, messages[3].message_id, "chat-1"),
            ],
        )

    async def test_model_resolution_retries_until_configured_model_is_available(self):
        previous_model = bridge._current_model
        bridge._current_model = None
        resolved = bridge.ResolvedModel("configured-model", "env DEFAULT_MODEL")
        with (
            patch.object(
                bridge,
                "MODEL_RETRY_INITIAL_DELAY",
                5,
            ),
            patch.object(
                bridge,
                "MODEL_RETRY_MAX_DELAY",
                60,
            ),
            patch.object(
                bridge.asyncio,
                "sleep",
                new_callable=AsyncMock,
            ) as sleep,
            patch.object(
                bridge,
                "resolve_model",
                new_callable=AsyncMock,
                side_effect=[RuntimeError("temporary outage"), resolved],
            ) as resolve_model,
        ):
            try:
                await bridge._retry_model_resolution()
                self.assertIs(bridge.current_model(), resolved)
                self.assertEqual(resolve_model.await_count, 2)
                self.assertEqual(
                    [call.args[0] for call in sleep.await_args_list],
                    [5, 10],
                )
                self.assertTrue(
                    all(not call.args for call in resolve_model.await_args_list)
                )
            finally:
                bridge._current_model = previous_model

    async def test_api_error_message_does_not_include_response_body(self):
        request = httpx.Request("GET", "http://open-webui.test/api/chat/completions")
        response = httpx.Response(401, request=request, text="sensitive-response")
        error = httpx.HTTPStatusError("failed", request=request, response=response)

        message = bridge.telegram_error_message(error, "processing your message")

        self.assertIn("401", message)
        self.assertNotIn("sensitive-response", message)


if __name__ == "__main__":
    unittest.main()
