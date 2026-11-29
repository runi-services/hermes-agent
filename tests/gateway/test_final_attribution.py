"""Final send metadata at the adapter boundary, including exact wire parity."""

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.run_turn_runner import TurnRunner
from gateway.session import SessionSource
from gateway.stream_consumer import GatewayStreamConsumer, StreamConsumerConfig
from gateway.turn_context import TurnContext
from plugins.platforms.a2a import adapter as a2a, protocol

A2AAdapter = a2a.A2AAdapter


class _OrdinaryAdapter(BasePlatformAdapter):
    async def connect(self, *, is_reconnect=False):
        return True

    async def disconnect(self):
        pass

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        raise AssertionError("The transport must be captured by the fixture")

    async def get_chat_info(self, chat_id):
        return {}


@pytest.mark.parametrize("opt_in", [False, True], ids=["ordinary", "a2a"])
@pytest.mark.parametrize("lane", ["normal", "queued", "inline", "stream-local", "stream-proxy"])
def test_final_metadata_at_send_boundary(monkeypatch, opt_in, lane):
    asyncio.run(_check_final_metadata(monkeypatch, opt_in, lane))


async def _check_final_metadata(monkeypatch, opt_in, lane):
    config = PlatformConfig(enabled=True)
    adapter = A2AAdapter(config) if opt_in else _OrdinaryAdapter(config, Platform("teams"))
    adapter.send = AsyncMock(return_value=SendResult(success=True, message_id="sent"))
    source = SessionSource(platform=adapter.platform, chat_id="chat", thread_id="thread")
    event = MessageEvent(text="question", source=source, message_id="inbound")
    runner = object.__new__(GatewayRunner)
    adapter.set_message_handler(AsyncMock(return_value="answer"))
    thread = {"thread_id": "thread"}
    session_key = "test-session"

    if lane == "normal":
        event.ledger_message_id = "follow-up"
        await adapter._process_message_background(event, session_key)
    elif lane == "queued":
        await runner._deliver_queued_first_response(
            "answer", source, adapter, metadata=thread, event_message_id="anchor",
            deliver_media=False, session_key=session_key, inbound_message_id="inbound",
        )
    elif lane == "inline":
        await adapter._dispatch_inline_reply(event)
    else:
        scfg = SimpleNamespace(globally_enabled=True, enabled_for=lambda setting: True)
        monkeypatch.setattr("gateway.run_config_loaders.streaming_config_for_source", lambda *args: scfg)
        monkeypatch.setattr("gateway.run._load_gateway_config", lambda: {})
        runner._delivery_adapter_for = lambda source: adapter
        runner._build_stream_consumer_config = lambda *args, **kwargs: (StreamConsumerConfig(), None)
        if lane == "stream-local":
            ctx = TurnContext(source=source, event_message_id="anchor", inbound_message_id="inbound",
                              _status_thread_metadata=thread, _run_still_current=lambda: True,
                              resolve_display_setting=lambda *args: True)
            consumer, *_ = TurnRunner(runner, ctx)._setup_stream_consumer(adapter.platform.value)
            assert consumer is not None
            consumer.on_delta("answer")
            consumer.finish("answer")
            await consumer.run()
        else:
            runner._get_proxy_url = lambda: "http://proxy.invalid"
            response = MagicMock(status=200)
            response.content.iter_any.return_value.__aiter__.return_value = [
                b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\ndata: [DONE]\n\n',
            ]
            post = MagicMock()
            post.return_value.__aenter__.return_value = response
            context = MagicMock()
            context.__aenter__.return_value = SimpleNamespace(post=post)
            monkeypatch.setattr("aiohttp.ClientSession", lambda **kwargs: context)
            result = await runner._run_agent_inner("question", "", [], source, "session",
                                                   event_message_id="anchor", inbound_message_id="inbound")
            assert result["final_response"] == "answer"
            assert (result.get("already_sent") is True) is opt_in

    adapter.send.assert_awaited_once()
    sent = adapter.send.await_args.kwargs["metadata"]
    expected = b'{"thread_id":"thread",' + (
        b'"reply_to_message_id":"anchor",' if lane.startswith("stream-") else b''
    ) + b'"notify":true'
    if opt_in:
        expected += b',"final_for_message_id":"' + (
            b'follow-up' if lane == "normal" else b'inbound'
        ) + b'"'
    assert json.dumps(sent, separators=(",", ":")).encode() == expected + b'}'
    assert thread == {"thread_id": "thread"}


def test_attributed_stream_sends_only_the_whole_final():
    async def run():
        adapter = A2AAdapter(PlatformConfig(enabled=True))
        adapter.send = AsyncMock(return_value=SendResult(success=True, message_id="sent"))
        consumer = GatewayStreamConsumer(adapter, "chat", final_for_message_id="inbound")
        consumer.on_delta("This commentary precedes a tool call.")
        consumer.on_segment_break()
        answer = "The complete reply. " * 600 + "End."
        consumer.on_delta(answer)
        consumer.finish(answer)
        await consumer.run()
        finals = [call.kwargs for call in adapter.send.await_args_list
                  if (call.kwargs["metadata"] or {}).get("notify")]
        assert [(call["content"], call["metadata"]["final_for_message_id"]) for call in finals] == [
            (answer, "inbound"),
        ]

    asyncio.run(run())


@pytest.mark.parametrize("streamed", [False, True])
def test_attachment_fallback_cannot_answer_the_next_task(streamed):
    async def run():
        adapter = A2AAdapter(PlatformConfig(enabled=True))
        adapter.send = AsyncMock(return_value=SendResult(success=True, message_id="sent"))
        source = SessionSource(platform=adapter.platform, chat_id="chat")
        event = MessageEvent(text="question", source=source, message_id="inbound")
        text = "answer\n\n![photo](https://example.test/photo.png)"
        if streamed:
            runner = object.__new__(GatewayRunner)
            runner._delivery_adapter_for = lambda source: adapter
            runner._should_send_voice_reply = lambda *args, **kwargs: False
            await runner._hmwa_deliver_turn_response(
                event, source, None, "test-session", 1, {"already_sent": True}, [], text, "", False,
            )
        else:
            adapter.set_message_handler(AsyncMock(return_value=text))
            await adapter._process_message_background(event, "test-session")
        sends = adapter.send.await_args_list
        assert len(sends) == (1 if streamed else 2)
        assert sends[-1].kwargs["content"].endswith("https://example.test/photo.png")
        assert all(send.kwargs["metadata"] == {"notify": True, "final_for_message_id": "inbound"} for send in sends)

    asyncio.run(run())


class _Owner:
    def __init__(self):
        self.settlements = []

    def decide_task(self, task_id, state, text, source):
        return state, text

    def task_settled(self, task_id, settlement):
        self.settlements.append(settlement)


@pytest.mark.parametrize("owner_and_late", [(True, False), (True, True), (False, False)],
                         ids=["claimed", "claimed-late", "unclaimed"])
def test_queued_finals_reach_their_own_blocking_a2a_waiters(monkeypatch, owner_and_late):
    claimed, late = owner_and_late
    asyncio.run(_run_a2a_chain(monkeypatch, [("a", "a"), ("b", "b")], claimed=claimed, late=late))


@pytest.mark.parametrize("turns", [[("a", "a"), ("b", "")], [("a", "a"), ("b", ""), ("c", "c")]],
                         ids=["empty-terminal", "empty-middle"])
def test_empty_drained_turn_ends_with_the_chain(monkeypatch, turns):
    asyncio.run(_run_a2a_chain(monkeypatch, turns))


def test_attribution_survives_an_ingress_rewrite(monkeypatch):
    asyncio.run(_run_a2a_chain(monkeypatch, [("a", "a"), ("b", ""), ("c", "c")], rewrite=True))


async def _run_a2a_chain(monkeypatch, turns, *, claimed=False, late=False, rewrite=False):
    monkeypatch.setattr(a2a, "_reply_timeout", lambda: 6)
    adapter = A2AAdapter(PlatformConfig(enabled=True))
    loop = adapter._loop = asyncio.get_running_loop()
    arrivals = asyncio.Queue()
    waiting = asyncio.Queue()
    await_reply = adapter._await_reply

    def observe_waiter(pending, *args, **kwargs):
        loop.call_soon_threadsafe(waiting.put_nowait, (pending["task_id"], pending["future"]))
        return await_reply(pending, *args, **kwargs)

    monkeypatch.setattr(adapter, "_await_reply", observe_waiter)
    # Capture the real RPC dispatch events so the test can force an in-band drain.
    monkeypatch.setattr(adapter, "handle_message", arrivals.put)
    adapter.set_message_handler(AsyncMock())  # the RPC rejects a gateway not yet wired
    owner = _Owner()
    waiters, events, futures = [], [], []
    if claimed:
        register = adapter._add_pending

        def register_and_claim(task_id, context_id):
            future = register(task_id, context_id)
            if not events:
                assert adapter.claim_task_settlement(task_id, owner, exclusive=True)
            return future

        monkeypatch.setattr(adapter, "_add_pending", register_and_claim)

    for name, _ in turns:
        params = {"message": {"contextId": "one-context", "parts": [{"text": name}]}}
        waiters.append(asyncio.create_task(asyncio.to_thread(adapter._rpc_message_send, name, params, "test-peer")))
        events.append(await asyncio.wait_for(arrivals.get(), 2))
        task_id, future = await asyncio.wait_for(waiting.get(), 2)
        assert task_id == events[-1].message_id
        futures.append(future)
    assert not any(waiter.done() for waiter in waiters)
    assert not any(future.done() for future in futures)

    runner = object.__new__(GatewayRunner)
    source = events[0].source
    session_key = "test-session"
    runner._delivery_adapter_for = lambda source: adapter
    runner._intake_adapter_for = lambda source: adapter
    runner._session_key_for_source = lambda source: session_key
    runner._pinned_channel_inputs = lambda key, prompt, source, **kwargs: (prompt, source)
    runner._persist_prompt_pins = AsyncMock()
    runner._prepare_profile_scoped_inbound_message_text = AsyncMock(return_value="prepared")
    runner._refresh_agent_cache_message_count = AsyncMock()
    runner._record_room_silence_decision = AsyncMock()
    runner._deliver_media_from_response = AsyncMock()

    # Keep the real outer turn handler and result handoff; isolate setup, transcript and model I/O.
    entry = SimpleNamespace(session_id="session")
    prepared = SimpleNamespace(history=[], message_text="prepared", context_prompt=None,
                               title_user_message=None, persistence_owner=None,
                               persist_user_message=None, persist_user_timestamp=None,
                               persist_user_display_kind=None)
    setup = (source, entry, session_key, prepared, None, object(), (None, source))
    monkeypatch.setattr("gateway.run_turn_setup_guard.run_preagent_setup", AsyncMock(return_value=(setup, None)))
    runner._hmwa_stop_typing_for_turn = AsyncMock()
    runner._is_session_run_current = lambda *args: True
    runner._clear_restart_failure_count = AsyncMock()
    monkeypatch.setattr(GatewayRunner, "async_session_store", SimpleNamespace(clear_resume_pending=AsyncMock()))
    runner._hmwa_prepend_reasoning = lambda result, response, *args: response
    runner._hmwa_runtime_footer_line = lambda *args: None
    runner._hmwa_post_turn_hooks = AsyncMock()
    runner._hmwa_classify_turn_failure = lambda *args: (False, False, False)
    runner._hmwa_compression_exhaustion_reset = AsyncMock(side_effect=lambda _, text, entry, *args, **kw: (text, entry))
    runner._hmwa_persist_turn_transcript = AsyncMock()
    runner._should_send_voice_reply = lambda *args, **kwargs: False
    runner._clear_session_env = lambda tokens: None
    async def fail_on_turn_error(exc, *args):
        raise exc

    runner._hmwa_agent_error_reply = fail_on_turn_error

    async def reenter_model(*, inbound_message_id, _interrupt_depth=0, **kwargs):
        assert inbound_message_id == events[_interrupt_depth].message_id
        text = turns[_interrupt_depth][1]
        # An interrupted turn that did execute can legitimately produce no final text.
        response = {"final_response": text, "messages": [], "api_calls": 1, "interrupted": not text}
        if _interrupt_depth + 1 == len(events):
            return response
        ctx = TurnContext(source=source, session_id="session", session_key=session_key,
                          run_generation=1, _interrupt_depth=_interrupt_depth, history=[],
                          inbound_message_id=inbound_message_id)
        return await runner._run_agent_queued_followup(
            ctx, adapter, "prepared", events[_interrupt_depth + 1], response, response, None,
        )

    runner._run_agent = reenter_model

    async def handler(event):
        if rewrite:
            # Ingress rewrite leaves the original event with the adapter.
            rewritten = replace(event, text="rewritten")
            rewritten._rewritten_from = event
            event = rewritten
        return await runner._handle_message_with_agent(event, source, session_key, 1)

    adapter.set_message_handler(handler)
    send = adapter.send
    delayed = []
    sent = []

    async def capture_send(chat_id, content, reply_to=None, metadata=None):
        sent.append((content, metadata))
        if late and content == "a":
            delayed.append((chat_id, content, reply_to, metadata))
            return SendResult(success=True, message_id="accepted")
        return await send(chat_id, content, reply_to, metadata)

    monkeypatch.setattr(adapter, "send", capture_send)
    complete = adapter.on_processing_complete
    completed = []

    async def check_completion(event, outcome):
        if late:
            b = (await asyncio.wait_for(asyncio.shield(waiters[1]), 1))["result"]
            assert b["id"] == events[1].message_id
            assert protocol.extract_text(b["status"]["message"]) == "b"
            assert not waiters[0].done()
            await send(*delayed.pop())
        for i, (_, expected) in enumerate(turns):
            if not expected:
                assert not waiters[i].done()
                assert adapter.tasks.get(events[i].message_id)["state"] == protocol.STATE_WORKING
        await complete(event, outcome)
        for i, (_, expected) in enumerate(turns):
            if not expected:
                assert adapter.tasks.get(events[i].message_id)["state"] == protocol.STATE_COMPLETED
        completed.append(outcome)

    monkeypatch.setattr(adapter, "on_processing_complete", check_completion)
    await adapter._process_message_background(events[0], session_key)
    assert [(text, meta.get("final_for_message_id")) for text, meta in sent] == [
        (text, event.message_id) for (_, text), event in zip(turns, events) if text
    ]
    assert events[0].queued_chain_message_ids == tuple(event.message_id for event in events[1:])
    assert completed == [a2a.ProcessingOutcome.SUCCESS]
    tasks = await asyncio.wait_for(asyncio.gather(*waiters), 2)
    for rpc, event, future, (_, expected) in zip(tasks, events, futures, turns):
        task = rpc["result"]
        assert task["id"] == event.message_id
        assert task["status"]["state"] == protocol.STATE_COMPLETED
        assert protocol.extract_text(task["status"].get("message", {})) == expected
        assert future.result() == (protocol.STATE_COMPLETED, expected)
        stored = adapter._rpc_tasks_get("read", {"id": task["id"]})["result"]
        assert stored["status"]["state"] == task["status"]["state"]
        assert protocol.extract_text(stored["status"].get("message", {})) == expected
    if claimed:
        assert [(s.task_id, s.source, s.text) for s in owner.settlements] == [
            (events[0].message_id, "final_send", "a"),
        ]
