"""Settlement contracts on the adapter, its store, and actual reply futures."""

import asyncio
import io
import json
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from types import SimpleNamespace

import pytest

from gateway.config import PlatformConfig
from gateway.platforms.event import ProcessingOutcome
from plugins.platforms.a2a import protocol, security
from plugins.platforms.a2a.adapter import A2AAdapter


@pytest.fixture
def adapter():
    return A2AAdapter(PlatformConfig(enabled=True))


def _pending(adapter, task_id, context_id="context", *, expired=False):
    record = adapter.tasks.create(task_id, context_id, "peer")
    return {
        "task_id": task_id, "context_id": context_id, "peer": "peer",
        "future": adapter._add_pending(task_id, context_id),
        "started": 0 if expired else time.time(), "created_iso": record["created_iso"],
    }


def test_progress_readers_can_inspect_the_existing_pending_pair(adapter):
    future = _pending(adapter, "one")["future"]
    with adapter._pending_lock:
        context, waiter = adapter._pending["one"]
        assert context == "context" and waiter is future
        assert not adapter._pending["one"][1].done()


def _await(adapter, pending):
    return adapter._finalize_task(pending, *adapter._await_reply(pending))


def test_late_attributed_final_after_waiter_timeout_does_not_settle_next_task(adapter):
    first = _pending(adapter, "first", expired=True)
    next_one = _pending(adapter, "next")
    expected = (protocol.STATE_FAILED, "[agent did not reply in time]")

    assert _await(adapter, first) == expected
    asyncio.run(adapter.send("context", "late", metadata={"notify": True, "final_for_message_id": "first"}))
    assert not next_one["future"].done()
    assert first["future"].result(timeout=0) == expected
    assert "first" not in adapter._pending
    assert list(adapter._pending_order["context"]) == ["next"]


def test_stream_keepalive_does_not_extend_the_reply_deadline(adapter, monkeypatch):
    pending = _pending(adapter, "one", expired=True)
    wait_intervals = []
    result = pending["future"].result

    def observe(timeout=None):
        wait_intervals.append(timeout)
        return result(timeout=0)

    def unexpected_keepalive():
        pytest.fail("deadline was already expired")

    monkeypatch.setattr(pending["future"], "result", observe)
    assert adapter._await_reply(pending, keepalive=unexpected_keepalive) == (
        protocol.STATE_FAILED, "[agent did not reply in time]",
    )
    assert wait_intervals[0] == 0


def _assert_unlocked(adapter):
    for lock in (adapter._pending_lock, adapter.tasks._lock):
        assert lock.acquire(blocking=False)
        lock.release()


class _Owner:
    def __init__(self, adapter, decide=None):
        self.adapter = adapter
        self.decide = decide
        self.calls = []
        self.settlements = []

    def decide_task(self, task_id, state, text, source):
        _assert_unlocked(self.adapter)
        self.calls.append((task_id, state, text, source))
        return self.decide() if self.decide is not None else (state, text)

    def task_settled(self, task_id, settlement):
        _assert_unlocked(self.adapter)
        assert self.adapter.tasks.get(task_id)["state"] == settlement.state
        self.settlements.append((task_id, settlement))


def _reply(adapter, pending, **kwargs):
    return adapter.settle_task(pending["task_id"], protocol.STATE_COMPLETED, "exact reply", source="reply", **kwargs)


def test_claim_only_during_intake_and_exclusive_checks_context(adapter, monkeypatch):
    assert adapter.TASK_SETTLEMENT_API == 1
    owner = _Owner(adapter)
    first = _pending(adapter, "first")
    assert not adapter.claim_task_settlement("missing", owner)
    assert adapter.claim_task_settlement("first", owner, exclusive=True)
    assert not adapter.claim_task_settlement("first", _Owner(adapter))
    second = _pending(adapter, "second")
    assert not adapter.claim_task_settlement("second", owner, exclusive=True)
    assert _reply(adapter, first, decided_by=owner) is not None
    assert _await(adapter, first) == (protocol.STATE_COMPLETED, "exact reply")
    assert not adapter.claim_task_settlement("first", owner)
    assert list(adapter._pending_order["context"]) == ["second"]
    assert adapter.claim_task_settlement("second", owner, exclusive=True)

    async def receive(_event):
        pass

    def intake(event):
        if event.source.chat_id == "claim":
            assert adapter.claim_task_settlement(event.message_id, owner, exclusive=True)
        return receive(event)

    async def dispatch():
        adapter._loop = asyncio.get_running_loop()
        monkeypatch.setattr(adapter, "_message_handler", receive)
        monkeypatch.setattr(adapter, "handle_message", intake)
        for context in ("claim", "decline"):
            params = {"message": protocol.text_message(protocol.ROLE_USER, "test", context)}
            _, pending = await asyncio.to_thread(adapter._prepare_task, params, "peer")
            assert not adapter.claim_task_settlement(pending["task_id"], owner)
            expected_owner = owner if context == "claim" else None
            assert _reply(adapter, pending, decided_by=expected_owner) is not None
            assert not adapter.claim_task_settlement(pending["task_id"], owner)
            _await(adapter, pending)
            assert pending["task_id"] not in adapter._pending
            assert context not in adapter._pending_order

    asyncio.run(dispatch())


@pytest.mark.parametrize("invalid", ["exception", "state", "shape", "text"])
def test_invalid_owner_proposal_fails_closed(adapter, invalid):
    def decide():
        if invalid == "exception":
            raise RuntimeError("private detail")
        return {"state": ("unknown", "discard"), "shape": [protocol.STATE_COMPLETED, "discard"],
                "text": (protocol.STATE_COMPLETED, None)}[invalid]

    pending = _pending(adapter, "one")
    owner = _Owner(adapter, decide)
    assert adapter.claim_task_settlement("one", owner)
    assert _reply(adapter, pending, artifacts=({"artifactId": "not-published"},)) is not None
    assert owner.calls == [("one", protocol.STATE_COMPLETED, "exact reply", "reply")]
    assert _await(adapter, pending) == (protocol.STATE_FAILED, "[task settlement owner failed]")
    assert adapter.tasks.get("one")["settled_artifacts"] == []
    assert len(owner.settlements) == 1


def test_owner_decision_loses_to_attested_reply_and_callbacks_do_not_hold_locks(adapter):
    started, release = threading.Barrier(2), threading.Event()

    def paused_decision():
        started.wait(timeout=3)
        assert release.wait(3)
        return protocol.STATE_FAILED, "discarded"

    pending = _pending(adapter, "one")
    owner = _Owner(adapter, paused_decision)
    assert adapter.claim_task_settlement("one", owner)
    observed = []

    def readback(future):
        _assert_unlocked(adapter)
        observed.append(future.result(timeout=0))

    pending["future"].add_done_callback(readback)
    adapter.tasks.watch("one").add_done_callback(readback)
    assert _reply(adapter, pending, decided_by=_Owner(adapter)) is None
    assert owner.calls == []
    with ThreadPoolExecutor(max_workers=1) as pool:
        losing = pool.submit(adapter.settle_task, "one", protocol.STATE_CANCELED, "", source="cancel")
        try:
            started.wait(timeout=3)
            winning = _reply(adapter, pending, decided_by=owner)
        finally:
            release.set()
        assert losing.result(timeout=3) is None

    assert winning is not None
    assert owner.calls == [("one", protocol.STATE_CANCELED, "", "cancel")]
    assert owner.settlements == [("one", winning)]
    assert observed == [(protocol.STATE_COMPLETED, "exact reply")] * 2
    assert _await(adapter, pending) == observed[0]


def test_waiter_returns_reply_when_it_wins_during_timeout_decision(adapter):
    entered, release = threading.Barrier(2), threading.Event()

    def paused_timeout():
        entered.wait(timeout=3)
        assert release.wait(3)
        return protocol.STATE_FAILED, "discarded timeout proposal"

    pending = _pending(adapter, "one", expired=True)
    owner = _Owner(adapter, paused_timeout)
    assert adapter.claim_task_settlement("one", owner)
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(_await, adapter, pending)
        try:
            entered.wait(timeout=3)
            winning = _reply(adapter, pending, decided_by=owner)
        finally:
            release.set()
        assert waiting.result(timeout=3) == (protocol.STATE_COMPLETED, "exact reply")

    assert owner.calls == [("one", protocol.STATE_FAILED, "[agent did not reply in time]", "timeout")]
    assert owner.settlements == [("one", winning)]
    assert adapter.tasks.get("one")["reply"] == "exact reply"


def test_clarification_is_visible_to_owner_without_artifacts(adapter):
    pending = _pending(adapter, "one")
    owner = _Owner(adapter)
    assert adapter.claim_task_settlement("one", owner)
    proposed = adapter.settle_task("one", protocol.STATE_COMPLETED, " [INPUT_REQUIRED] Which file?",
                                   source="reply", artifacts=({"artifactId": "not-published"},))
    assert proposed is not None
    expected = (protocol.STATE_INPUT_REQUIRED, "Which file?")
    assert owner.calls == [("one", *expected, "reply")]
    assert proposed.artifacts == ()
    assert adapter.tasks.get("one")["settled_artifacts"] == []
    assert _await(adapter, pending) == expected


@pytest.mark.parametrize("admission_wins", [True, False])
def test_quiet_context_is_checked_at_settlement_commit(adapter, monkeypatch, admission_wins):
    first = _pending(adapter, "first")
    reached, release = threading.Barrier(2), threading.Event()

    def pause():
        reached.wait(timeout=3)
        assert release.wait(3)

    if admission_wins:
        class PauseOnCreate(OrderedDict):
            def __setitem__(self, key, value):
                if key == "second":
                    pause()  # inside create's store lock
                super().__setitem__(key, value)

        monkeypatch.setattr(adapter.tasks, "_tasks", PauseOnCreate(adapter.tasks._tasks))
    else:
        now_iso = protocol.now_iso

        def before_create_lock():
            if threading.current_thread().name.startswith("admission"):
                pause()
            return now_iso()

        monkeypatch.setattr(protocol, "now_iso", before_create_lock)

    artifact = {"artifactId": "attached", "parts": [{"text": "attachment"}]}
    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="admission") as pool:
        admission = pool.submit(adapter.tasks.create, "second", "context", "peer")
        try:
            reached.wait(timeout=3)
            attempt = pool.submit(_reply, adapter, first, require_context_quiet=True, artifacts=(artifact,))
            if not admission_wins:
                assert attempt.result(timeout=3) is not None
                assert first["future"].result(timeout=0) == (protocol.STATE_COMPLETED, "exact reply")
        finally:
            release.set()
        admission.result(timeout=3)
        result = attempt.result(timeout=3)

    assert adapter.tasks.get("second")["state"] == protocol.STATE_SUBMITTED
    stored = adapter.tasks.get("first")
    if admission_wins:
        assert result is None
        assert stored["state"] == protocol.STATE_SUBMITTED
        assert stored["settled_artifacts"] == []
        assert not first["future"].done()
    else:
        assert stored["settled_artifacts"] == [artifact]
        assert artifact in protocol.TaskStore.to_task(stored)["artifacts"]
        assert _await(adapter, first) == (protocol.STATE_COMPLETED, "exact reply")


@pytest.mark.parametrize("source", ["cancel", "timeout", "disconnect", "shutdown"])
@pytest.mark.parametrize("reply_wins", [False, True])
def test_hard_path_races_prepared_reply(adapter, monkeypatch, tmp_path, source, reply_wins):
    pending = _pending(adapter, "one", expired=source == "timeout")
    owner = _Owner(adapter, lambda: (protocol.STATE_COMPLETED, "attempted override"))
    assert adapter.claim_task_settlement("one", owner)
    attachment = tmp_path / "attachment.txt"
    artifact = {"artifactId": "attached", "parts": [{"text": "prepared"}]}
    both_ready, winner_done = threading.Barrier(2), threading.Event()
    observations = []

    def hard():
        both_ready.wait(timeout=3)
        if reply_wins:
            assert winner_done.wait(3)
        try:
            if source == "cancel":
                response = adapter._rpc_tasks_cancel(1, {"id": "one"})
                if reply_wins:
                    assert response["error"]["code"] == protocol.ERR_TASK_NOT_CANCELABLE
                else:
                    assert response["result"]["status"]["state"] == protocol.STATE_CANCELED
            elif source == "timeout":
                observations.append(_await(adapter, pending))
            elif source == "shutdown":
                asyncio.run(adapter.disconnect())
            else:
                monkeypatch.setattr(adapter, "_prepare_task", lambda *_args, **_kwargs: (None, pending))
                monkeypatch.setattr(adapter, "_sse_headers", lambda _handler: None)

                def broken_pipe(*_args):
                    raise BrokenPipeError

                monkeypatch.setattr(adapter, "_sse_write", broken_pipe)
                adapter._rpc_message_stream(None, 1, {}, "peer")
        finally:
            if not reply_wins:
                winner_done.set()

    def reply():
        attachment.write_text("prepared", encoding="utf-8")
        both_ready.wait(timeout=3)
        if not reply_wins:
            assert winner_done.wait(3)
        try:
            return _reply(adapter, pending, artifacts=(artifact,), decided_by=owner)
        finally:
            if reply_wins:
                winner_done.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        terminal = pool.submit(hard)
        result = pool.submit(reply).result(timeout=5)
        terminal.result(timeout=5)

    expected_hard = {
        "cancel": (protocol.STATE_CANCELED, ""),
        "timeout": (protocol.STATE_FAILED, "[agent did not reply in time]"),
        "disconnect": (protocol.STATE_FAILED, "[client disconnected]"),
        "shutdown": (protocol.STATE_FAILED, "[agent shutting down]"),
    }
    expected = (protocol.STATE_COMPLETED, "exact reply") if reply_wins else expected_hard[source]
    if source == "disconnect":
        observations.append(adapter._await_reply(pending))
    elif source != "timeout":
        observations.append(_await(adapter, pending))
    assert observations == [expected]
    assert pending["future"].result(timeout=0) == expected
    stored = adapter.tasks.get("one")
    assert (stored["state"], stored["reply"]) == expected
    assert (artifact in protocol.TaskStore.to_task(stored).get("artifacts", ())) == reply_wins
    assert stored["settled_artifacts"] == ([artifact] if reply_wins else [])
    assert owner.calls == ([] if reply_wins else [("one", *expected_hard[source], source)])
    assert len(owner.settlements) == 1
    assert (result is not None) == reply_wins
    if reply_wins:
        assert (result.state, result.text) == expected
        assert len(result.artifacts) == 1
        assert result.artifacts[0]["artifactId"] == artifact["artifactId"]
    assert attachment.read_text(encoding="utf-8") == "prepared"
    assert "one" not in adapter._pending
    assert "context" not in adapter._pending_order
    assert not adapter.claim_task_settlement("one", owner)


def test_chain_completion_keeps_the_previous_exact_final(adapter):
    opener = _pending(adapter, "opener")
    finished = _pending(adapter, "finished")
    empty = _pending(adapter, "empty")
    asyncio.run(adapter.send("another-context", "wrong", metadata={"notify": True, "final_for_message_id": "opener"}))
    assert not opener["future"].done()
    asyncio.run(adapter.send("context", "follow-up", metadata={"notify": True, "final_for_message_id": "finished"}))
    asyncio.run(adapter.on_processing_complete(
        SimpleNamespace(message_id="opener", queued_chain_message_ids=("finished", "empty")), ProcessingOutcome.SUCCESS,
    ))
    assert _await(adapter, opener) == (protocol.STATE_COMPLETED, "")
    assert _await(adapter, finished) == (protocol.STATE_COMPLETED, "follow-up")
    assert _await(adapter, empty) == (protocol.STATE_COMPLETED, "")


@pytest.mark.parametrize("transport,trimmed", [
    ("blocking", False), ("stream", False), ("subscribe", False), ("push", False),
    ("blocking", True), ("stream", True), ("push", True),
])
def test_committed_artifact_reaches_each_reply_surface(adapter, monkeypatch, transport, trimmed):
    pending = _pending(adapter, "one")
    attachment = {"artifactId": "attached", "parts": [{"text": "payload"}]}
    pushes = []
    if transport == "push":
        adapter.tasks.set_push_config("one", "http://127.0.0.1/callback")
        monkeypatch.setattr(security, "is_safe_callback_url", lambda *args, **kwargs: True)

        def capture(_url, body, _headers, **_kwargs):
            pushes.append(json.loads(body))
            return 200

        monkeypatch.setattr(security, "post_callback", capture)
    monkeypatch.setattr(adapter, "_prepare_task", lambda *_args, **_kwargs: (None, pending))
    monkeypatch.setattr(adapter, "_sse_headers", lambda _handler: None)
    handler = SimpleNamespace(wfile=io.BytesIO())
    if trimmed:
        monkeypatch.setattr(adapter.tasks, "_MAX_TERMINAL", 1)
        adapter.tasks.create("newer", "other-context", "peer")
        adapter.tasks.complete("newer", protocol.STATE_COMPLETED)
    assert _reply(adapter, pending, artifacts=(attachment,)) is not None
    if trimmed:
        assert adapter.tasks.get("one") is None

    if transport == "blocking":
        result = adapter._rpc_message_send(1, {}, "peer")["result"]
        assert attachment in result["artifacts"]
    elif transport == "push":
        assert _await(adapter, pending) == (protocol.STATE_COMPLETED, "exact reply")
        assert len(pushes) == 1
        assert attachment in pushes[0]["task"]["artifacts"]
    else:
        if transport == "stream":
            adapter._rpc_message_stream(handler, 1, {}, "peer")
        else:
            adapter._rpc_tasks_subscribe(handler, 1, {"id": "one"})
        frames = [json.loads(line[6:])["result"] for line in handler.wfile.getvalue().splitlines()
                  if line.startswith(b"data: ")]
        assert attachment in [frame["artifactUpdate"]["artifact"] for frame in frames if "artifactUpdate" in frame]


def test_pending_orphan_settles_via_owner_and_waiter(adapter):
    pending = _pending(adapter, "one")
    owner = _Owner(adapter)
    assert adapter.claim_task_settlement("one", owner)
    # Exercise the recovery case: a stale lifetime with no live request owner.
    with adapter._pending_lock, adapter.tasks._lock:
        adapter._active_tasks.remove("one")
        adapter.tasks._tasks["one"]["created_at"] = 0
    assert adapter._fail_orphans_once() == ["one"]
    expected = (protocol.STATE_FAILED, "[task orphaned — no reply produced]")
    assert _await(adapter, pending) == expected
    assert owner.calls == [("one", *expected, "orphan")]
    assert owner.settlements[0][1].source == "orphan"


@pytest.mark.parametrize("refused", [False, True])
def test_http_reply_surfaces_include_exactly_one_file_only_on_success(adapter, monkeypatch, refused):
    attachment = {"artifactId": "file", "parts": [{"raw": "ZmlsZQ==", "filename": "reply.txt"}]}
    expected_state = protocol.STATE_FAILED if refused else protocol.STATE_COMPLETED
    pushed = []
    results = []

    async def receive(event):
        if refused:
            adapter.settle_task(event.message_id, protocol.STATE_FAILED, "refused", source="processing_complete")
        results.append(adapter.settle_task(event.message_id, protocol.STATE_COMPLETED, "answer", source="reply",
                                           artifacts=(attachment,)))

    def push(_url, body, _headers, **_kwargs):
        pushed.append(json.loads(body))
        return 200

    monkeypatch.setattr(adapter, "handle_message", receive)
    monkeypatch.setattr(adapter, "_message_handler", receive)
    monkeypatch.setattr(security, "post_callback", push)
    adapter.port = 0

    def post(port, method, params):
        conn = HTTPConnection("127.0.0.1", port, timeout=4)
        try:
            conn.request("POST", "/", json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}),
                         {"Content-Type": "application/json", "A2A-Version": "1.0"})
            response = conn.getresponse()
            assert response.status == 200
            raw = response.read()
            if response.getheader("Content-Type") == "text/event-stream":
                return [json.loads(line[6:])["result"] for line in raw.splitlines() if line.startswith(b"data: ")]
            return json.loads(raw)["result"]
        finally:
            conn.close()

    def assert_files(artifacts):
        files = [artifact for artifact in artifacts if any("raw" in part for part in artifact["parts"])]
        assert files == ([] if refused else [attachment])
        if refused:
            assert not artifacts

    def assert_task(task):
        assert task["status"]["state"] == expected_state
        assert "settled_artifacts" not in task
        assert_files(task.get("artifacts", ()))

    async def run():
        assert await adapter.connect()
        try:
            port = adapter._httpd.server_port
            params = {"message": protocol.text_message(protocol.ROLE_USER, "request", "wire"),
                      "configuration": {"taskPushNotificationConfig": {"url": "http://127.0.0.1/callback"}}}
            sent = await asyncio.to_thread(post, port, "SendMessage", params)
            assert_task(sent["task"])
            task_id = sent["task"]["id"]
            assert_task(await asyncio.to_thread(post, port, "GetTask", {"id": task_id}))
            listed = await asyncio.to_thread(post, port, "ListTasks", {"contextId": "wire", "includeArtifacts": True})
            assert [task["id"] for task in listed["tasks"]] == [task_id]
            assert_task(listed["tasks"][0])
            frames = await asyncio.to_thread(post, port, "SendStreamingMessage", params)
            assert frames[-1]["statusUpdate"]["status"]["state"] == expected_state
            assert_files([frame["artifactUpdate"]["artifact"] for frame in frames if "artifactUpdate" in frame])
            assert len(results) == 2 and all((result is None) == refused for result in results)
            assert len(pushed) == 2
            for payload in pushed:
                if refused:
                    assert payload["statusUpdate"]["status"]["state"] == expected_state
                    assert "artifacts" not in payload["statusUpdate"]
                else:
                    assert_task(payload["task"])
        finally:
            await adapter.disconnect()

    asyncio.run(run())


def test_legacy_intake_refusal_resolves_exact_task_without_dispatch(adapter, monkeypatch):
    calls = []

    async def receive(event):
        calls.append(event.message_id)

    def refuse(event):
        assert adapter._resolve_task(event.message_id, protocol.STATE_REJECTED, "refused")
        return receive(event)

    async def run():
        adapter._loop = asyncio.get_running_loop()
        monkeypatch.setattr(adapter, "_message_handler", receive)
        monkeypatch.setattr(adapter, "handle_message", refuse)
        params = {"message": protocol.text_message(protocol.ROLE_USER, "test", "context")}
        _, pending = await asyncio.to_thread(adapter._prepare_task, params, "peer")
        assert _await(adapter, pending) == (protocol.STATE_REJECTED, "refused")
        assert not calls

    asyncio.run(run())
