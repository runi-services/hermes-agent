"""An actual A2A caller must see the gate before the tool unblocks."""
import asyncio
from datetime import UTC, datetime
import json
import time
import socket

import pytest

from tests.plugins.test_a2a_filepart_inbox import _post

from approval import context, gate, smart
from gateway.run_turn_runner import TurnRunner
from gateway.run_turn_runner_approval_transport import approval_transport
from gateway.turn_context import TurnContext
from plugins.platforms.a2a import protocol
from tests.plugins.test_a2a_peer_ownership import _named_peers, _ALICE, _BOB, _rpc, _serve
from tests.plugins.test_a2a_phase23 import _make_live_adapter, _send_body
from tests.waiting import wait_until


@pytest.mark.parametrize("mode,stream", [("smart", False), ("manual", True)])
def test_approval_reaches_original_caller_before_timeout(monkeypatch, tmp_path, mode, stream):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_SESSION_PLATFORM", "a2a")
    monkeypatch.setenv("HERMES_EXEC_ASK", "1")
    (tmp_path / "config.yaml").write_text(f"approvals: {{mode: {mode}, timeout: 3}}\n", encoding="utf-8")
    _named_peers(monkeypatch)
    adapter, base = _make_live_adapter(monkeypatch)
    del adapter.handle_message  # exercise BasePlatformAdapter rather than the helper's echo
    pushes = []

    def capture(url, body, headers, **kwargs):
        pushes.append(json.loads(body)["statusUpdate"])
        return 200

    from plugins.platforms.a2a import security
    real_dns = socket.getaddrinfo

    def fixture_dns(host, port, *args, **kwargs):
        if host == "example.com":
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", port or 0))]
        return real_dns(host, port, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", fixture_dns)
    monkeypatch.setattr(security, "post_callback", capture)
    decisions = []
    seen = []
    monkeypatch.setattr(smart, "_smart_approve", lambda *_: "deny")

    def run_gate(turn):
        key = turn._ctx.session_key
        token = context.set_current_session_key(key)
        gate.register_gateway_notify(key, approval_transport(turn))
        try:
            seen.append((context._get_approval_mode(), context._get_approval_timeout()))
            return gate.check_execute_code_guard("print('private-script-body')", "local")
        finally:
            gate.unregister_gateway_notify(key)
            context.reset_current_session_key(token)

    async def handle(event):
        source = event.source
        key = "agent:fixture:a2a:dm:" + source.chat_id
        ctx = TurnContext(source=source, session_id="fixture", session_key=key,
                          inbound_message_id=event.message_id, _status_chat_id=source.chat_id,
                          _loop_for_step=asyncio.get_running_loop(), _run_still_current=lambda: True)
        ctx.bind_status_adapter(lambda: adapter)
        turn = TurnRunner.__new__(TurnRunner)
        turn._ctx = ctx
        seen.append((event.message_id, key))
        result = await asyncio.to_thread(run_gate, turn)
        decisions.append(result)
        return "tool blocked"

    adapter.set_message_handler(handle)

    def caller():
        start = time.time()
        body = _send_body("exercise gate", method="SendStreamingMessage" if stream else "SendMessage")
        body["params"]["configuration"] = {"taskPushNotificationConfig": {"url": "https://example.com/test"}}
        response = _post(base + "/", body, "tok-alice")
        if stream:
            frames = [frame["result"] for frame in response["events"]]
            initial = frames[0]["task"]
            received = frames[-1]["statusUpdate"]
            assert received["taskId"] == initial["id"] and received["contextId"] == initial["contextId"]
            task = {**initial, "status": received["status"]}
        else:
            task = response["result"]["task"]
        tid, key = seen[0]
        assert seen[1] == (mode, 3)
        assert task["id"] == tid and task["status"]["state"] == protocol.STATE_INPUT_REQUIRED
        assert not decisions and gate.has_blocking_approval(key)
        prompt = protocol.extract_text(task["status"]["message"])
        request = gate.list_gateway_approval_authority(key)[0]["request_id"]
        assert all(x in prompt for x in [request, "execute_code", "one-shot", "subprocess", "human operator",
                                         "cannot approve", "expires "])
        assert "private-script-body" not in prompt and "/approve" not in prompt
        deadline = datetime.fromisoformat(prompt.split("expires ")[1].split()[0])
        assert deadline.tzinfo == UTC and start + 3 <= deadline.timestamp() <= time.time() + 3.1
        assert _rpc(base, _BOB, "GetTask", {"id": tid})["error"]["code"] == protocol.ERR_TASK_NOT_FOUND
        def current():
            return _rpc(base, _ALICE, "GetTask", {"id": tid})["result"]["status"]
        assert protocol.extract_text(current()["message"]) == prompt
        subscription = _post(base + "/", {"jsonrpc": "2.0", "id": "sub", "method": "SubscribeToTask",
                                           "params": {"id": tid}}, "tok-alice")
        snapshot = subscription["events"][-1]["result"]["statusUpdate"]
        assert snapshot["taskId"] == tid and snapshot["status"]["state"] == protocol.STATE_INPUT_REQUIRED
        assert protocol.extract_text(snapshot["status"]["message"]) == prompt
        wait_until(lambda: pushes, timeout=2)
        assert pushes[0]["taskId"] == tid and pushes[0]["status"]["state"] == protocol.STATE_INPUT_REQUIRED
        assert protocol.extract_text(pushes[0]["status"]["message"]) == prompt
        wait_until(lambda: decisions, timeout=6)
        assert not decisions[0]["approved"] and not gate.has_blocking_approval(key)
        wait_until(lambda: current()["state"] == protocol.STATE_COMPLETED, timeout=3)
        assert protocol.extract_text(current()["message"]) == "tool blocked"

        wait_until(lambda: len(pushes) == 2, timeout=2)
        assert pushes[1]["taskId"] == tid and pushes[1]["status"]["state"] == protocol.STATE_COMPLETED

    _serve(adapter, caller)


def test_approval_is_bound_to_active_task_peer_and_context(monkeypatch):
    from types import SimpleNamespace

    adapter, _ = _make_live_adapter(monkeypatch)
    store = adapter.tasks
    source = SimpleNamespace(chat_id="ctx", user_id="alice")
    callbacks = []

    def observe(callback):
        callbacks.append(callback)
        return True

    def send(task, request):
        adapter.publish_task_approval(source, task, request, time.time() + 30, request, observe)

    for task, peer in (("first", "alice"), ("second", "alice"), ("other", "bob")):
        store.create(task, "ctx", peer)
        store.set_state(task, protocol.STATE_WORKING)
        adapter._add_pending(task, "ctx")
    with pytest.raises(RuntimeError, match="ownership"):
        send("other", "unrelated")
    assert store.get("other")["state"] == protocol.STATE_WORKING
    with pytest.raises(RuntimeError, match="pending task"):
        send("missing", "unknown")
    watcher = store.watch("second")
    send("second", "A")
    assert watcher.result(timeout=2) == (protocol.STATE_INPUT_REQUIRED, "A")
    send("second", "B")
    assert store.get("second")["reply"] == "A\nB"
    assert store.get("first")["state"] == protocol.STATE_WORKING
    callbacks[-2]("timeout")
    assert store.get("second")["reply"] == "B"
    store.complete("second", protocol.STATE_CANCELED)
    callbacks[-1]("resolved")
    assert store.get("second")["state"] == protocol.STATE_CANCELED
    with pytest.raises(RuntimeError, match="closed task"):
        send("second", "late")
