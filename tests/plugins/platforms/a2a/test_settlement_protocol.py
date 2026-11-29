"""TaskStore settlement and A2A artifact wire contracts."""

import json
from dataclasses import FrozenInstanceError

import pytest

from plugins.platforms.a2a import protocol as p


def commit(store, decision, *, require_context_quiet=False):
    with store._lock:
        return store._commit_settlement_locked(decision, require_context_quiet=require_context_quiet)


def test_commit_detaches_watchers_but_does_not_call_them():
    store = p.TaskStore()
    store.create("task", "context", "peer")
    watcher = store.watch("task")
    assert watcher is not None
    decision = p.TaskSettlement("task", p.STATE_COMPLETED, "answer", "reply")

    assert commit(store, decision) == [watcher]
    assert not watcher.done()
    row = store.get("task")
    assert row is not None
    assert (row["state"], row["reply"]) == (p.STATE_COMPLETED, "answer")
    assert row["settled_artifacts"] == []
    finished = store.watch("task")
    assert finished is not None and finished.result(timeout=0) == (p.STATE_COMPLETED, "answer")
    assert commit(store, p.TaskSettlement("task", p.STATE_FAILED, "late", "timeout")) is None
    assert store.get("task") == row


def test_input_required_ends_the_lifetime_without_blocking_context():
    store = p.TaskStore()
    store.create("first", "context", "peer")
    store.create("second", "context", "peer")
    first = p.TaskSettlement("first", p.STATE_INPUT_REQUIRED, "Which repo?", "reply")
    second = p.TaskSettlement("second", p.STATE_COMPLETED, "answer", "reply")

    watcher = store.watch("second")
    assert commit(store, second, require_context_quiet=True) is None
    row = store.get("second")
    assert row is not None and row["state"] == p.STATE_SUBMITTED
    assert commit(store, first) == []
    store.set_state("first", p.STATE_WORKING)
    assert store.complete("first", p.STATE_FAILED, "late legacy write") is None
    assert commit(store, p.TaskSettlement("first", p.STATE_FAILED, "late", "timeout")) is None
    finished = store.watch("first")
    assert finished is not None and finished.result(timeout=0) == (p.STATE_INPUT_REQUIRED, "Which repo?")
    assert commit(store, second, require_context_quiet=True) == [watcher]


@pytest.mark.parametrize("task_id,state,source", [
    ("absent", p.STATE_FAILED, "timeout"),
    ("task", p.STATE_WORKING, "reply"),
    ("task", p.STATE_FAILED, "unknown"),
    ("task", p.STATE_COMPLETED, "cancel"),
])
def test_invalid_settlement_leaves_live_record_unchanged(task_id, state, source):
    store = p.TaskStore()
    row = store.create("task", "context", "peer")
    assert commit(store, p.TaskSettlement(task_id, state, "proposal", source)) is None
    assert store.get("task") == row


def test_settlement_freezes_nested_artifacts_and_redacts_outbound_text():
    store = p.TaskStore()
    store.create("task", "context", "peer")
    source = {"artifactId": "file", "parts": [
        {"text": "Contact operator@example.test"}, {"raw": "dGVzdA==", "filename": "test.txt"},
    ]}
    decision = p.TaskSettlement("task", p.STATE_COMPLETED, "Contact operator@example.test", "reply", (source,))
    assert decision.text == "Contact [redacted-email]"
    source["parts"][0]["text"] = "edited later"
    with pytest.raises(FrozenInstanceError):
        setattr(decision, "text", "edited later")
    with pytest.raises(TypeError):
        decision.artifacts[0]["parts"][0]["text"] = "edited later"
    assert commit(store, decision) == []
    row = store.get("task")
    assert row is not None
    assert row["reply"] == decision.text
    assert row["settled_artifacts"][0]["parts"][0] == {"text": "Contact [redacted-email]"}
    assert row["settled_artifacts"][0]["parts"][1] == source["parts"][1]
    row["settled_artifacts"][0]["parts"][1]["raw"] = "edited later"
    records = store.list()[0]
    assert records[0]["settled_artifacts"][0]["parts"][1] == source["parts"][1]
    records[0]["settled_artifacts"].clear()
    fresh = store.get("task")
    assert fresh is not None and fresh["settled_artifacts"][0]["parts"][1] == source["parts"][1]


@pytest.mark.parametrize("state,source", [
    (p.STATE_FAILED, "reply"),
    (p.STATE_INPUT_REQUIRED, "final_send"),
    (p.STATE_COMPLETED, "processing_complete"),
])
def test_disallowed_artifacts_never_enter_settlement_or_store(state, source):
    store = p.TaskStore()
    store.create("task", "context", "peer")
    decision = p.TaskSettlement("task", state, "reply", source, ({"artifactId": "private"},))
    assert decision.artifacts == ()
    assert commit(store, decision) == []
    row = store.get("task")
    assert row is not None
    assert row["settled_artifacts"] == []
    assert "artifacts" not in row


def test_exact_retry_key_is_visible_in_the_commit_before_watcher_notification():
    store = p.TaskStore()
    store.create("task", "context", "peer")
    watcher = store.watch("task")
    assert watcher is not None
    first = {"artifactId": "first-file", "parts": [{"raw": "dGVzdA=="}]}
    conflict = {"artifactId": "other-file", "parts": [{"raw": "dGVzdDI="}]}
    decision = p.TaskSettlement("task", p.STATE_COMPLETED, "answer", "reply", (first,))
    with store._lock:
        assert store._commit_settlement_locked(decision) == [watcher]
        row = store._tasks["task"]
        assert (row["state"], row["reply"], row["settled_artifacts"]) == (p.STATE_COMPLETED, "answer", [first])
        assert "artifacts" not in row
    assert not watcher.done()
    assert commit(store, decision) is None
    assert commit(store, p.TaskSettlement("task", p.STATE_COMPLETED, "answer", "reply", (conflict,))) is None
    row = store.get("task")
    assert row is not None and row["settled_artifacts"] == [first]


def test_create_and_legacy_completion_expose_empty_artifact_lists():
    store = p.TaskStore()
    created = store.create("task", "context", "peer")
    assert created["settled_artifacts"] == []
    created["settled_artifacts"].append({"artifactId": "not-stored"})
    done = store.complete("task", p.STATE_COMPLETED, "answer")
    assert done is not None and done["settled_artifacts"] == []


def test_task_serializes_explicit_artifacts_once_and_keeps_status_message():
    store = p.TaskStore()
    store.create("task", "context", "peer")
    artifacts = (
        {"artifactId": "text", "parts": [{"text": "answer"}]},
        {"artifactId": "file", "parts": [{"raw": "dGVzdA==", "mediaType": "text/plain"}]},
    )
    assert commit(store, p.TaskSettlement("task", p.STATE_COMPLETED, "answer", "reply", artifacts)) == []
    row = store.get("task")
    assert row is not None
    task = p.TaskStore.to_task(row)
    assert "settled_artifacts" not in task
    assert json.loads(json.dumps(task))["artifacts"] == list(artifacts)
    assert p.extract_text(task["status"]["message"]) == "answer"
    assert "artifacts" not in p.TaskStore.to_task(row, include_artifacts=False)
    task["artifacts"][0]["parts"][0]["text"] = "changed wire payload"
    assert p.TaskStore.to_task(row)["artifacts"] == list(artifacts)


def test_task_preserves_legacy_text_artifact_ahead_of_an_explicit_file():
    file = {"artifactId": "file", "parts": [{"raw": "dGVzdA=="}]}
    task = p.build_task("task", "context", p.STATE_COMPLETED, "answer", artifacts=(file,))
    assert len(task["artifacts"]) == 2
    assert p.extract_text(task["artifacts"][0]) == "answer"
    assert task["artifacts"][1] == file
    assert "artifacts" not in p.build_task("task", "context", p.STATE_FAILED, "failed", artifacts=(file,))


def test_artifact_update_preserves_the_committed_artifact():
    file = {"artifactId": "file", "parts": [{"raw": "dGVzdA=="}]}
    decision = p.TaskSettlement("task", p.STATE_COMPLETED, "", "reply", (file,))
    event = p.artifact_update("task", "context", artifact=decision.artifacts[0])
    wire = json.loads(p.sse_data(event, "rpc").removeprefix("data: "))
    assert wire["result"] == {"artifactUpdate": {"taskId": "task", "contextId": "context", "artifact": file}}


def test_watchers_keep_committed_artifacts_after_store_eviction(monkeypatch):
    store = p.TaskStore()
    monkeypatch.setattr(store, "_MAX_TERMINAL", 1)
    store.create("task", "context", "peer")
    active = store.watch("task")
    decision = p.TaskSettlement("task", p.STATE_COMPLETED, "", "reply", (
        {"artifactId": "file", "parts": [{"raw": "dGVzdA=="}]},
    ))
    assert commit(store, decision) == [active]
    finished = store.watch("task")
    store.create("new", "context", "peer")
    assert store.complete("new", p.STATE_FAILED)
    assert store.get("task") is None
    assert active is not None and finished is not None
    assert active.artifacts == finished.artifacts == ({"artifactId": "file", "parts": [{"raw": "dGVzdA=="}]},)
    active.artifacts[0]["parts"][0]["raw"] = "edited later"
    assert finished.artifacts[0]["parts"][0]["raw"] == "dGVzdA=="
