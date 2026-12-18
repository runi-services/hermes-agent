"""The approval notifier a gateway turn registers, and the transport its background children keep.

A background ``delegate_task`` child outlives the turn that dispatched it, and that turn's ``finally``
unregisters the session's notifier (#133514). ``approval.notify_lease.acquire`` takes
``background_notify`` at dispatch, so the child's later approval still reaches the chat it came from:
rendered through the adapter that answers that chat when the prompt is raised (the turn's own
resolver), never through the finished turn's stream or typing state, and never projected onto its
canonical execution generation, which has settled by then and would refuse it.
"""
from datetime import UTC, datetime
from functools import partial
import re
import time
from typing import Any

from gateway.turn_context import TurnContext


def approval_transport(turn):
    from gateway.run_turn_progress import local_viewer_turn
    from gateway.session_context import NON_MESSAGING_SESSION_SURFACES
    from gateway.run_turn_runner import TurnRunner
    # The closure below must not keep the finished turn alive: capture what it needs, not the turn.
    ctx, runner = turn._ctx, getattr(turn, "_runner", None)
    origin = TurnContext(
        session_key=ctx.session_key, session_id=ctx.session_id, source=ctx.source,
        inbound_message_id=getattr(ctx, "inbound_message_id", None),
        _loop_for_step=ctx._loop_for_step, _status_chat_id=ctx._status_chat_id,
        _status_thread_metadata=dict(ctx._status_thread_metadata or {}),
        _status_adapter_pinned=ctx._status_adapter_pinned,
        _status_adapter_resolver=ctx._status_adapter_resolver,
        _run_still_current=lambda: True,
    )
    # No ``TurnRunner.__init__``: it binds the turn's canonical owner (authority + generation), which a
    # background prompt must never use. ``_render_approval_sync`` reads only ``_ctx`` and ``_schedule``,
    # and its timeout notice follows this context, so it fires even after a newer turn has started.
    presenter: Any = TurnRunner.__new__(TurnRunner)
    presenter._runner, presenter._ctx = runner, origin

    def notify(data):
        turn._approval_notify_sync(data)

    def background_notify(data):
        if origin._status_adapter is None:
            raise RuntimeError("Approval notification unavailable: no chat can show this prompt")
        presenter._render_approval_sync(data, background=True)

    # Only a chat platform can show a prompt once the turn is gone. API/webhook runs answer through
    # their own run, and a local viewer's prompts ride the turn's canonical stream: publishing no
    # transport there makes a later child request fail closed instead of parking where nobody looks.
    platform = getattr(getattr(ctx.source, "platform", None), "value", "")
    if str(platform or "") not in NON_MESSAGING_SESSION_SURFACES and not local_viewer_turn(turn):
        notify.background_notify = background_notify
    return notify

def _notice(data, expires):
    # Peer-facing summaries use only fixed copy. Even redacted code, descriptions,
    # rule keys and human approver lists can contain unrelated private data.
    key = data.get("pattern_key")
    if key == "execute_code":
        what = "one-shot execute_code: local Python can spawn subprocesses or modify files"
    elif key == "protected_instruction_file":
        what = "a protected instruction file change: this affects agent behaviour"
    elif str(key).startswith("plugin_rule:"):
        what = "a tool invocation: a configured approval rule matched"
    else:
        from approval.detection.patterns import DANGEROUS_PATTERNS
        reason = next((label for _, label in DANGEROUS_PATTERNS if label == key), None)
        what = (f"a terminal command: {reason}" if reason else
                "a guarded operation: the receiving profile requires explicit permission")
    why = "Smart review flagged this operation. " if data.get("smart_denied") else ""
    when = datetime.fromtimestamp(expires, UTC).isoformat().replace("+00:00", "Z")
    return (
        f"Approval needed for {what}. {why}Request {data['request_id']} expires {when} UTC. "
        "A2A peers cannot approve. Contact the receiving profile’s authorized human operator; "
        "review the exact action in an attended Hermes session. No answer means no permission.")


def _operator_review(session_key, request, expires, deadline, actor):
    """Keep access to the native queue in core. Bind one request, identity and deadline."""
    from approval.gate import operator_review_digest, settle_operator_review

    digest = operator_review_digest(session_key, request, actor)
    if not digest:
        return None
    settle = partial(settle_operator_review, session_key, request, actor, digest,
                     expires=expires, deadline=deadline)
    return digest, settle


def publish_task_approval(adapter, ctx, data):
    """Give the adapter a safe summary and callbacks scoped to this one request."""
    from approval.gate import observe_gateway_settle

    request = data.get("request_id", "")
    if not ctx.inbound_message_id or not re.fullmatch(r"[a-f0-9]{32}", request):
        raise RuntimeError("Missing task approval binding")
    timeout = max(data["timeout_s"], 0)
    expires = time.time() + timeout
    review = partial(_operator_review, ctx.session_key, request, expires, time.monotonic() + timeout)
    adapter.publish_task_approval(ctx.source, ctx.inbound_message_id, request, expires,
                                  _notice(data, expires), partial(observe_gateway_settle, ctx.session_key, request),
                                  bind_review=review)
