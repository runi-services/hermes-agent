"""An approval is a status of an existing task, never an authorization channel."""
from concurrent.futures import Future
import logging
from threading import Lock

from . import operator_answer, protocol, security

logger = logging.getLogger(__name__)


class Reply(Future):
    """Keep the real answer pending after the first input-required response."""

    def __init__(self):
        super().__init__()
        self.first = Future()
        self.push_lock = Lock()
        self.pushing = False
        self.next_notice = None
        self.prompts = {}
        self.reviews = {}
        self.wait_until = 0.0
        self.add_done_callback(self._wake)

    def _wake(self, done):
        if not self.first.done():
            if done.cancelled():
                self.first.cancel()
            elif (error := done.exception()) is not None:
                self.first.set_exception(error)
            else:
                self.first.set_result(done.result())


def follow(adapter, pending, timeout):
    """Keep the ordinary reply window after the last approval deadline."""
    reply = pending["future"]
    while True:
        deadline = reply.wait_until + timeout
        outcome = adapter._await_future(reply, deadline, None, None)
        if outcome is not None:
            return outcome
        if reply.wait_until + timeout <= deadline:
            return protocol.STATE_FAILED, "[agent did not reply after approval]"


def push(adapter, reply, task_id, context_id):
    # Immediate/detached requests have no HTTP waiter. Use the same protected
    # push path as a final, off the tool thread and outside all store locks.
    with reply.push_lock:
        while True:
            with adapter._pending_lock:
                text, reply.next_notice = reply.next_notice, None
                if not text or reply.done():
                    reply.pushing = False
                    return
            try:
                with adapter.tasks.approval_push(task_id, text):
                    adapter._send_push_notification(task_id, context_id, text, protocol.STATE_INPUT_REQUIRED)
            except (OSError, ValueError, RuntimeError, TypeError):
                logger.warning("A2A approval push failed for %s; use GetTask", task_id)


def publish(adapter, source, task_id, request, expires, text, observe, session_key):
    review = operator_answer.review(adapter, source.user_id, session_key, request, expires)
    if review:
        text += (f" The human operator can sign /approve {request} after reviewing the exact script,"
                 f" or /deny {request}, on this task. Unsigned answers are refused.")
    text = security.redact_outbound(text)
    context_id = source.chat_id

    def settled(reason):
        with adapter._pending_lock:
            reply.reviews.pop(request, None)
            if not reply.prompts.pop(request, None) or reply.done():
                return
            remaining = "\n".join(reply.prompts.values())
            state = protocol.STATE_INPUT_REQUIRED if remaining else protocol.STATE_WORKING
            status = "expired unanswered" if reason == "timeout" else "closed"
            adapter.tasks.approval_status(task_id, context_id, source.user_id, state,
                                          remaining or f"Approval {request} {status}; awaiting tool result.")

    with adapter._pending_lock:
        entry = adapter._pending.get(task_id)
        if not entry or entry[0] != context_id or entry[1].done():
            raise RuntimeError("A2A approval has no matching pending task")
        reply = entry[1]
        if not observe(settled):
            raise RuntimeError("A2A approval is no longer pending")
        reply.prompts[request] = text
        combined = "\n".join(reply.prompts.values())
        if not adapter.tasks.approval_status(task_id, context_id, source.user_id, protocol.STATE_INPUT_REQUIRED, combined):
            reply.prompts.pop(request)
            raise RuntimeError("A2A approval task ownership mismatch or closed task")
        if review:
            reply.reviews[request] = review
        reply.wait_until = max(reply.wait_until, expires)
        reply.next_notice = combined
        if not reply.pushing:
            reply.pushing = True
            adapter.start_approval_push(reply, task_id, context_id)
        if not reply.first.done():
            reply.first.set_result((protocol.STATE_INPUT_REQUIRED, text))
    logger.info("A2A input-required published (task_id=%s request_id=%s)", task_id, request)
