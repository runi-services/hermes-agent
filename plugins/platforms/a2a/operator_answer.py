"""One signed human decision relayed by the original named A2A caller.

A peer bearer is never operator authority. No signing key, script or reusable
operator credential belongs in a peer message, callback or task record.
"""
from dataclasses import dataclass
import json
import logging
import re
import time

from . import protocol

_SIGNATURE = "hermesOperatorSignature"
logger = logging.getLogger(__name__)


def configured(value):
    if not isinstance(value, dict):
        return None
    actor, key = value.get("id"), value.get("public_key")
    if (not isinstance(actor, str) or not actor.strip() or actor != actor.strip() or actor == "*"
            or not isinstance(key, str) or not re.fullmatch("[0-9a-f]{64}", key)):
        return None
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    return actor, Ed25519PublicKey.from_public_bytes(bytes.fromhex(key))


@dataclass(frozen=True)
class Review:
    session: str
    digest: str
    expires: float
    deadline: float


def review(adapter, peer, session, request, expires):
    if not session or not adapter._approval_operator or not peer or peer.startswith("ip:"):
        return None
    from approval.gate import operator_review_digest

    actor, _ = adapter._approval_operator
    if peer == actor or adapter._security_context.owner_key(peer) != peer:
        return None
    digest = operator_review_digest(session, request, actor)
    if digest:
        return Review(session, digest, expires, time.monotonic() + (expires - time.time()))
    return None


def is_answer(params):
    msg = params.get("message")
    if not isinstance(msg, dict):
        return False
    meta = msg.get("metadata")
    if isinstance(meta, dict) and _SIGNATURE in meta:
        return True
    parts = msg.get("parts")
    return bool(msg.get("taskId") and isinstance(parts, list) and parts and isinstance(parts[0], dict)
                and str(parts[0].get("text", "")).startswith(("/approve", "/deny")))


def signing_bytes(actor, peer, task, context, text, digest):
    fields = ["hermes-operator-v1", actor, peer, task, context, text, digest]
    return json.dumps(fields, separators=(",", ":")).encode()


def signed_message(sign, actor, peer, task, context, text, *, reviewed_code=None):
    """Operator-side only. sign is an attended Ed25519 signing callback, never a model tool."""
    import hashlib

    match = re.fullmatch(r"/(approve|deny) [0-9a-f]{32}", text)
    if not match or not all((actor, peer, task, context)):
        raise ValueError("An exact decision, requester, task and context are required")
    digest = ""
    if match.group(1) == "approve":
        if not isinstance(reviewed_code, str) or not reviewed_code:
            raise ValueError("Review the exact script locally before approving")
        command = f"execute_code <<'PY'\n{reviewed_code}\nPY"
        digest = hashlib.sha256(command.encode()).hexdigest()
    signature = sign(signing_bytes(actor, peer, task, context, text, digest))
    message = protocol.text_message(protocol.ROLE_USER, text, context_id=context)
    return dict(message, taskId=task, metadata={_SIGNATURE: signature.hex()})


def answer(adapter, params, peer, agent):
    msg = params["message"]
    meta, parts = msg.get("metadata"), msg.get("parts")
    task, ctx = msg.get("taskId"), msg.get("contextId")
    if (not adapter._approval_operator or not agent.get("local", True)
            or not isinstance(task, str) or not isinstance(ctx, str) or not task or not ctx
            or msg.get("role") != protocol.ROLE_USER or not isinstance(meta, dict)
            or not isinstance(parts, list) or len(parts) != 1 or not isinstance(parts[0], dict)
            or set(parts[0]) - {"text", "mediaType"} or parts[0].get("mediaType", "text/plain") != "text/plain"):
        return None
    text, signature = parts[0].get("text"), meta.get(_SIGNATURE)
    match = re.fullmatch(r"/(approve|deny) ([0-9a-f]{32})", text) if isinstance(text, str) else None
    if not match or not isinstance(signature, str) or not re.fullmatch("[0-9a-f]{128}", signature):
        return None
    action, request = match.groups()
    actor, key = adapter._approval_operator
    scope = adapter._task_scope(agent, peer)
    if not peer or scope[-1] != peer:
        return None
    from cryptography.exceptions import InvalidSignature
    from approval.gate import settle_operator_review

    with adapter._pending_lock:
        entry = adapter._pending.get(task)
        if not entry or entry[0] != ctx or entry[1].done():
            return None
        reply = entry[1]
        target = reply.reviews.get(request)
        if not target:
            return None
        digest = target.digest if action == "approve" else ""
        try:
            key.verify(bytes.fromhex(signature), signing_bytes(actor, peer, task, ctx, text, digest))
        except InvalidSignature:
            return None

        def settle():
            choice = "once" if action == "approve" else "deny"
            return settle_operator_review(target.session, request, actor, target.digest, choice,
                                          target.expires, target.deadline)

        remaining = "\n".join(v for k, v in reply.prompts.items() if k != request)
        state = protocol.STATE_INPUT_REQUIRED if remaining else protocol.STATE_WORKING
        status = remaining or f"Operator {action} recorded for {request}."
        if not adapter.tasks.answer_approval(task, ctx, peer, scope, settle, state, status):
            return None
        reply.reviews.pop(request)
        reply.prompts.pop(request)
        if reply.next_notice:
            reply.next_notice = remaining or None
        logger.info("Signed operator %s accepted (task_id=%s request_id=%s)", action, task, request)
        return protocol.build_task(task, ctx, state, status)
