"""A2A inbound adapter: stdlib http.server (daemon thread) serving the Agent Card, /metrics and
JSON-RPC (message/send, message/stream SSE, tasks/*, push-config CRUD). Inbound tasks are framed
(security.wrap_inbound) and routed into the LIVE gateway session; ``send()`` fulfils the per-task
Future the HTTP handler blocks on. No token configured => binds 127.0.0.1 only."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import hashlib
import json
import logging
import os
import re
import socket
import threading
import time
import urllib.parse
from collections import OrderedDict, deque
from collections.abc import Sequence
from concurrent.futures import Future, InvalidStateError
from concurrent.futures import TimeoutError as FuturesTimeout
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Protocol

from gateway.platforms.base import BasePlatformAdapter, SendResult
from gateway.platforms.event import MessageEvent, MessageType, ProcessingOutcome
from gateway.config import Platform
from gateway.platforms._shared import coerce_port as _to_int, get_scoped_secret as _get_scoped_secret

from . import protocol, security

logger = logging.getLogger(__name__)

_DEFAULT_PORT = 9900
# seconds: orphan grace floor / ceiling / watchdog period. The ceiling keeps the sweep
# meaningful when A2A_REPLY_TIMEOUT is absurd (1e18 would never fail an orphan).
_MIN_ORPHAN_TIMEOUT, _MAX_ORPHAN_TIMEOUT, _WATCHDOG_INTERVAL = 300, 86400, 60
_MAX_BODY = 1_048_576  # 1MB max request body — prevents DoS via memory exhaustion
_SSE_KEEPALIVE = 5  # seconds between SSE keepalive comments
_DEFAULT_DESCRIPTION = "Hermes Agent — a general-purpose agent reachable over A2A."

_ok = protocol.jsonrpc_result
_err = protocol.jsonrpc_error

# (adapter handler, v1.0 PascalCase method per §5.3/§9.4, *legacy slash aliases still accepted)
_METHOD_TABLE = (
    ("_rpc_message_send", "SendMessage", "message/send"),
    ("_rpc_message_stream", "SendStreamingMessage", "message/stream"),
    ("_rpc_tasks_get", "GetTask", "tasks/get"),
    ("_rpc_tasks_list", "ListTasks", "tasks/list"),
    ("_rpc_tasks_cancel", "CancelTask", "tasks/cancel"),
    ("_rpc_tasks_subscribe", "SubscribeToTask", "tasks/subscribe"),
    ("_rpc_push_config_create", "CreateTaskPushNotificationConfig", "tasks/pushNotificationConfig/create",
     "tasks/pushNotificationConfig/set", "tasks/pushNotification/set"),
    ("_rpc_push_config_get", "GetTaskPushNotificationConfig", "tasks/pushNotificationConfig/get"),
    ("_rpc_push_config_list", "ListTaskPushNotificationConfigs", "tasks/pushNotificationConfig/list"),
    ("_rpc_push_config_delete", "DeleteTaskPushNotificationConfig", "tasks/pushNotificationConfig/delete"),
)
# JSON-RPC method -> (adapter handler name, is_v1)
_METHODS: dict[str, tuple[str, bool]] = {
    m: (handler, i == 0) for handler, *methods in _METHOD_TABLE for i, m in enumerate(methods)
}


def _reply_timeout() -> float:
    """Seconds to wait for the agent to answer an inbound task."""
    try:
        return max(1.0, float(os.getenv("A2A_REPLY_TIMEOUT", "300")))
    except (ValueError, TypeError):
        return 300.0


def _orphan_timeout() -> float:
    """Orphan grace must never expire before a configured reply window, but stays bounded."""
    return min(float(_MAX_ORPHAN_TIMEOUT), max(float(_MIN_ORPHAN_TIMEOUT), _reply_timeout()))


def _default_agent_name() -> str:
    # Scope-aware: a secondary multiplex profile must not borrow the default profile's A2A_AGENT_NAME.
    name = _get_scoped_secret("A2A_AGENT_NAME", "").strip()
    if name:
        return name
    try:
        import socket
        return f"hermes-{socket.gethostname()}"
    except Exception:
        return "hermes-agent"


def _clean_slug(value: str) -> str:
    """URL-safe-ish single-segment slug for a served agent ("" for the root agent)."""
    slug = str(value or "").strip().strip("/")
    return "" if slug in ("", "default", "root") else slug.split("/")[0]


def _join_url(base: str, prefix: str) -> str:
    base = (base or "").strip() or "/"
    base = base if base.endswith("/") else base + "/"
    prefix = (prefix or "").strip("/")
    return urllib.parse.urljoin(base, prefix + "/") if prefix else base


def _active_profile_name() -> str:
    try:
        from hermes_cli.profiles import get_active_profile_name
        return get_active_profile_name() or "default"
    except Exception:
        return os.getenv("HERMES_PROFILE", "default") or "default"


def _profile_home(profile: str) -> Optional[str]:
    with contextlib.suppress(Exception):
        from hermes_cli.profiles import get_profile_dir
        return str(get_profile_dir(profile))
    if profile and profile != "default":
        return os.path.expanduser(f"~/.hermes/profiles/{profile}")
    with contextlib.suppress(Exception):
        from hermes_cli.config import get_hermes_home
        return str(get_hermes_home())
    return None


class _ThreadingHTTPServerV6(ThreadingHTTPServer):
    """IPv6 listener. ``V6ONLY=0`` makes the ``::`` wildcard dual-stack (IPv4 peers arrive as
    ``::ffff:a.b.c.d``), so one socket serves IPv6-only private networks and IPv4 alike."""

    address_family = socket.AF_INET6

    def server_bind(self):
        with contextlib.suppress(OSError, AttributeError):  # no IPV6_V6ONLY: the bind stays v6-only
            self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        super().server_bind()


def _http_server_class(host: str) -> type:
    """``ThreadingHTTPServer`` is AF_INET only, so an IPv6 bind (``::1``, ``::``) needs the v6 family."""
    return _ThreadingHTTPServerV6 if ":" in host else ThreadingHTTPServer


def _daemon_thread(target, name: str) -> threading.Thread:
    t = threading.Thread(target=target, name=name, daemon=True)
    t.start()
    return t


def _safe_context_slug(value: str, max_len: int = 96) -> str:
    """Sanitize attacker-provided context ids before using in session titles."""
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", str(value or "")).strip("-._")
    return (slug or "ctx")[:max_len]


class A2ARequestHandler(BaseHTTPRequestHandler):
    """HTTP handler for the A2A JSON-RPC surface; all state lives on ``self.server.adapter``."""

    @property
    def adapter(self) -> A2AAdapter:
        return self.server.adapter  # type: ignore[attr-defined]

    def parse_request(self) -> bool:
        """Without a token, refuse any request whose ``Host`` is not a loopback name, before a route
        runs: a page on a hostname re-resolved to 127.0.0.1 (DNS rebinding) is same-origin to this
        listener and could otherwise read its served-agent list and Agent Card."""
        if not super().parse_request():
            return False
        adapter = self.adapter
        if adapter._security_context.localhost_only() and not security.is_loopback_host_header(
                self.headers.get("Host"), adapter._public_url):
            self._error(403, None, protocol.ERR_UNAUTHORIZED,
                        "Host must be a loopback name or the A2A_PUBLIC_URL host (no A2A token configured)")
            return False
        return True

    def log_message(self, format, *args):
        logger.debug("A2A http: " + format, *args)  # silence the default stderr access log

    def _json(self, code: int, payload: dict):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        for k, v in (("Content-Type", "application/json"), ("Content-Length", str(len(body)))):
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _error(self, http_code: int, req_id: Any, code: int, message: str):
        self._json(http_code, _err(req_id, code, message))

    def _client_ip(self) -> str:
        """The peer's address; an IPv4 peer of a dual-stack ``::`` bind keeps its plain IPv4 identity."""
        ip = self.client_address[0] if self.client_address else ""
        return ip.removeprefix("::ffff:") if ip.startswith("::ffff:") and "." in ip else ip

    def _request_public_url(self) -> str:
        """A2A_PUBLIC_URL > X-Forwarded-Host / Host (scheme from X-Forwarded-Proto) > "" (bind host).

        Empty means "caller has no info, fall back to bind host". See #41711.

        A2A_PUBLIC_URL is read from ``self.adapter`` (captured at construction time, inside profile
        scope) rather than os.getenv here: do_GET/do_POST run on ThreadingHTTPServer's per-connection
        OS threads, which never inherit the profile scope contextvar, so a secondary multiplex
        profile's own A2A_PUBLIC_URL would otherwise resolve to the default profile's env value.
        """
        explicit = self.adapter._public_url
        if explicit:
            return explicit
        host = (self.headers.get("X-Forwarded-Host", "") or self.headers.get("Host", "")).split(",")[0].strip()
        scheme = (self.headers.get("X-Forwarded-Proto", "") or "http").split(",")[0].strip()
        return f"{scheme}://{host}/" if host else ""

    def do_GET(self):
        adapter = self.adapter
        route = adapter._route_for_path(self.path)
        agent = route["agent"]
        subpath = route["subpath"].rstrip("/") or "/"
        public_url = self._request_public_url() or None
        if subpath in ("/.well-known/agent.json", "/.well-known/agent-card.json"):
            return self._json(200, adapter._build_card(public_url, agent=agent))
        if subpath == "/metrics":
            return self._json(200, protocol.metrics.snapshot())
        if subpath not in ("/", "/health"):
            return self._json(404, {"error": "not found"})
        payload = {"status": "ok", "agent": agent.get("name") or adapter.agent_name}
        # Agent Cards are public; profile/tenant topology is not leaked on remote unauthenticated GETs.
        sec = adapter._security_context
        if sec.localhost_only() or sec.authenticate(self.headers.get("Authorization"), self._client_ip()) is not None:
            payload["served_agents"] = adapter._served_agent_summary(public_url=public_url)
        self._json(200, payload)

    def do_POST(self):
        adapter = self.adapter
        # Identity comes from the credential (or the socket in localhost-only mode) — never the body.
        identity = adapter._security_context.authenticate(self.headers.get("Authorization"), self._client_ip())
        if identity is None:
            return self._error(401, None, protocol.ERR_UNAUTHORIZED, "unauthorized")
        if adapter._security_context.localhost_only() and (refusal := security.browser_post_refusal(self.headers)):
            return self._error(403, None, protocol.ERR_UNAUTHORIZED, refusal)
        try:
            length = int(self.headers.get("Content-Length", 0))
            if length > _MAX_BODY:
                return self._error(413, None, protocol.ERR_PARSE, "payload too large")
            req = json.loads((self.rfile.read(length) if length else b"{}").decode("utf-8"))
        except Exception:
            return self._error(400, None, protocol.ERR_PARSE, "parse error")
        if not isinstance(req, dict):
            return self._error(400, None, protocol.ERR_INVALID_PARAMS, "JSON-RPC request must be an object")
        req_id, method = req.get("id"), str(req.get("method", ""))
        params = req["params"] if req.get("params") is not None else {}
        version = (self.headers.get("A2A-Version") or "").strip()
        route = adapter._route_for_request(self.path, params) if isinstance(params, dict) else {}
        handler_name, is_v1 = _METHODS.get(method, ("", False))
        # Ordered, lazily-evaluated checks -> (http status, error code, message); first failure wins
        # (the rate limiter must not be consulted for requests rejected before it).
        checks = (
            (lambda: not isinstance(params, dict), 200, protocol.ERR_INVALID_PARAMS, "params must be an object"),
            (lambda: version and version not in {"1.0", "1.0.0"}, 200, protocol.ERR_INVALID_PARAMS, f"unsupported A2A-Version: {version}"),
            (lambda: route.get("error"), 400, protocol.ERR_INVALID_PARAMS, route.get("error")),
            (lambda: not adapter._rate_limiter.allow(identity), 429, protocol.ERR_RATE_LIMITED, "rate limit exceeded"),
            (lambda: not adapter._security_context.is_trusted_peer(identity), 403, protocol.ERR_UNTRUSTED_PEER, f"peer '{identity}' not trusted"),
            (lambda: not handler_name, 200, protocol.ERR_METHOD_NOT_FOUND, f"method not found: {method}"),
        )
        for failed, http, code, msg in checks:
            if failed():
                if code == protocol.ERR_RATE_LIMITED:
                    protocol.metrics.rate_limit_triggers += 1
                return self._error(http, req_id, code, msg)
        agent = route["agent"]
        if handler_name == "_rpc_message_send":
            self._json(200, adapter._rpc_message_send(req_id, params, identity, agent=agent, v1_response=is_v1))
        elif handler_name == "_rpc_message_stream":
            adapter._rpc_message_stream(self, req_id, params, identity, agent=agent)
        elif handler_name == "_rpc_tasks_subscribe":
            adapter._rpc_tasks_subscribe(self, req_id, params, agent=agent)
        else:  # plain JSON task / push-config queries
            self._json(200, getattr(adapter, handler_name)(req_id, params, agent=agent))


@dataclass(frozen=True)
class _WireSnapshot:
    task_id: str
    context_id: str
    artifacts: tuple
    push_record: Optional[dict] = None


_wire_snapshot: contextvars.ContextVar[Optional[_WireSnapshot]] = contextvars.ContextVar("a2a_wire_snapshot", default=None)


class _ReplyFuture(Future):
    """Make the result visible at commit without running Future callbacks under core locks."""

    settlement: Optional[protocol.TaskSettlement] = None
    _push_record: Optional[dict] = None
    _defer_callbacks = False

    def _invoke_callbacks(self) -> None:
        if not self._defer_callbacks:
            super()._invoke_callbacks()

    def add_done_callback(self, fn) -> None:
        with self._condition:
            if self._defer_callbacks or not self.done():
                self._done_callbacks.append(fn)
                return
        super().add_done_callback(fn)

    def _publish_callbacks(self) -> None:
        with self._condition:
            self._defer_callbacks = False
        super()._invoke_callbacks()


@dataclass
class _TaskLife:
    context_id: str
    future: _ReplyFuture
    owner: Optional[TaskSettlementOwner] = None
    dispatched: bool = False

    def __getitem__(self, index):
        # Existing progress readers inspect the (context_id, future) pair.
        return (self.context_id, self.future)[index]

    @property
    def settled(self) -> Optional[protocol.TaskSettlement]:
        return self.future.settlement


class TaskSettlementOwner(Protocol):
    def decide_task(self, task_id: str, state: str, text: str, source: str) -> tuple[str, str]:
        """Propose an outcome without blocking, taking locks, doing I/O or calling the adapter.

        Core holds neither arbitration lock and may discard the proposal if another decision wins.
        """
        ...

    def task_settled(self, task_id: str, settlement: protocol.TaskSettlement) -> None:
        """Optional at runtime; post-commit notification, called outside core locks."""
        ...


class A2AAdapter(BasePlatformAdapter):
    """Inbound A2A server adapter."""

    # Keep owner discovery opt-in unavailable until compatibility qualification is complete.
    TASK_SETTLEMENT_API = 0
    wants_final_attribution = True
    _closing = False

    def __init__(self, config, **kwargs):
        super().__init__(config=config, platform=Platform("a2a"))
        extra = getattr(config, "extra", {}) or {}
        # Scope-aware: a secondary multiplex profile must not borrow the default profile's bridged
        # A2A_PORT (falls closed to the module default). advertised_toolsets is deliberately unscoped.
        # (advertised_toolsets has the same env-leak shape but is left unscoped here — see the "Scope note"
        # in this fix's PR description: open PR #98937 is actively rewriting this field's None-vs-empty-list
        # semantics.)
        self._security_context = security.A2ASecurityContext.capture()
        _port_env = _get_scoped_secret("A2A_PORT")
        self.port = int(_port_env or extra.get("port", _DEFAULT_PORT))
        self.host = self._security_context.resolve_bind_host()
        self.agent_name = _default_agent_name()
        configured_toolsets = list(extra.get("advertised_toolsets") or []) or _get_scoped_secret("A2A_ADVERTISED_TOOLSETS", "").split(",")
        self._advertised_toolsets = [t.strip() for t in configured_toolsets if str(t).strip()]
        self._active_profile = _active_profile_name()
        # Captured here (construction runs inside _profile_runtime_scope), not read at request time:
        # do_GET/do_POST run on ThreadingHTTPServer's per-connection OS threads, which never inherit
        # the profile scope contextvar (same class as A2A_PORT above).
        self._public_url = _get_scoped_secret("A2A_PUBLIC_URL", "").strip()
        # Push callbacks are checked and sent from those threads too; run them in this scope so the
        # shared SSRF guard reads this profile's allow_private_urls / fake_ip_ranges.
        self._scope_ctx = contextvars.copy_context()
        self._agents = self._load_served_agents(extra)
        self._httpd: Optional[ThreadingHTTPServer] = None
        self._server_thread: Optional[threading.Thread] = None
        self._watchdog_thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._watchdog_stop = threading.Event()
        # Per-adapter protocol state (not module-global).
        self.tasks, self._turns, self._rate_limiter = protocol.TaskStore(), protocol.TurnTracker(), protocol.RateLimiter()
        # FIFO is only for out-of-band sends, which have no producing message id.
        self._pending: dict[str, _TaskLife] = {}
        self._pending_order: dict[str, deque[str]] = {}
        # Request ownership outlives reply Futures and also covers synchronous profile forwards.
        self._active_tasks: set[str] = set()
        # Admission ids this process already forwarded; a resend of one is a retry, not a new turn.
        self._forwarded_inputs: OrderedDict[str, None] = OrderedDict()
        self._pending_lock = threading.Lock()
        self._closing = False

    @property
    def name(self) -> str:
        return "A2A"

    @property
    def authorization_is_upstream(self) -> bool:
        """Requests are authenticated in ``do_POST``; the gateway's A2A_ALLOWED_USERS list would
        otherwise reject peers (identity is a token-derived name or IP). Wrong credentials still 401.

        This is authorization delegated to the A2A bearer-token transport, not a fail-open: every request is
        401'd if the credential is wrong. Reported by kuangmi-bit (PR #41711 comment, Jun 27).
        """
        return True

    async def connect(self, **_kwargs) -> bool:
        # Capture the gateway loop so the HTTP thread can marshal events via run_coroutine_threadsafe.
        self._loop = asyncio.get_running_loop()
        try:
            self._httpd = _http_server_class(self.host)((self.host, self.port), A2ARequestHandler)
        except OSError as e:
            logger.error("A2A: could not bind %s:%s — %s", self.host, self.port, e)
            self._set_fatal_error("bind_failed", f"A2A bind failed: {e}", retryable=True)
            return False
        self._httpd.daemon_threads = True
        self._httpd.adapter = self  # type: ignore[attr-defined]
        with self._pending_lock:
            self._closing = False
        self._server_thread = _daemon_thread(self._httpd.serve_forever, "a2a-http")
        self._watchdog_stop.clear()  # disconnect sets it; reset for reconnection
        self._watchdog_thread = _daemon_thread(self._watchdog_loop, "a2a-watchdog")
        self._mark_connected()
        logger.info("A2A: serving Agent Card + JSON-RPC on http://%s:%s (%s) as %r; %d routed agent(s)", self.host, self.port,
                    "localhost-only" if self._security_context.localhost_only() else "REMOTE (bearer auth)", self.agent_name, len(self._agents))
        sec = self._security_context
        if sec.unusable_peer_tokens:
            logger.error("A2A: A2A_PEER_TOKENS is set but has no name:token pair (expected \"alice:tok1,bob:tok2\"); %s",
                         "only the shared A2A_BEARER_TOKEN is accepted." if sec.bearer_token
                         else "every request is refused (401) until it is fixed.")
        if sec.dispatch_fails_closed():
            logger.error("A2A: exposed on non-loopback bind %s with no A2A_TRUSTED_PEERS; every dispatch will be refused (403). "
                         "Set A2A_TRUSTED_PEERS, or A2A_ALLOW_ALL_USERS=true for a trusted network.", self.host)
        self._wire_plugin_handlers(None)  # plugin-registered native handlers
        return True

    async def disconnect(self) -> None:
        self._mark_disconnected()
        self._watchdog_stop.set()
        with self._pending_lock:
            self._closing = True
            pending = tuple(self._pending)
        if self._httpd is not None:
            with contextlib.suppress(Exception):
                self._httpd.shutdown()
                self._httpd.server_close()
            self._httpd = None
        # Fail any in-flight replies so blocked HTTP threads don't hang.
        for tid in pending:
            self.settle_task(tid, protocol.STATE_FAILED, "[agent shutting down]", source="shutdown")
            self._pop_pending(tid)
        with self._pending_lock:
            self._active_tasks.clear()

    def _watchdog_loop(self) -> None:
        """Background thread that fails orphaned tasks (keeps them queryable)."""
        while not self._watchdog_stop.wait(_WATCHDOG_INTERVAL):
            try:
                self._fail_orphans_once()
            except Exception:
                logger.debug("A2A: watchdog error", exc_info=True)

    def _fail_orphans_once(self) -> list[str]:
        """Fail stale tasks that no request still owns."""
        timeout = _orphan_timeout()
        cutoff = time.time() - timeout
        with self._pending_lock, self.tasks._lock:
            active_tasks = set(self._active_tasks)
            pending = set(self._pending)
            stale_pending = [tid for tid in pending - active_tasks
                             if (rec := self.tasks._scoped(tid)) and rec["created_at"] < cutoff]
        failed_pending = [tid for tid in stale_pending if self.settle_task(
            tid, protocol.STATE_FAILED, "[task orphaned — no reply produced]", source="orphan") is not None]
        failed = self.tasks.fail_orphans(timeout, exclude=active_tasks | pending)
        protocol.metrics.tasks_failed += len(failed)
        for tid in failed + failed_pending:
            logger.warning("A2A: orphaned task %s marked failed (timeout %gs)", tid, timeout)
        return failed + failed_pending

    def _load_served_agents(self, extra: dict) -> dict[str, dict]:
        """Served-agent routing from ``platforms.a2a.extra.agents`` (top-level ``a2a_served_agents``
        fallback for scripts/tests). Root/default always maps to the live gateway session."""
        raw = extra.get("agents") or extra.get("served_agents")
        if raw is None:
            try:
                from hermes_cli.config import load_config
                cfg = load_config() or {}
            except Exception:
                cfg = {}
            cfg = cfg if isinstance(cfg, dict) else {}
            raw = cfg.get("a2a_served_agents") or (cfg.get("a2a") or {}).get("served_agents")
        # Scope-aware like port: a secondary profile must not inherit A2A_AGENT_DESCRIPTION.
        default_desc = _get_scoped_secret("A2A_AGENT_DESCRIPTION", _DEFAULT_DESCRIPTION)
        agents: dict[str, dict] = {"": {
            "slug": "", "path": "", "tenant": "", "profile": self._active_profile, "local": True,
            "name": self.agent_name, "description": default_desc, "advertised_toolsets": self._advertised_toolsets,
        }}
        reserved = {"health", "metrics", ".well-known"}
        tenants: dict[str, str] = {}
        items = raw.items() if isinstance(raw, dict) else enumerate(raw or []) if isinstance(raw, list) else []
        for key, val in items:
            if not isinstance(val, dict):
                continue
            slug = _clean_slug(str(val.get("slug") or val.get("id") or key))
            if not slug:
                continue
            path_segment = _clean_slug(str(val.get("path") or slug))
            if not path_segment or path_segment in reserved:
                logger.warning("A2A: ignoring served agent %r with reserved/invalid path %r", slug, path_segment)
                continue
            profile = str(val.get("profile") or slug).strip()
            toolsets = val.get("advertised_toolsets") or val.get("toolsets") or val.get("capabilities") or []
            if isinstance(toolsets, str):
                toolsets = [t.strip() for t in toolsets.split(",") if t.strip()]
            tenant = str(val.get("tenant") or slug).strip()
            if tenant:
                if tenant in tenants:
                    logger.warning("A2A: ignoring served agent %r with duplicate tenant %r already used by %r",
                                   slug, tenant, tenants[tenant])
                    continue
                tenants[tenant] = slug
            agents[slug] = {
                "slug": slug, "path": "/" + path_segment, "tenant": tenant, "profile": profile or slug,
                "local": bool(val.get("local")) or profile in ("", "default", self._active_profile),
                "name": str(val.get("name") or f"Hermes {slug}"),
                "description": str(val.get("description") or f"Hermes profile '{profile or slug}' exposed over A2A."),
                "advertised_toolsets": list(toolsets or []),
                "timeout": int(val.get("timeout") or _reply_timeout()),
            }
        return agents

    def _base_url(self, public_url: Optional[str]) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host  # IPv6 literal
        return (public_url or "").strip() or f"http://{host}:{self.port}/"

    def _served_agent_summary(self, public_url: Optional[str] = None) -> list[dict]:
        base = self._base_url(public_url)
        return [{"slug": a["slug"] or "default", "name": a.get("name"), "url": _join_url(base, a.get("path", "")),
                 "tenant": a.get("tenant") or None, "profile": a.get("profile"), "local": bool(a.get("local"))}
                for a in self._agents.values()]

    def _route_for_path(self, raw_path: str) -> dict:
        path = urllib.parse.urlsplit(raw_path or "/").path or "/"
        # Longest prefix wins. Default/root agent is the fallback.
        for agent in sorted(self._agents.values(), key=lambda a: len(a.get("path", "")), reverse=True):
            if (prefix := agent.get("path", "") or "") and (path == prefix or path.startswith(prefix + "/")):
                return {"agent": agent, "subpath": path[len(prefix):] or "/"}
        return {"agent": self._agents[""], "subpath": path}

    def _route_for_request(self, raw_path: str, params: dict) -> dict:
        route = self._route_for_path(raw_path)
        agent = route["agent"]
        tenant = str((params or {}).get("tenant") or "")
        # If no URL prefix chose a non-default agent, allow v1.0 tenant routing.
        if agent.get("slug") == "" and tenant and (matches := [a for a in self._agents.values() if a.get("tenant") == tenant]):
            agent = matches[0]
            route = {"agent": agent, "subpath": route["subpath"]}
        expected = str(agent.get("tenant") or "")
        if tenant and expected and tenant != expected:
            return {"error": f"tenant {tenant!r} does not match routed agent {agent.get('slug') or 'default'}"}
        return route

    def _build_card(self, public_url: Optional[str] = None, agent: Optional[dict] = None) -> dict:
        # Per-request public URL beats the bind host so peers behind a reverse proxy can call back.
        agent = agent or self._agents[""]
        return protocol.build_agent_card(
            name=agent.get("name") or self.agent_name, url=_join_url(self._base_url(public_url), agent.get("path", "")),
            description=agent.get("description") or _DEFAULT_DESCRIPTION, skills=self._advertised_skills(agent),
            streaming=bool(agent.get("local", True)), push_notifications=True,
            auth_required=not self._security_context.localhost_only(), tenant=str(agent.get("tenant") or ""),
        )

    def _advertised_skills(self, agent: Optional[dict] = None) -> list[dict]:
        """Agent Card skills from the live tool registry, restricted by ``advertised_toolsets``;
        static fallback without a registry."""
        configured = (agent or {}).get("advertised_toolsets") if agent else self._advertised_toolsets
        try:
            from tools.registry import registry as tool_registry
            allowed = set(configured or []) or None
            mapping = {n: tool_registry.get_tool_names_for_toolset(n)
                       for n in tool_registry.get_registered_toolset_names() if allowed is None or n in allowed}
            if mapping:
                return protocol.skills_from_toolsets(mapping)
        except Exception:
            logger.debug("A2A: tool registry unavailable for Agent Card", exc_info=True)
        return protocol.skills_from_toolsets(configured or [])

    def _add_pending(self, task_id: str, context_id: str) -> Optional[_ReplyFuture]:
        # A pending lifetime always has a store row. Some direct callers register here.
        if self.tasks.get(task_id) is None:
            self.tasks.create(task_id, context_id, "")
        fut = _ReplyFuture()
        with self._pending_lock, self.tasks._lock:
            rec = self.tasks._scoped(task_id)
            if self._closing or rec is None or rec["state"] in protocol.SETTLEMENT_STATES:
                return None
            self._active_tasks.add(task_id)
            self._pending[task_id] = _TaskLife(context_id, fut)
            self._pending_order.setdefault(context_id, deque()).append(task_id)
        return fut

    def _activate_task(self, task_id: str) -> None:
        with self._pending_lock:
            self._active_tasks.add(task_id)

    _MAX_FORWARDED_INPUTS = 1000

    def _note_forwarded_input(self, input_id: str) -> bool:
        """Record a forwarded admission id; True when this process already sent it (a retry)."""
        with self._pending_lock:
            seen = input_id in self._forwarded_inputs
            self._forwarded_inputs[input_id] = None
            self._forwarded_inputs.move_to_end(input_id)
            while len(self._forwarded_inputs) > self._MAX_FORWARDED_INPUTS:
                self._forwarded_inputs.popitem(last=False)
        return seen

    def _forget_forwarded_input(self, input_id: Optional[str]) -> None:
        """Drop a fresh id a pre-admission guard refused, so its resend is refused again."""
        with self._pending_lock:
            self._forwarded_inputs.pop(input_id, None)

    def _pop_pending(self, task_id: str) -> None:
        with self._pending_lock:
            self._active_tasks.discard(task_id)
            entry = self._pending.pop(task_id, None)
            if entry is None:
                return
            order = self._pending_order.get(entry.context_id)
            if order and task_id in order:
                order.remove(task_id)
            if order is not None and not order:
                self._pending_order.pop(entry.context_id, None)

    @staticmethod
    def _normalize_outcome(state: str, text: str) -> tuple[str, str]:
        text = security.redact_outbound(text or "")
        stripped = text.lstrip()
        if state == protocol.STATE_COMPLETED and stripped.upper().startswith(protocol.INPUT_REQUIRED_MARKER):
            return protocol.STATE_INPUT_REQUIRED, stripped[len(protocol.INPUT_REQUIRED_MARKER):].strip()
        return state, text

    def claim_task_settlement(self, task_id: str, owner: TaskSettlementOwner, *, exclusive: bool = False) -> bool:
        """Claim a pending task before it is dispatched to the gateway."""
        with self._pending_lock:
            life = self._pending.get(task_id)
            if (owner is None or self._closing or life is None or life.dispatched or life.owner is not None
                    or life.future.done()):
                return False
            if exclusive and any(
                tid != task_id and not self._pending[tid].future.done()
                for tid in self._pending_order.get(life.context_id, ())
            ):
                return False
            life.owner = owner
            return True

    def _owner_outcome(self, owner: TaskSettlementOwner, task_id: str, state: str,
                       text: str, source: str) -> tuple[str, str]:
        try:
            result = owner.decide_task(task_id, state, text, source)
            if (isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], str)
                    and result[0] in protocol.SETTLEMENT_STATES and isinstance(result[1], str)):
                if result == (state, text):
                    return state, text
                return self._normalize_outcome(*result)
        except Exception:
            logger.warning("A2A: settlement owner decision failed for task %s", task_id, exc_info=True)
        return protocol.STATE_FAILED, "[task settlement owner failed]"

    def settle_task(self, task_id: str, state: str, text: str, *, source: str,
                    artifacts: tuple = (), require_context_quiet: bool = False,
                    decided_by: Optional[TaskSettlementOwner] = None) -> Optional[protocol.TaskSettlement]:
        """Commit one exact-task outcome, or return None if it lost arbitration."""
        if source not in protocol.SETTLEMENT_SOURCES or state not in protocol.SETTLEMENT_STATES:
            return None
        hard = source in protocol.HARD_SOURCES
        if hard and state in (protocol.STATE_COMPLETED, protocol.STATE_INPUT_REQUIRED):
            return None
        state, text = self._normalize_outcome(state, text)
        while True:
            with self._pending_lock:
                life = self._pending.get(task_id)
                if life is None or life.future.done():
                    return None
                owner = life.owner
                if decided_by is not None and decided_by is not owner:
                    return None
            result = (state, text)
            if owner is not None and decided_by is None:
                result = self._owner_outcome(owner, task_id, state, text, source)
                if hard and result[0] in (protocol.STATE_COMPLETED, protocol.STATE_INPUT_REQUIRED):
                    result = (state, text)
            decision = protocol.TaskSettlement(task_id, *result, source, artifacts)
            future = life.future
            with self._pending_lock:
                if self._pending.get(task_id) is not life or life.settled is not None:
                    return None
                if life.owner is not owner:
                    continue  # Intake claimed this lifetime while the proposal was prepared.
                # Prevent direct Future cancellation from racing the atomic publication.
                with self.tasks._lock, future._condition:
                    if future.done():
                        return None
                    # Keep the push record through this request even if retention evicts it at commit.
                    record = self.tasks._scoped(task_id)
                    watchers = self.tasks._commit_settlement_locked(decision, require_context_quiet=require_context_quiet)
                    if watchers is None:
                        return None
                    future._push_record = record
                    future.settlement = decision
                    future._defer_callbacks = True
                    future.set_result((decision.state, decision.text))
                break
        future._publish_callbacks()
        self._notify_watchers(watchers, decision)
        if owner is not None:
            try:
                notify = getattr(owner, "task_settled", None)
                if notify is not None:
                    notify(task_id, decision)
            except Exception:
                logger.warning("A2A: settlement owner notification failed for task %s", task_id, exc_info=True)
        return decision

    @staticmethod
    def _notify_watchers(watchers: Sequence[Future], decision: protocol.TaskSettlement) -> None:
        for future in watchers:
            with contextlib.suppress(InvalidStateError):
                future.set_result((decision.state, decision.text))

    def _resolve_task(self, task_id: str, state: str, text: str, *, source: str = "processing_complete") -> bool:
        """Compatibility shim for callers resolving an exact task (no core lock held)."""
        return self.settle_task(task_id, state, text, source=source) is not None

    def _settle_without_waiter(self, task_id: str, state: str, text: str, *, source: str,
                               finished_future: Optional[_ReplyFuture] = None) -> Optional[protocol.TaskSettlement]:
        """Commit a store-only outcome, including an already resolved legacy Future."""
        decision = protocol.TaskSettlement(task_id, state, text, source)
        with self._pending_lock, self.tasks._lock:
            if (life := self._pending.get(task_id)) is not None:
                if (life.future is not finished_future or not life.future.done()
                        or life.settled is not None or life.owner is not None):
                    return None
            watchers = self.tasks._commit_settlement_locked(decision)
            if watchers is None:
                return None
        self._notify_watchers(watchers, decision)
        return decision

    def _scope_for_agent(self, agent: Optional[dict]) -> tuple[str, str]:
        return tuple(str((agent or self._agents[""]).get(k) or "") for k in ("slug", "tenant"))

    def _end_task(self, rec: dict, state: str, text: str, stored_reply: str = "") -> tuple[dict, None]:
        """Complete a task immediately (rejected / not ready) and build its terminal Task."""
        task_id = rec["task_id"]
        if self._settle_without_waiter(task_id, state, stored_reply, source="processing_complete") is None:
            if stored := self.tasks.get(task_id):
                return protocol.TaskStore.to_task(stored), None
        protocol.metrics.tasks_failed += state == protocol.STATE_FAILED
        return protocol.build_task(task_id, rec["context_id"], state, text, created_at=rec["created_iso"]), None

    def _prepare_task(self, params: dict, peer: str, agent: Optional[dict] = None) -> tuple[Optional[dict], Optional[dict]]:
        """Validate, register, and dispatch an inbound message (HTTP worker thread). Returns
        (terminal_task, None) when it ends immediately, else (None, pending) with the future to wait on."""
        agent = agent or self._agents[""]
        text = protocol.extract_text(params)
        forwarded = not agent.get("local", True)
        message_id = protocol.extract_message_id(params) if forwarded else ""
        context_id = protocol.extract_context_id(params)
        if not context_id:
            # A retry of a first send repeats the messageId and omits the contextId it never received.
            scope = "\0".join((*self._scope_for_agent(agent), peer))
            context_id = protocol.message_context_id(scope, message_id) if message_id else protocol.new_context_id()
        # A retry after a timeout must find its accepted work, not queue a second turn.
        input_id = ("a2a-msg:" + hashlib.sha256(f"{context_id}\0{message_id}".encode()).hexdigest()
                    if message_id else None)
        # The process LRU answers concurrent resends atomically; the durable context log answers
        # one whose id the LRU evicted or a restart forgot.
        retry = input_id is not None and (self._note_forwarded_input(input_id)
                                          or protocol.logged_input(context_id, input_id))
        task_id = protocol.new_task_id()
        # The owner answers a resend from the accepted admission; it is not another turn of the loop.
        turn = 0 if retry else self._turns.track(context_id)
        max_turns = protocol.max_pingpong_turns()
        rec = self.tasks.create(task_id, context_id, peer, *self._scope_for_agent(agent),
                                input_id=(input_id or task_id) if forwarded else "")
        if not retry and (turn > max_turns or not text):
            self._forget_forwarded_input(input_id)
        if turn > max_turns:
            protocol.metrics.anti_loop_triggers += 1
            logger.warning("A2A: anti-loop triggered for context %s (turn %d > %d)", context_id, turn, max_turns)
            return self._end_task(rec, protocol.STATE_REJECTED, f"Anti-loop protection: context {context_id} exceeded "
                                  f"{max_turns} turns. Start a new context or increase A2A_MAX_PINGPONG_TURNS.")
        if not text:
            return self._end_task(rec, protocol.STATE_REJECTED, "Empty task — nothing to do.")
        framed = security.wrap_inbound(peer, text)
        security.audit("inbound", peer, task_id, text)
        if not retry:
            protocol.persist_message(context_id, "user", text, task_id, input_id=input_id or "")
            protocol.metrics.inbound_total += 1
        self._register_inline_push(task_id, params, agent=agent)
        if forwarded:
            self._activate_task(task_id)
            try:
                reply, state = self._forward_to_profile(agent, peer, context_id, framed, input_id=input_id or task_id)
                decision = self._settle_without_waiter(task_id, state, reply, source="processing_complete")
                if decision is not None:
                    state, reply = decision.state, decision.text
                elif stored := self.tasks.get(task_id):
                    state, reply = stored["state"], stored["reply"]
                self._record_outcome(task_id, context_id, peer, state, reply)
                return protocol.build_task(task_id, context_id, state, reply, created_at=rec["created_iso"]), None
            finally:
                self._pop_pending(task_id)
        if self._loop is None or self._message_handler is None:
            return self._end_task(rec, protocol.STATE_FAILED, "Agent gateway not ready to accept A2A tasks.")
        fut = self._add_pending(task_id, context_id)
        if fut is None:
            return self._end_task(rec, protocol.STATE_FAILED, "[agent shutting down]")
        pending = {"task_id": task_id, "context_id": context_id, "peer": peer, "future": fut,
                   "created_iso": rec["created_iso"], "started": time.time()}
        event = MessageEvent(text=framed, message_type=MessageType.TEXT, message_id=task_id,
                             source=self.build_source(chat_id=context_id, chat_name=f"a2a:{peer}", chat_type="dm", user_id=peer, user_name=peer))
        dispatch = None
        try:
            dispatch = self.handle_message(event)
            with self._pending_lock:
                life = self._pending.get(task_id)
                if not self._closing and life is not None and not fut.done():
                    life.dispatched = True
                    ready = True
                else:
                    ready = False
            if ready:
                asyncio.run_coroutine_threadsafe(dispatch, self._loop)
            else:
                dispatch.close()
        except Exception as e:
            if dispatch is not None:
                dispatch.close()
            self.settle_task(task_id, protocol.STATE_FAILED, f"Dispatch failed: {e}", source="processing_complete")
            state, reply = self._finalize_task(pending, protocol.STATE_FAILED, "[agent dispatch failed]")
            return self._build_reply_task(pending, state, reply), None
        self.tasks.set_state(task_id, protocol.STATE_WORKING)
        return None, pending

    def _forward_to_profile(self, agent: dict, peer: str, context_id: str, framed_text: str,
                            *, input_id: Optional[str] = None) -> tuple[str, str]:
        """Forward to the destination owner; never open its canonical database here."""
        from gateway.session_a2a import forward_to_owner
        profile = str(agent.get("profile") or agent.get("slug") or "").strip()
        home = _profile_home(profile)
        if not home:
            return "[profile unavailable]", protocol.STATE_FAILED
        try:
            receipt = asyncio.run(forward_to_owner(
                home, agent=str(agent.get("slug") or profile or "agent"),
                tenant=str(agent.get("tenant") or ""), peer=peer, context_id=context_id,
                input_id=input_id or protocol.new_task_id(), text=framed_text,
                timeout=int(agent.get("timeout") or _reply_timeout())))
        except TimeoutError:
            return "[profile reply unverified; accepted work was not cancelled]", protocol.STATE_FAILED
        except Exception as exc:
            # Boundary for a network peer: the full error stays in the local log, the reply is redacted.
            logger.warning("A2A: dispatch to profile %r unverified", profile, exc_info=True)
            return security.redact_outbound(f"Profile dispatch unverified: {exc}"), protocol.STATE_FAILED
        result = receipt.get('result') or {}
        completed = receipt.get('outcome') == 'completed' and not result.get('failed')
        return (security.redact_outbound(result.get('final_response') or ''),
                protocol.STATE_COMPLETED if completed else protocol.STATE_FAILED)

    def _record_outcome(self, task_id: str, context_id: str, peer: str, state: str, reply: str,
                        started: Optional[float] = None, *, artifacts: tuple = (), push_record: Optional[dict] = None) -> None:
        """Persist, audit and count a settled task, then fire its push callback."""
        protocol.persist_message(context_id, "agent", reply, task_id)
        security.audit("outbound", peer, task_id, reply)
        m = protocol.metrics
        if state in (protocol.STATE_COMPLETED, protocol.STATE_INPUT_REQUIRED):
            m.outbound_total, m.tasks_completed = m.outbound_total + 1, m.tasks_completed + 1
            if started is not None:
                m.record_latency(time.time() - started)
        else:
            m.tasks_failed += 1
        with self._wire_artifact_snapshot(task_id, context_id, artifacts, push_record):
            self._send_push_notification(task_id, context_id, reply, state)

    @staticmethod
    @contextlib.contextmanager
    def _wire_artifact_snapshot(task_id: str, context_id: str, artifacts: tuple, push_record: Optional[dict] = None):
        # Preserve the old transport hook signatures without depending on retention for an in-flight reply.
        token = _wire_snapshot.set(_WireSnapshot(task_id, context_id, artifacts, push_record))
        try:
            yield
        finally:
            _wire_snapshot.reset(token)

    @staticmethod
    def _matching_wire_snapshot(task_id: str, context_id: str) -> Optional[_WireSnapshot]:
        snapshot = _wire_snapshot.get()
        if snapshot is not None and (snapshot.task_id, snapshot.context_id) == (task_id, context_id):
            return snapshot
        return None

    def _wire_reply_artifacts(self, task_id: str, context_id: str) -> tuple:
        if (record := self.tasks.get(task_id)) is not None:
            return tuple(record.get("settled_artifacts", ())) if record["context_id"] == context_id else ()
        if snapshot := self._matching_wire_snapshot(task_id, context_id):
            return snapshot.artifacts
        return ()

    @staticmethod
    def _reply_artifacts(pending: dict) -> tuple:
        if decision := pending["future"].settlement:
            return decision.artifacts
        return ()

    def _build_reply_task(self, pending: dict, state: str, reply: str) -> dict:
        return protocol.build_task(pending["task_id"], pending["context_id"], state, reply,
                                   created_at=pending["created_iso"], artifacts=self._reply_artifacts(pending))

    def _finalize_task(self, pending: dict, state: str, reply: str) -> tuple[str, str]:
        """Record the winning outcome and retire the request's lifetime."""
        task_id, context_id, peer = pending["task_id"], pending["context_id"], pending["peer"]
        future = pending["future"]
        try:
            if (decision := future.settlement) is not None:
                state, reply = decision.state, decision.text
            else:
                # A directly resolved legacy Future has no decision. Never override a store winner.
                state, reply = self._normalize_outcome(state, reply)
                legacy = self._settle_without_waiter(task_id, state, reply, source="processing_complete", finished_future=future)
                if legacy is not None:
                    state, reply = legacy.state, legacy.text
                elif (record := self.tasks.get(task_id)) is not None:
                    state, reply = record["state"], record["reply"]
            self._record_outcome(task_id, context_id, peer, state, reply, started=pending["started"],
                                 artifacts=self._reply_artifacts(pending), push_record=future._push_record)
            return state, reply
        finally:
            future._push_record = None
            self._pop_pending(task_id)

    @staticmethod
    def _await_future(fut: Future, deadline: float, keepalive, on_timeout: tuple[str, str]) -> tuple[str, str]:
        """Block until ``fut`` resolves or ``deadline`` passes (-> ``on_timeout``). ``keepalive`` runs
        every _SSE_KEEPALIVE seconds while waiting; if it raises, the client is gone and we stop."""
        while True:
            remaining = max(0.0, deadline - time.time())
            try:
                return fut.result(timeout=min(_SSE_KEEPALIVE, remaining) if keepalive else remaining)
            except FuturesTimeout:
                if time.time() >= deadline:
                    return on_timeout
                if keepalive:
                    try:
                        keepalive()
                    except Exception:
                        return (protocol.STATE_FAILED, "[client disconnected]")
            except Exception:
                return on_timeout

    def _await_reply(self, pending: dict, keepalive=None) -> tuple[str, str]:
        future = pending["future"]
        state, text = self._await_future(future, pending["started"] + _reply_timeout(), keepalive,
                                         (protocol.STATE_FAILED, "[agent did not reply in time]"))
        if not future.done():
            source = "disconnect" if text == "[client disconnected]" else "timeout"
            self.settle_task(pending["task_id"], state, text, source=source)
        if (decision := future.settlement) is not None:
            return decision.state, decision.text
        if future.done() and not future.cancelled() and future.exception() is None:
            return future.result()
        return state, text

    def _rpc_message_send(self, req_id: Any, params: dict, peer: str, agent: Optional[dict] = None, v1_response: bool = False) -> dict:
        task, pending = self._prepare_task(params, peer, agent=agent)
        if task is None:
            state, reply = self._finalize_task(pending, *self._await_reply(pending))
            task = self._build_reply_task(pending, state, reply)
        return _ok(req_id, protocol.send_message_response(task) if v1_response else task)

    @staticmethod
    def _sse_headers(handler) -> None:
        handler.send_response(200)
        for k, v in (("Content-Type", "text/event-stream"), ("Cache-Control", "no-cache")):
            handler.send_header(k, v)
        handler.end_headers()
        handler.close_connection = True  # v1.0: stream closure signals the terminal state

    @staticmethod
    def _sse_write(handler, chunk: str) -> None:
        handler.wfile.write(chunk.encode("utf-8"))
        handler.wfile.flush()

    @classmethod
    def _keepalive(cls, handler):
        return lambda: cls._sse_write(handler, ": keepalive\n\n")

    def _emit_terminal(self, handler, task_id: str, context_id: str, state: str, reply: str, req_id: Any = None) -> None:
        """Emit the final artifact/status events and the closure marker. ``req_id`` threads into the
        JSON-RPC SSE envelope (§9.4)."""
        completed = bool(reply) and state == protocol.STATE_COMPLETED
        artifacts = self._wire_reply_artifacts(task_id, context_id) if state == protocol.STATE_COMPLETED else ()
        if artifacts:
            rendered = protocol.build_task(task_id, context_id, state, reply, artifacts=artifacts)
            events = [protocol.artifact_update(task_id, context_id, artifact=artifact)
                      for artifact in rendered.get("artifacts", ())]
        else:
            events = [protocol.artifact_update(task_id, context_id, reply)] if completed else []
        events.append(protocol.status_update(task_id, context_id, state, "" if completed else reply))
        for ev in events:
            self._sse_write(handler, protocol.sse_data(ev, req_id))
        self._sse_write(handler, protocol.sse_done())

    def _rpc_message_stream(self, handler, req_id: Any, params: dict, peer: str, agent: Optional[dict] = None) -> None:
        """message/stream as an SSE response of JSON-RPC-wrapped StreamResponse events (§9.4)."""
        protocol.metrics.streams_started += 1
        self._sse_headers(handler)
        pending = None
        try:
            terminal, pending = self._prepare_task(params, peer, agent=agent)
            if terminal is not None:
                with self._wire_artifact_snapshot(terminal["id"], terminal["contextId"], tuple(terminal.get("artifacts", ()))):
                    return self._emit_terminal(handler, terminal["id"], terminal["contextId"], terminal["status"]["state"],
                                               protocol.extract_text(terminal.get("status", {}).get("message", {}) or {}), req_id=req_id)
            task_id, context_id = pending["task_id"], pending["context_id"]
            submitted = protocol.build_task(task_id, context_id, protocol.STATE_SUBMITTED, created_at=pending["created_iso"])
            self._sse_write(handler, protocol.sse_data(protocol.stream_task(submitted), req_id))
            self._sse_write(handler, protocol.sse_data(protocol.status_update(task_id, context_id, protocol.STATE_WORKING), req_id))
            state, reply = self._finalize_task(pending, *self._await_reply(pending, keepalive=self._keepalive(handler)))
            artifacts = self._reply_artifacts(pending)
            pending = None
            with self._wire_artifact_snapshot(task_id, context_id, artifacts):
                self._emit_terminal(handler, task_id, context_id, state, reply, req_id=req_id)
        except (BrokenPipeError, ConnectionResetError):
            if pending is not None:
                self.settle_task(pending["task_id"], protocol.STATE_FAILED, "[client disconnected]", source="disconnect")
                self._finalize_task(pending, protocol.STATE_FAILED, "[client disconnected]")
            logger.debug("A2A: stream client disconnected")

    def _rpc_tasks_subscribe(self, handler, req_id: Any, params: dict, agent: Optional[dict] = None) -> None:
        """Reconnect to an existing task's stream (v1.0 SubscribeToTask)."""
        task_id, rec, error = self._find_task(req_id, params, agent)
        if error:
            return handler._json(200, error)
        self._sse_headers(handler)
        try:
            if (fut := self.tasks.watch(task_id, *self._scope_for_agent(agent))) is None:
                return self._sse_write(handler, protocol.sse_done())
            state, reply = self._await_future(fut, time.time() + _reply_timeout(), self._keepalive(handler),
                                              (rec["state"], rec.get("reply", "")))
            with self._wire_artifact_snapshot(task_id, rec["context_id"], fut.artifacts):
                self._emit_terminal(handler, task_id, rec["context_id"], state, reply, req_id=req_id)
        except (BrokenPipeError, ConnectionResetError):
            logger.debug("A2A: subscribe client disconnected")

    def _find_task(self, req_id: Any, params: dict, agent: Optional[dict]) -> tuple[str, Optional[dict], Optional[dict]]:
        """(task_id, record, None) for a visible task, else (task_id, None, jsonrpc_error)."""
        task_id = str(params.get("taskId") or params.get("id") or "")
        rec = self.tasks.get(task_id, *self._scope_for_agent(agent))
        return task_id, rec, None if rec else _err(req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}")

    def _rpc_tasks_get(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        _task_id, rec, error = self._find_task(req_id, params, agent)
        return error or _ok(req_id, protocol.TaskStore.to_task(rec))

    def _rpc_tasks_list(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        offset = _to_int(params.get("pageToken") or 0, 0)
        page_size = _to_int(params.get("pageSize") or 50, 50)
        agent_slug, tenant = self._scope_for_agent(agent)
        recs, next_offset, total = self.tasks.list(
            context_id=str(params.get("contextId") or ""), state=str(params.get("status") or params.get("state") or ""),
            page_size=page_size, offset=max(0, offset), agent_slug=agent_slug, tenant=tenant, with_total=True)
        include_artifacts = bool(params.get("includeArtifacts", False))
        return _ok(req_id, {"tasks": [protocol.TaskStore.to_task(r, include_artifacts=include_artifacts) for r in recs],
                            "nextPageToken": str(next_offset) if next_offset else "",
                            "pageSize": max(1, min(page_size, 100)), "totalSize": total})

    def _rpc_tasks_cancel(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        task_id, rec, error = self._find_task(req_id, params, agent)
        if error:
            return error
        proposal = (task_id, protocol.STATE_CANCELED, "")
        decision = (self._settle_without_waiter(*proposal, source="cancel")
                    or self.settle_task(*proposal, source="cancel"))
        if decision is None:
            current = self.tasks.get(task_id, *self._scope_for_agent(agent)) or rec
            return _err(req_id, protocol.ERR_TASK_NOT_CANCELABLE, f"task {task_id} already {current['state']}")
        self._turns.reset(rec["context_id"])
        return _ok(req_id, protocol.build_task(task_id, rec["context_id"], decision.state, decision.text,
                                             created_at=rec["created_iso"]))

    def _register_inline_push(self, task_id: str, params: dict, agent: Optional[dict] = None) -> None:
        """v1.0: message/send can carry configuration.taskPushNotificationConfig."""
        cfg = (params.get("configuration") or {}).get("taskPushNotificationConfig") or {}
        url = (cfg.get("url") or (cfg.get("pushNotificationConfig") or {}).get("url") or "") if isinstance(cfg, dict) else ""
        if url:
            self.tasks.set_push_config(task_id, str(url), *self._scope_for_agent(agent))

    def _rpc_push_config_create(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        task_id = str(params.get("taskId") or "")
        url = str((params.get("pushNotificationConfig") or params.get("config") or {}).get("url") or "")
        if not task_id or not url:
            return _err(req_id, protocol.ERR_INVALID_PARAMS, "taskId and pushNotificationConfig.url required")
        stored = self.tasks.set_push_config(task_id, url, *self._scope_for_agent(agent))
        return _ok(req_id, stored) if stored is not None else _err(req_id, protocol.ERR_TASK_NOT_FOUND, f"task not found: {task_id}")

    def _push_config_op(self, req_id: Any, params: dict, agent: Optional[dict], op, render) -> dict:
        """Shared get/list/delete: ``op(task_id, config_id, slug, tenant)`` falsy => not found."""
        task_id = str(params.get("taskId") or "")
        if not task_id:
            return _err(req_id, protocol.ERR_INVALID_PARAMS, "taskId required")
        found = op(task_id, str(params.get("id") or params.get("configId") or ""), *self._scope_for_agent(agent))
        return _ok(req_id, render(found)) if found else _err(req_id, protocol.ERR_TASK_NOT_FOUND, f"push config not found for task: {task_id}")

    def _rpc_push_config_get(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        return self._push_config_op(req_id, params, agent, self.tasks.get_push_config, lambda cfg: cfg)

    def _rpc_push_config_list(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        # An empty list is a valid (non-error) result, hence the ``or [[]]`` sentinel through the shared op.
        return self._push_config_op(req_id, params, agent, lambda tid, _cid, *scope: self.tasks.list_push_configs(tid, *scope) or [[]],
                                    lambda found: {"configs": [c for c in found if c], "nextPageToken": ""})

    def _rpc_push_config_delete(self, req_id: Any, params: dict, agent: Optional[dict] = None) -> dict:
        return self._push_config_op(req_id, params, agent, self.tasks.delete_push_config, lambda _: {"deleted": True})

    def _send_push_notification(self, task_id: str, context_id: str, reply: str, state: str) -> None:
        """POST a v1.0 StreamResponse payload to the task's registered callback (SSRF-checked URL)."""
        def fail(msg: str, *args) -> None:
            protocol.metrics.push_failed += 1
            logger.warning("A2A: push notification for task %s " + msg, task_id, *args)

        callback_url = self.tasks.pop_push_url(task_id)
        if not callback_url and (snapshot := self._matching_wire_snapshot(task_id, context_id)) is not None:
            # An evicted record still carries its last config, including any prior delete or consume.
            with self.tasks._lock:
                if (record := snapshot.push_record) is not None and self.tasks._scoped(task_id) is None:
                    callback_url, record["push_url"] = record["push_url"], ""
        if not callback_url:
            return
        scope, localhost_mode = self._scope_ctx.copy(), self._security_context.localhost_only()
        if not scope.run(security.is_safe_callback_url, callback_url, localhost_mode=localhost_mode):
            return fail("blocked — unsafe callback URL: %s", callback_url)
        artifacts = self._wire_reply_artifacts(task_id, context_id) if state == protocol.STATE_COMPLETED else ()
        if artifacts:
            payload = protocol.stream_task(protocol.build_task(task_id, context_id, state, reply, artifacts=artifacts))
        else:
            payload = protocol.status_update(task_id, context_id, state, (reply or "")[:2000])
        headers = {"Content-Type": "application/json"}
        if signature := self._security_context.sign_push_payload(payload):
            headers["X-A2A-Signature"] = signature
        try:
            status = scope.run(security.post_callback, callback_url, json.dumps(payload).encode("utf-8"), headers,
                               localhost_mode=localhost_mode)
        except Exception as e:
            return fail("failed: %s", e)
        if not 200 <= status < 300:
            return fail("got HTTP %d", status)
        protocol.metrics.push_sent += 1
        logger.debug("A2A: push notification sent for task %s", task_id)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[dict[str, Any]] = None):
        """Settle the producing task; only unattributed finals may use the context FIFO."""
        metadata = metadata or {}
        if not metadata.get("notify"):
            logger.debug("A2A: ignoring non-final send for context %s", chat_id)
        else:
            with self._pending_lock:
                if "final_for_message_id" in metadata:
                    tid = metadata["final_for_message_id"]
                    life = self._pending.get(tid) if isinstance(tid, str) else None
                    candidates = (tid,) if life is not None and life.context_id == chat_id else ()
                else:
                    candidates = tuple(self._pending_order.get(chat_id, ()))
            if not any(self.settle_task(tid, protocol.STATE_COMPLETED, content, source="final_send")
                       for tid in candidates):
                logger.debug("A2A: final for context %s had no eligible waiter", chat_id)
        return SendResult(success=True, message_id=str(int(time.time() * 1000)))

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        return None

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        return {"name": f"a2a:{chat_id}", "type": "dm"}

    async def on_processing_complete(self, event: MessageEvent, outcome: ProcessingOutcome) -> None:
        """Resolve the task future when processing ends without a reply send (failures,
        cancellations, empty runs, or a reply the gateway already streamed to the user) so the
        HTTP thread returns promptly."""
        task_id = str(getattr(event, "message_id", "") or "")
        chain = getattr(event, "queued_chain_message_ids", ())
        # A streamed response may have no separate final send. Never copy its text to other tasks.
        streamed = getattr(event, "_streamed_final_response", "")
        streamed_for = getattr(event, "ledger_message_id", None) or task_id
        for tid in dict.fromkeys((task_id, *chain)):
            if tid:
                default = (protocol.STATE_COMPLETED, streamed if tid == streamed_for and isinstance(streamed, str) else "")
                state, text = {
                    ProcessingOutcome.FAILURE: (protocol.STATE_FAILED, "[agent processing failed]"),
                    ProcessingOutcome.CANCELLED: (protocol.STATE_CANCELED, ""),
                }.get(outcome, default)
                self.settle_task(tid, state, text, source="processing_complete")
