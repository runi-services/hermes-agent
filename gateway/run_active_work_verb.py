"""``active-work`` control verb: what a stop/restart of this gateway would interrupt, answered live.

``gateway_state.json`` names each unit only while draining and its ``active_agents`` total leaves out
async delegations, so a CLI asking "may I stop this gateway?" could not see a background subagent
that ``stop()`` interrupts (``agent.subagents.background.interrupt_all``). The verb answers from the
running process instead: the same units the drain report publishes, every live delegation included.
"""

from __future__ import annotations

import os
import threading
from typing import Any, Callable


def _api_work(runner):
    from gateway.config import Platform
    adapter = getattr(runner, "adapters", {}).get(Platform.API_SERVER)
    return getattr(adapter, "_profile_api_work", None)


def _profile_units(runner, profile: str, units: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """What an ``unserve-profile`` of *profile* stops (``stop_authority_work``): its chat turns (session
    keys in its namespace) plus its authority's managed turns and cron runs. Delegations survive it."""
    from gateway.session import _session_key_namespace

    prefix = _session_key_namespace(profile) + ":"
    mine = [u for u in units if u.get("kind") == "chat" and str(u.get("session") or "").startswith(prefix)]
    home = (getattr(runner, "_served_profile_homes", None) or {}).get(profile)
    registry = getattr(runner, "session_authorities", None)
    authority = registry.for_home(home) if registry is not None and home is not None else None
    if registry is None and (single := getattr(runner, "session_authority", None)) is not None:
        from gateway.session_authorities import served_profile_name
        if served_profile_name(single.profile_id) == profile:
            authority = single
    from gateway.session_runtime_workers import managed_worker_units, mutation_tasks, side_agents

    work = _api_work(runner)
    if work is not None:
        mine.extend({"kind": "api", "pid": os.getpid()} for _ in range(work.count(profile)))
        # A cancelled observer leaves its shielded commit and canonical FIFO alive. When
        # the request ledger goes quiet, keep a busy sentinel until both have settled.
        if registry is not None and home is None:
            # Launch and newly attached slots can precede the served-home map.
            from gateway.session_authorities import local_bots
            owners = [bot for bot in local_bots(runner) if bot.name == profile]
            if len(owners) == 1 and not owners[0].problem:
                authority = owners[0].authority
        if registry is not None and authority is None:
            mine.append({"kind": "authority_unavailable", "pid": os.getpid()})
        if not mine and authority is not None:
            from gateway.session_persistence import authority_persistence
            if mutation_tasks(authority) or authority_persistence(authority).admissions.has_pending(
                statuses=frozenset({"queued", "started", "unknown"})
            ):
                mine.append({"kind": "admission", "pid": os.getpid()})
    crons = len(getattr(authority, "_cron_cancellations", None) or {})
    sides = len(side_agents(authority)) if authority is not None else 0
    pid = os.getpid()
    return (mine + managed_worker_units(authority) + [{"kind": "cron", "job_id": "?", "pid": pid}] * crons
            + [{"kind": "side_agent", "pid": pid}] * sides)


def active_work_verb(runner, loop) -> Callable[[dict[str, Any]], dict[str, Any]]:
    """Handler for the control socket: runs on its executor thread, reads the runner on the loop."""

    def _handler(params: dict[str, Any]) -> dict[str, Any]:
        profile = params.get("profile")
        scoped = isinstance(profile, str) and bool(profile)
        box: list[dict[str, Any]] = []
        done = threading.Event()

        def _collect() -> None:
            # Everything that reads live authority state runs here, on the loop: a read on the socket
            # thread can race a worker being added and raise, and an error reads as "no work".
            try:
                from gateway.session_runtime_workers import annotate_waiting_prompts
                units = annotate_waiting_prompts(runner, list(runner._describe_active_work()))  # delegations included (restart_when_idle)
                if scoped:
                    units = _profile_units(runner, profile, units)
                    work = _api_work(runner)
                    # Missing support or a read of zero without closed admission is not a drain.
                    admission = "unavailable" if work is None else ("closed" if profile in work.closed else "open")
                    box.append({"active_agents": len(units), "active_work": units, "profile": profile,
                                "api_admission": admission})
                else:
                    box.append({"active_agents": runner._active_work_count(), "active_work": units})
            finally:
                done.set()

        loop.call_soon_threadsafe(_collect)
        if not done.wait(timeout=5.0) or not box:
            raise RuntimeError("active-work: the gateway loop did not answer")
        return {**box[0], "pid": os.getpid()}

    return _handler
