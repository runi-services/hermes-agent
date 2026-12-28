"""A shared listener must not report a quiet profile while its API work is live."""
import asyncio
import threading
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path

from gateway.control_socket import GatewayControlServer, query_gateway_control
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from gateway.platforms import api_server_profile_work as work
from gateway.config import Platform, PlatformConfig
from gateway.platforms.api_server import APIServerAdapter, _admit_api_agent_request
from gateway.run_active_work_verb import active_work_verb
from tests.gateway.restart_test_helpers import make_restart_runner
from tests.gateway.test_api_server_active_work_drain import _parked_agent


@asynccontextmanager
async def control(query):
    with tempfile.TemporaryDirectory() as root:
        server = GatewayControlServer(Path(root), verb_handlers={"active-work": query})
        try:
            assert await server.start()
            yield Path(root)
        finally:
            await server.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("running_first", [False, True])
async def test_pending_upload_and_running_turn_belong_only_to_routed_profile(running_first):
    loop = asyncio.get_running_loop()
    runner, _ = make_restart_runner()
    adapter = APIServerAdapter(PlatformConfig(enabled=True))
    runner.adapters = {Platform.API_SERVER: adapter}
    query = active_work_verb(runner, loop)
    upload, received, started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    release = threading.Event()
    agent = _parked_agent(loop, started, release)

    async def count(profile):
        reply = await asyncio.to_thread(query_gateway_control, home, "active-work", params={"profile": profile})
        assert reply is not None
        assert reply["api_admission"] == ("closed" if profile in adapter._profile_api_work.closed else "open")
        assert reply["profile"] == profile
        assert reply["active_agents"] == len(reply["active_work"])
        return reply["active_agents"]

    async def chunked():
        yield b"first"
        await upload.wait()
        yield b"last"

    @_admit_api_agent_request
    async def turn(self, request):
        if request.query.get("pending"):
            received.set()
            await request.read()
        elif not request.query.get("quick"):
            await self._run_agent(user_message="test", conversation_history=[], session_id="sample")
        return web.Response(text="done")

    app = web.Application(middlewares=[adapter._make_profile_prefix_middleware()])
    async def dispatch(request):
        return await turn(adapter, request)

    app.router.add_post("/p/{profile}/turn", dispatch)
    runner.config = SimpleNamespace(multiplex_profiles=True)
    adapter.gateway_runner = runner
    route = "/p/alpha/turn"
    async with control(query) as home, TestClient(TestServer(app)) as client:
        with (patch("hermes_cli.profiles.profiles_to_serve", return_value=[("alpha", None), ("beta", None)]),
              patch.object(adapter, "_check_auth", return_value=None),
              patch.object(adapter, "_create_agent", return_value=agent)):
            pending = asyncio.create_task(client.post(route + "?pending=1", data=chunked()))
            running = asyncio.create_task(client.post(route, data=b"run"))
            try:
                await asyncio.wait_for(asyncio.gather(received.wait(), started.wait()), 8)
                assert (adapter._pending_agent_requests, adapter._inflight_agent_runs) == (1, 1)
                assert (await count("alpha"), await count("beta")) == (2, 0)
                with adapter._profile_api_work.drain("alpha"):
                    assert (await client.post(route + "?quick=1")).status == 503
                    assert (await client.post("/p/beta/turn?quick=1")).status == 200
                    first, second = ((upload, pending), (release, running))
                    if running_first:
                        first, second = second, first
                    first[0].set()
                    assert await (await first[1]).text() == "done"
                    assert (adapter._pending_agent_requests, adapter._inflight_agent_runs) == (
                        (1, 0) if running_first else (0, 1)
                    )
                    assert (await count("alpha"), await count("beta")) == (1, 0)
                    second[0].set()
                    assert await (await second[1]).text() == "done"
                    assert (await count("alpha"), await count("beta")) == (0, 0)
                    assert (await client.post(route + "?quick=1")).status == 503
                assert (await client.post(route + "?quick=1")).status == 200
            finally:
                upload.set()
                release.set()
                await asyncio.gather(pending, running, return_exceptions=True)
            assert await (await running).text() == "done"
            assert (await count("alpha"), await count("beta")) == (0, 0)


@pytest.mark.asyncio
async def test_queued_run_survives_handler_and_is_released_after_cancellation():
    from gateway.platforms.api_server import _api_request_profile
    adapter = APIServerAdapter(PlatformConfig(enabled=True))
    ledger = adapter._profile_api_work
    token = _api_request_profile.set("beta")
    try:
        with work.request(adapter):
            task = asyncio.create_task(asyncio.Event().wait())
            work.follow(task)
            assert ledger.count("beta") == 1
    finally:
        _api_request_profile.reset(token)
    assert (ledger.count("alpha"), ledger.count("beta")) == (0, 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert ledger.count("beta") == 0


@pytest.mark.asyncio
async def test_cancelled_handler_does_not_hide_live_worker():
    from gateway.platforms.api_server import _api_request_profile
    adapter = APIServerAdapter(PlatformConfig(enabled=True))
    loop = asyncio.get_running_loop()
    started, release = asyncio.Event(), threading.Event()
    agent = _parked_agent(loop, started, release)
    agent.interrupt.side_effect = None
    ledger = adapter._profile_api_work
    token = _api_request_profile.set("alpha")
    try:
        with patch.object(adapter, "_create_agent", return_value=agent):
            task = asyncio.create_task(adapter._run_agent(user_message="test", conversation_history=[], session_id="s1"))
            await asyncio.wait_for(started.wait(), 8)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert adapter._inflight_agent_runs == 0
            assert (ledger.count("alpha"), ledger.count("beta")) == (1, 0)
    finally:
        _api_request_profile.reset(token)
        release.set()
    from tests.waiting import async_wait_until
    await async_wait_until(lambda: ledger.count("alpha") == 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [True, False])
async def test_detached_task_keeps_its_profile_until_done(stream):
    from gateway.platforms.api_server import _api_request_profile, _IdempotencyCache
    from tests.waiting import async_wait_until
    adapter = APIServerAdapter(PlatformConfig(enabled=True))
    ledger = adapter._profile_api_work
    token = _api_request_profile.set("alpha")
    started, release = asyncio.Event(), asyncio.Event()

    async def parked(**kwargs):
        started.set()
        await release.wait()

    try:
        with work.request(adapter):
            if stream:
                task, _ = adapter._spawn_stream_agent(asyncio.Queue(), run_agent=parked)
            else:
                cache = _IdempotencyCache()
                waiter = asyncio.create_task(cache.get_or_set("key", "fp", parked))
                await asyncio.wait_for(started.wait(), 5)
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
                task = cache._inflight[("key", "fp")]
        with ledger.drain("alpha"):
            assert (ledger.count("alpha"), ledger.count("beta")) == (1, 0)
    finally:
        _api_request_profile.reset(token)
        release.set()
        await task
    await async_wait_until(lambda: ledger.count("alpha") == 0)
