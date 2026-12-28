"""Loop-owned profile API reservations; executor completion may arrive on a worker thread."""
from __future__ import annotations

import asyncio
import threading
from functools import wraps
from contextlib import contextmanager
from contextvars import ContextVar


class Work:
    def __init__(self):
        self.lock = threading.Lock()
        self.live = {}
        self.closed = set()

    def count(self, profile):
        with self.lock:
            return sum(ticket.profile == profile for ticket in self.live)

    @contextmanager
    def drain(self, profile):
        """On the admission loop: close this profile first, then wait for count == 0."""
        if not profile or profile in self.closed:
            raise RuntimeError("missing or already draining profile")
        self.closed.add(profile)
        try:
            yield
        finally:
            self.closed.remove(profile)


class _Ticket:
    def __init__(self, work, profile):
        self.work = work
        self.profile = profile

    def acquire(self):
        with self.work.lock:
            self.work.live[self] = self.work.live.get(self, 0) + 1
        return self.release

    def release(self):
        with self.work.lock:
            self.work.live[self] -= 1
            if not self.work.live[self]:
                del self.work.live[self]


_current: ContextVar[_Ticket | None] = ContextVar("api_work_ticket", default=None)


def target():
    from gateway.platforms.api_server import _api_request_profile
    from gateway.platforms.api_server_room_grants import request_target_profile
    return request_target_profile(_api_request_profile)


@contextmanager
def request(adapter, *, inherit=False):
    ticket = _current.get()
    work = adapter._profile_api_work
    profile = target()
    if not inherit or ticket is None or ticket.work is not work or ticket.profile != profile:
        if profile in work.closed:
            raise RuntimeError("profile draining")
        ticket = _Ticket(work, profile)
    release = ticket.acquire()
    token = _current.set(ticket)
    try:
        yield
    finally:
        _current.reset(token)
        release()


def retain():
    ticket = _current.get()
    return ticket.acquire() if ticket is not None else lambda: None


def follow(task):
    release = retain()
    task.add_done_callback(lambda _: release())
    return task


def running(handler):
    @wraps(handler)
    async def tracked(self, *args, **kwargs):
        with request(self, inherit=True):
            return await handler(self, *args, **kwargs)
    return tracked


@contextmanager
def http_request(adapter):
    # aiohttp finishes the response (including JSON writes) on the per-request
    # task after the handler returns. Request.task is the keep-alive connection.
    with request(adapter):
        task = asyncio.current_task()
        if task is not None:
            follow(task)
        yield


@contextmanager
def admitted(adapter, reservation_var, reservation):
    with http_request(adapter):
        token = reservation_var.set(reservation)
        try:
            yield
        finally:
            reservation_var.reset(token)
