import asyncio
import socket
from typing import Any, List, Optional

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from motu_websocket_bridge.datastore_client import STATUS_KEY, STATUS_OFFLINE, STATUS_ONLINE
from motu_websocket_bridge.meters_client import CLOCK_KEY, MetersClient

TICKS_PER_FRAME = 6  # the interface's meter clock runs about 5.5 ticks for each frame it writes


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class FakeMeters:
    """
    The interface's /meters: a ring of 15 frames, each written as the clock advances. A request that carries the last
    ETag in If-None-Match is answered with only the frames written since, oldest first; one without has the whole ring.
    """

    def __init__(self, port: int) -> None:
        self.port = port
        self.clock = 1000
        self.written = 0
        self.frames: list[tuple[int, int, list[int]]] = []  # (clock when written, slot, levels)
        self.ext = [0, 0, 0]
        self.requests: List[Optional[str]] = []  # the If-None-Match of each request
        self._server: Optional[TestServer] = None

    def write(self, *levels: int) -> None:
        for level in levels:
            self.clock += TICKS_PER_FRAME
            self.frames.append((self.clock, self.written % 15, [level, level]))
            self.written += 1
            self.frames = self.frames[-15:]

    async def _handle(self, request: web.Request) -> web.Response:
        since = request.headers.get("If-None-Match")
        self.requests.append(since)
        self.clock += 1
        wanted = [f for f in self.frames if since is None or f[0] > int(since)]
        body: dict[str, Any] = {f"mix/level/{slot}": levels for _, slot, levels in wanted}
        body["mix/comp/gain"] = [1000, 1000]
        body["ext/input"] = list(self.ext)
        return web.json_response(body, headers={"ETag": str(self.clock)})

    async def power_on(self) -> None:
        app = web.Application()
        app.router.add_get("/meters", self._handle)
        self._server = TestServer(app, host="127.0.0.1", port=self.port)
        await self._server.start_server()

    async def power_off(self) -> None:
        if self._server is not None:
            await self._server.close()
            self._server = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


async def until(predicate, timeout: float = 3.0) -> None:
    end = asyncio.get_event_loop().time() + timeout
    while not predicate():
        if asyncio.get_event_loop().time() > end:
            raise AssertionError("timed out")
        await asyncio.sleep(0.01)


def frames_of(message: dict) -> list[tuple[str, list[int]]]:
    return [(k, v) for k, v in message.items() if k.startswith("mix/level/")]


def test_the_first_message_has_the_ring_and_later_ones_only_the_frames_written_since():
    asyncio.run(ring_then_new_frames())


async def ring_then_new_frames():
    motu = FakeMeters(free_port())
    motu.write(*range(1, 6))  # five frames so far
    await motu.power_on()
    messages: List[Any] = []
    client = MetersClient(motu.url, meters="mix/level:ext/input", rate=30)
    task = asyncio.create_task(client.run(messages.append))
    try:
        await until(lambda: len(messages) >= 2)
        assert messages[0] == {STATUS_KEY: STATUS_ONLINE}
        first = messages[1]
        assert [k for k, _ in frames_of(first)] == [f"mix/level/{n}" for n in range(5)]  # oldest first
        assert first["ext/input"] == [0, 0, 0]
        assert isinstance(first[CLOCK_KEY], int)
        before = len(messages)
        motu.write(50, 60)  # two new frames
        await until(lambda: len(messages) > before)
        later = messages[before]
        assert [(k, v[0]) for k, v in frames_of(later)] == [("mix/level/5", 50), ("mix/level/6", 60)]
        assert "ext/input" not in later  # unchanged: not sent again
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_the_last_etag_is_sent_so_the_interface_answers_only_what_is_newer():
    asyncio.run(conditional_requests())


async def conditional_requests():
    motu = FakeMeters(free_port())
    motu.write(1, 2, 3)
    await motu.power_on()
    messages: List[Any] = []
    client = MetersClient(motu.url, rate=30)
    task = asyncio.create_task(client.run(messages.append))
    try:
        await until(lambda: len(motu.requests) >= 4)
        assert motu.requests[0] is None  # the first asks for everything
        assert all(request is not None for request in motu.requests[1:])
        assert int(motu.requests[2]) > int(motu.requests[1])  # the clock it quotes moves on
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_a_frame_equal_to_the_one_before_is_still_a_frame_and_other_arrays_only_pass_when_they_change():
    asyncio.run(equal_frames())


async def equal_frames():
    motu = FakeMeters(free_port())
    await motu.power_on()
    messages: List[Any] = []
    client = MetersClient(motu.url, rate=30)
    task = asyncio.create_task(client.run(messages.append))
    try:
        await until(lambda: len(messages) >= 1)
        before = len(messages)
        motu.write(7, 7, 7)  # three frames of the same level are three points in time
        await until(lambda: sum(len(frames_of(m)) for m in messages[before:]) >= 3)
        assert sum(len(frames_of(m)) for m in messages[before:]) == 3
        before = len(messages)
        motu.ext = [9, 9, 9]
        await until(lambda: any("ext/input" in m for m in messages[before:]))
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_it_reports_offline_once_then_online_with_the_whole_ring_again():
    asyncio.run(offline_then_online())


async def offline_then_online():
    motu = FakeMeters(free_port())
    motu.write(4, 5, 6)
    messages: List[Any] = []
    client = MetersClient(motu.url, rate=30, retry_delay=0.05, max_retry_delay=0.1, timeout=0.5)
    task = asyncio.create_task(client.run(messages.append))
    try:
        await until(lambda: messages == [{STATUS_KEY: STATUS_OFFLINE}])
        await asyncio.sleep(0.3)
        assert messages == [{STATUS_KEY: STATUS_OFFLINE}]  # said once
        await motu.power_on()
        await until(lambda: len(messages) >= 3)
        assert messages[1] == {STATUS_KEY: STATUS_ONLINE}
        assert len(frames_of(messages[2])) == 3  # and the clock is asked from the start again
        assert motu.requests[0] is None
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_the_rate_is_kept_within_limits():
    assert MetersClient("http://x", rate=1000).interval == pytest.approx(1 / 30)
    assert MetersClient("http://x", rate=0.01).interval == pytest.approx(1.0)
