import asyncio
import socket
from typing import Any, List, Optional

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from motu_websocket_bridge.datastore_client import STATUS_KEY, STATUS_OFFLINE, STATUS_ONLINE
from motu_websocket_bridge.meters_client import CLOCK_KEY, MetersClient


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class FakeMeters:
    """The interface's /meters: it answers every poll with the current arrays and a clock that advances."""

    def __init__(self, port: int) -> None:
        self.port = port
        self.clock = 1000
        self.frame: dict[str, Any] = {"mix/level/0": [0, 0], "mix/level/1": [0, 0], "ext/input": [0, 0, 0]}
        self.requests: List[str] = []
        self._server: Optional[TestServer] = None

    async def _handle(self, request: web.Request) -> web.Response:
        self.requests.append(request.query_string)
        self.clock += 6
        return web.json_response(self.frame, headers={"ETag": str(self.clock)})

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


def test_the_first_frame_is_everything_and_later_ones_only_what_changed():
    asyncio.run(first_frame_then_changes())


async def first_frame_then_changes():
    motu = FakeMeters(free_port())
    await motu.power_on()
    messages: List[Any] = []
    client = MetersClient(motu.url, meters="mix/level:ext/input", rate=30)
    task = asyncio.create_task(client.run(messages.append))
    try:
        await until(lambda: len(messages) >= 2)
        assert messages[0] == {STATUS_KEY: STATUS_ONLINE}
        assert messages[1]["mix/level/0"] == [0, 0] and messages[1]["ext/input"] == [0, 0, 0]
        assert isinstance(messages[1][CLOCK_KEY], int)
        motu.frame = {**motu.frame, "mix/level/1": [50, 60]}  # one slot of the ring changes
        await until(lambda: len(messages) >= 3)
        assert {k for k in messages[2] if k != CLOCK_KEY} == {"mix/level/1"}
        assert messages[2]["mix/level/1"] == [50, 60]
        assert "meters=mix/level:ext/input" in motu.requests[0]
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_it_reports_offline_once_then_online_with_everything_again():
    asyncio.run(offline_then_online())


async def offline_then_online():
    motu = FakeMeters(free_port())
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
        assert "ext/input" in messages[2]
    finally:
        client.stop()
        task.cancel()
        await motu.power_off()


def test_the_rate_is_kept_within_limits():
    assert MetersClient("http://x", rate=1000).interval == pytest.approx(1 / 30)
    assert MetersClient("http://x", rate=0.01).interval == pytest.approx(1.0)
