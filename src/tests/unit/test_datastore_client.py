import asyncio
import socket
from typing import Any, Callable, List, Optional

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from motu_websocket_bridge.datastore_client import (
    DatastoreClient,
    STATUS_KEY,
    STATUS_OFFLINE,
    STATUS_ONLINE,
)

OFFLINE = {STATUS_KEY: STATUS_OFFLINE}
ONLINE = {STATUS_KEY: STATUS_ONLINE}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class FakeMotu:
    """A minimal stand-in for the MOTU datastore API that can be switched off and on."""

    def __init__(self, port: int, etag: int = 5, data: Optional[dict] = None) -> None:
        self.port = port
        self.etag = etag
        self.data = data if data is not None else {"ext/ibankDisplayOrder": "0:1:2"}
        self.fail_status: Optional[int] = None
        self.if_none_match: List[Optional[str]] = []
        self._server: Optional[TestServer] = None

    async def _handle(self, request: web.Request) -> web.Response:
        if self.fail_status is not None:
            return web.Response(status=self.fail_status)
        if_none_match = request.headers.get("If-None-Match")
        self.if_none_match.append(if_none_match)
        if if_none_match == str(self.etag):
            await asyncio.sleep(0.05)  # a real interface holds the request
            return web.Response(status=304, headers={"ETag": str(self.etag)})
        return web.json_response(self.data, headers={"ETag": str(self.etag)})

    async def power_on(self) -> None:
        app = web.Application()
        app.router.add_get("/datastore", self._handle)
        self._server = TestServer(app, host="127.0.0.1", port=self.port)
        await self._server.start_server()

    async def power_off(self) -> None:
        if self._server is not None:
            await self._server.close()
            self._server = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


class Collector:
    def __init__(self) -> None:
        self.messages: List[Any] = []

    def __call__(self, message: Any) -> None:
        self.messages.append(message)

    async def wait_for(self, predicate: Callable[[List[Any]], bool], timeout: float = 5.0) -> None:
        async def _poll() -> None:
            while not predicate(self.messages):
                await asyncio.sleep(0.01)
        try:
            await asyncio.wait_for(_poll(), timeout)
        except asyncio.TimeoutError:
            pytest.fail(f"condition not met, messages so far: {self.messages}")


def make_client(url: str) -> DatastoreClient:
    return DatastoreClient(url, client_id=1, retry_delay=0.02, max_retry_delay=0.05, poll_timeout=2)


async def run_client(client: DatastoreClient, collector: Collector, scenario) -> None:
    task = asyncio.create_task(client.run(collector))
    try:
        await scenario()
    finally:
        client.stop()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


def test_online_interface_sends_status_then_datastore():
    async def scenario_body():
        motu = FakeMotu(free_port())
        await motu.power_on()
        collector = Collector()
        client = make_client(motu.url)

        async def scenario():
            await collector.wait_for(lambda m: len(m) >= 2)

        try:
            await run_client(client, collector, scenario)
        finally:
            await motu.power_off()
        assert collector.messages[:2] == [ONLINE, motu.data]

    asyncio.run(scenario_body())


def test_offline_at_start_is_reported_once_then_recovers_when_powered_on():
    async def scenario_body():
        motu = FakeMotu(free_port())  # not powered on yet
        collector = Collector()
        client = make_client(motu.url)

        async def scenario():
            await collector.wait_for(lambda m: OFFLINE in m)
            await asyncio.sleep(0.3)  # several failed retries
            assert collector.messages == [OFFLINE]
            await motu.power_on()
            await collector.wait_for(lambda m: motu.data in m)

        try:
            await run_client(client, collector, scenario)
        finally:
            await motu.power_off()
        assert collector.messages == [OFFLINE, ONLINE, motu.data]

    asyncio.run(scenario_body())


def test_power_cycle_is_reported_and_etag_is_reset():
    async def scenario_body():
        motu = FakeMotu(free_port(), etag=50)
        await motu.power_on()
        collector = Collector()
        client = make_client(motu.url)
        first_data = dict(motu.data)

        async def scenario():
            await collector.wait_for(lambda m: first_data in m)
            await motu.power_off()
            await collector.wait_for(lambda m: OFFLINE in m)

            # The interface comes back with its ETag sequence restarted.
            motu.etag = 1
            motu.data = {"ext/ibankDisplayOrder": "2:1:0"}
            motu.if_none_match.clear()
            await motu.power_on()
            await collector.wait_for(lambda m: motu.data in m)

        try:
            await run_client(client, collector, scenario)
        finally:
            await motu.power_off()
        assert collector.messages[:4] == [ONLINE, first_data, OFFLINE, ONLINE]
        assert motu.if_none_match[0] is None

    asyncio.run(scenario_body())


def test_http_error_status_is_treated_as_unreachable():
    async def scenario_body():
        motu = FakeMotu(free_port())
        motu.fail_status = 503
        await motu.power_on()
        collector = Collector()
        client = make_client(motu.url)

        async def scenario():
            await collector.wait_for(lambda m: OFFLINE in m)
            motu.fail_status = None
            await collector.wait_for(lambda m: motu.data in m)

        try:
            await run_client(client, collector, scenario)
        finally:
            await motu.power_off()
        assert collector.messages == [OFFLINE, ONLINE, motu.data]

    asyncio.run(scenario_body())


def test_run_stops_when_the_consumer_is_gone():
    async def scenario_body():
        motu = FakeMotu(free_port())
        await motu.power_on()
        client = make_client(motu.url)

        def closed_websocket(_message: Any) -> None:
            raise RuntimeError("websocket closed")

        try:
            await asyncio.wait_for(client.run(closed_websocket), 5)
        finally:
            await motu.power_off()
        assert client.enabled is False

    asyncio.run(scenario_body())


def test_send_raises_when_the_interface_is_unreachable():
    async def scenario_body():
        client = make_client(f"http://127.0.0.1:{free_port()}")
        with pytest.raises(aiohttp.ClientError):
            await client.send({"ext/ibankDisplayOrder": "2:1:0"})

    asyncio.run(scenario_body())


def test_initial_datastore_is_sent_immediately_even_when_the_etag_is_zero():
    # An interface (or emulator) whose ETag is currently 0 must not hold the
    # first request: the first poll carries no If-None-Match header.
    async def scenario_body():
        motu = FakeMotu(free_port(), etag=0)
        await motu.power_on()
        collector = Collector()
        client = make_client(motu.url)

        async def scenario():
            await collector.wait_for(lambda m: motu.data in m, timeout=1.0)

        try:
            await run_client(client, collector, scenario)
        finally:
            await motu.power_off()
        assert collector.messages[:2] == [ONLINE, motu.data]
        assert motu.if_none_match[0] is None

    asyncio.run(scenario_body())
