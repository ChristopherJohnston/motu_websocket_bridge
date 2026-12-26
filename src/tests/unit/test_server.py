import asyncio
import socket
from collections.abc import AsyncIterator

import aiohttp
import pytest
import tornado.httpserver
import tornado.testing
from motu_websocket_bridge.server import PING_INTERVAL, make_app


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def frames(url: str, seconds: float) -> AsyncIterator[aiohttp.WSMessage]:
    """What a client that does not answer pings by itself receives."""
    deadline = asyncio.get_running_loop().time() + seconds
    async with aiohttp.ClientSession() as session, session.ws_connect(url, autoping=False) as ws:
        while (left := deadline - asyncio.get_running_loop().time()) > 0:
            try:
                message = await ws.receive(timeout=left)
            except asyncio.TimeoutError:
                return
            if message.type == aiohttp.WSMsgType.PING:
                await ws.pong(message.data)
            yield message


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["datastore", "meters"])
async def test_a_quiet_connection_is_pinged(path: str) -> None:
    # nothing listens at the interface's address, so after "offline" the bridge has nothing to say
    server = tornado.httpserver.HTTPServer(make_app(f"http://127.0.0.1:{free_port()}", ping_interval=0.1))
    sock, port = tornado.testing.bind_unused_port()
    server.add_sockets([sock])
    try:
        kinds: list[aiohttp.WSMsgType] = [m.type async for m in frames(f"ws://127.0.0.1:{port}/{path}", 0.7)]
    finally:
        server.stop()
        await server.close_all_connections()
    assert kinds.count(aiohttp.WSMsgType.PING) >= 3
    assert aiohttp.WSMsgType.CLOSED not in kinds


def test_pings_come_well_within_a_minute_of_silence() -> None:
    assert make_app("http://x").settings["websocket_ping_interval"] == PING_INTERVAL
    assert 0 < PING_INTERVAL <= 30
