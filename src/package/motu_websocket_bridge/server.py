import asyncio
import tornado.web
import tornado.websocket
import logging
import json
import random
from typing import Union
from motu_websocket_bridge.meters_client import DEFAULT_METERS, DEFAULT_RATE, MetersClient
from motu_websocket_bridge.datastore_client import (
    DatastoreClient,
    STATUS_KEY,
    STATUS_OFFLINE,
    UPSTREAM_ERRORS,
)

logger: logging.Logger = logging.getLogger(__name__)

# Seconds between websocket pings to each client. The datastore says nothing while nobody changes anything, and reverse
# proxies drop a connection that is silent for long enough (often 60 or 90 seconds). Clients answer pings by themselves.
PING_INTERVAL = 30.0


logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler("motu_websocket_bridge.log"), logging.StreamHandler()],
)


class DatastoreHandler(tornado.websocket.WebSocketHandler):
    """
    Handles websocket connections for the AVB datastore.
    """
    def initialize(self, avb_server_url: str) -> None:
        super().initialize()
        self.avb_server_url = avb_server_url

    async def open(self, *args, **kwargs: str) -> None:
        """
        Called when the connection is opened by client. For example, in DevTools:

            var ws = new WebSocket("ws://localhost:8889/datastore");
            ws.onopen = function() {
                console.log("opened")
            };

            ws.onmessage = function (evt) {
                console.log(evt.data)
            };

        Sets up a DatastoreClient object and begins an asyncio loop to
        long-poll the AVB server. Any updates in the DatastoreClient will be passed
        down to the connected websocket client through the write_message method.

        Websocket clients can update the datastore by sending messages on the socket, e.g. in DevTools:

            ws.send(JSON.stringify({ "ext/ibankDisplayOrder": "2:1:0"}));            
        """
        path: str = args[0]
        self.client_id: int = random.randint(0, pow(2, 32)-1)

        logger.info(f"Client {self.client_id} Connected - creating a datastore loop.")

        self.client: DatastoreClient = DatastoreClient(
            self.avb_server_url, 
            client_id=self.client_id,
            path=path
        )
        self.datastore_loop: asyncio.Task = asyncio.create_task(
            self.client.run(self.write_message)
        )
        self.datastore_loop.add_done_callback(self._on_loop_done)

    def _on_loop_done(self, task: asyncio.Task) -> None:
        """
        The loop only ends on disconnect, unless something unexpected went
        wrong. In that case close the socket so the client reconnects, instead
        of leaving it open and silent.
        """
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error(f"Client {self.client_id}: datastore loop failed, closing connection.", exc_info=error)
            self.close(1011, "datastore loop failed")

    def check_origin(self, origin) -> bool:
        """
        Allow all clients (Bypass CORS checks)
        """
        return True

    def on_close(self) -> None:
        """
        Called when the websocket client closes the connection.
        Clean up the DatastoreClient by telling it to stop polling for updates.
        """
        logger.info(f"Client {self.client_id} Disconnected - stopping the datastore loop.")
        self.client.stop()
        self.datastore_loop.cancel()

    async def on_message(self, message: Union[str, bytes]) -> None:
        """
        Handles incoming messages from the websocket client.
        
        When a client sends a message to update values, pass this on to the datastore client.

        e.g. in DevTools:

            ws.send(JSON.stringify({ "ext/ibankDisplayOrder": "2:1:0"}));    
        """
        logger.info(f"Client {self.client_id} sent a message.")
        update = json.loads(message)
        try:
            await self.client.send(update)
        except UPSTREAM_ERRORS as err:
            logger.warning(f"Client {self.client_id}: update not delivered, interface unreachable ({err!r}).")
            await self.write_message({STATUS_KEY: STATUS_OFFLINE})


class MetersHandler(tornado.websocket.WebSocketHandler):
    """
    Websocket connections for the interface's meters, which it serves by polling: ws://host/meters?meters=mix/level:ext/input&rate=10

    The bridge polls on the client's behalf, for as long as it is connected, and sends only the arrays that changed
    since its last message (see MetersClient). Clients only listen.
    """
    def initialize(self, avb_server_url: str) -> None:
        super().initialize()
        self.avb_server_url = avb_server_url

    async def open(self, *args, **kwargs: str) -> None:
        meters = self.get_argument("meters", DEFAULT_METERS)
        try:
            rate = float(self.get_argument("rate", str(DEFAULT_RATE)))
        except ValueError:
            rate = DEFAULT_RATE
        logger.info(f"Meters client connected: {meters} at {rate} Hz.")
        self.client = MetersClient(self.avb_server_url, meters=meters, rate=rate)
        self.meters_loop: asyncio.Task = asyncio.create_task(self.client.run(self.write_message))

    def check_origin(self, origin) -> bool:
        return True

    def on_close(self) -> None:
        logger.info("Meters client disconnected.")
        self.client.stop()
        self.meters_loop.cancel()

    async def on_message(self, message: Union[str, bytes]) -> None:
        pass  # nothing to say to the meters


def make_app(avb_server_url: str, ping_interval: float = PING_INTERVAL) -> tornado.web.Application:
    """
    Create the tornado application with the datastore and meters handlers.
    """
    return tornado.web.Application([
        (r"/datastore[/]*(.*)", DatastoreHandler, dict(avb_server_url=avb_server_url)),
        (r"/meters", MetersHandler, dict(avb_server_url=avb_server_url)),
    ], websocket_ping_interval=ping_interval)


async def main(avb_server_url:str, port:int=8889) -> None:
    """
    Create the tornado server.
    """
    app = make_app(avb_server_url)
    app.listen(port)
    logger.info(f"Server listening at http://localhost:{port}")
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(main("http://localhost:8888"))