import aiohttp
import asyncio
import inspect
import random
import logging
import json
from typing import Optional, Callable, Any

logger: logging.Logger = logging.getLogger(__name__)

# Reserved key, outside the MOTU datastore namespace, used to tell websocket
# clients whether the MOTU interface is currently reachable.
STATUS_KEY: str = "bridge/status"
STATUS_ONLINE: str = "online"
STATUS_OFFLINE: str = "offline"

# Errors that mean the interface is unreachable or sent something unusable.
# Programming errors are deliberately not included.
UPSTREAM_ERRORS = (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError)


class DatastoreClient:
    """
    A web client for the AVB datastore. When running, continuously
    polls for updates using the long-polling technique described in the
    AVB API documentation (See https://cdn-data.motu.com/downloads/audio/AVB/docs/MOTU%20AVB%20Web%20API.pdf)

    Allows updating of the datastore using the send method.

    The MOTU interface is not always powered on. If it cannot be reached the
    client reports STATUS_OFFLINE, retries with exponential backoff and, once
    it responds again, reports STATUS_ONLINE followed by the full datastore.
    """
    def __init__(
        self,
        avb_url: str,
        client_id: Optional[int]=None,
        path: str="",
        retry_delay: float=1.0,
        max_retry_delay: float=10.0,
        poll_timeout: float=45.0,
        send_timeout: float=10.0,
    ) -> None:
        self.path: str = path
        self.avb_url: str = avb_url
        self.client_id: int = client_id if client_id is not None else random.randint(0, pow(2, 32)-1)
        self.enabled: bool = False
        self.retry_delay: float = retry_delay
        self.max_retry_delay: float = max_retry_delay
        # A long poll is held open by the interface for up to ~15 seconds.
        self.poll_timeout = aiohttp.ClientTimeout(total=poll_timeout, connect=5)
        self.send_timeout = aiohttp.ClientTimeout(total=send_timeout, connect=5)
        logger.info(f"{self.client_id}: Initialised new client for path: '{self.path}'")

    def stop(self):
        """
        sets self.enabled to False to stop polling at the next iteration.
        """
        logger.info(f"{self.client_id}: Disabling loop, which will stop at next iteration.")
        self.enabled = False

    @property
    def datastore_url(self) -> str:
        if self.path != "":
            return f"{self.avb_url}/datastore/{self.path}?client={self.client_id}"
        else:
            return f"{self.avb_url}/datastore?client={self.client_id}"
        
    async def send(self, message):
        """
        Sends an update to the AVB server with the given message.

        Raises one of UPSTREAM_ERRORS if the interface cannot be reached.
        """
        async with aiohttp.ClientSession(timeout=self.send_timeout) as session:
            logger.info(f"{self.client_id}: sending update to {self.datastore_url}")
            async with session.patch(self.datastore_url, data={ "json": json.dumps(message)}) as response:
                if response.status != 200:
                    logger.warning(f"{self.client_id}: Error in update (HTTP {response.status})")

    async def _emit(self, callback: Callable[[Any], Any], message: Any) -> bool:
        """
        Passes a message to the consumer. Returns False, and stops the client,
        if the consumer has gone away (e.g. the websocket was closed).
        """
        try:
            result = callback(message)
            if inspect.isawaitable(result):
                await result
        except Exception as err:  # pylint: disable=broad-except
            logger.info(f"{self.client_id}: consumer is gone ({err!r}), stopping.")
            self.stop()
            return False
        return True

    async def _poll(self, etag: Optional[int]):
        """
        Performs one long poll. Returns (new_etag, data) where data is None
        if nothing changed. Raises one of UPSTREAM_ERRORS on failure.

        Without an ETag the interface returns the current datastore straight
        away; with one it holds the request until something changes.
        """
        headers = {} if etag is None else {"If-None-Match": str(etag)}
        async with aiohttp.ClientSession(headers=headers, timeout=self.poll_timeout) as session:
            logger.info(f"{self.client_id}: reading from {self.datastore_url}")
            async with session.get(self.datastore_url) as response:
                if response.status not in (200, 304):
                    raise aiohttp.ClientResponseError(
                        response.request_info, response.history,
                        status=response.status, message=response.reason or "unexpected status",
                    )
                new_etag = int(response.headers["ETag"]) if "ETag" in response.headers else etag
                if response.status == 304:
                    return new_etag, None
                return new_etag, await response.json()

    async def run(self, write_message_callback: Callable[[Any], Any]) -> None:
        """
        Continuously polls for updates until self.enabled is set to False.

        Never raises because the interface is unreachable: it reports the
        state change once, backs off, and carries on polling.
        """
        self.enabled = True
        etag: Optional[int] = None  # None until the interface has told us one
        delay = self.retry_delay
        online: Optional[bool] = None  # unknown until the first response

        while self.enabled:
            try:
                new_etag, data = await self._poll(etag)
            except UPSTREAM_ERRORS as err:
                if not self.enabled:
                    break
                logger.warning(f"{self.client_id}: interface unreachable ({err!r}), retrying in {delay:.1f}s")
                # The interface restarts its ETag sequence when power cycled,
                # so start again from scratch to receive the full datastore.
                etag = None
                if online is not False:
                    online = False
                    if not await self._emit(write_message_callback, {STATUS_KEY: STATUS_OFFLINE}):
                        break
                await asyncio.sleep(delay)
                delay = min(delay * 2, self.max_retry_delay)
                continue

            delay = self.retry_delay
            etag = new_etag
            if online is not True:
                online = True
                logger.info(f"{self.client_id}: interface online")
                if not await self._emit(write_message_callback, {STATUS_KEY: STATUS_ONLINE}):
                    break
            if data is None:
                logger.info(f"{self.client_id}: nothing to update")
            else:
                logger.info(f"{self.client_id}: sending update")
                if not await self._emit(write_message_callback, data):
                    break

        logger.info(f"{self.client_id}: Stopping")

async def main():
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.StreamHandler()],
    )
    
    def write_message(message):
        logger.info(message)

    client = DatastoreClient("http://1248.local")
    task = asyncio.create_task(client.run(write_message))
    await asyncio.wait([task])

if __name__ == '__main__':
    asyncio.run(main())