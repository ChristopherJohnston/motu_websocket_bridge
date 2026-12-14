import aiohttp
import asyncio
import inspect
import logging
import re
from typing import Any, Callable, Optional

from motu_websocket_bridge.datastore_client import (
    STATUS_KEY,
    STATUS_OFFLINE,
    STATUS_ONLINE,
    UPSTREAM_ERRORS,
)

logger: logging.Logger = logging.getLogger(__name__)

# Reserved key, like the status, carrying the interface's meter clock (the ETag of the poll the frame came from).
CLOCK_KEY: str = "bridge/clock"

DEFAULT_METERS: str = "mix/level:ext/input"
MIN_RATE: float = 1.0
MAX_RATE: float = 30.0
DEFAULT_RATE: float = 10.0


# One reading of the mixer's levels. The device writes one about every 64 ms into a ring of 15, and answers a request that carries
# the last meter ETag in If-None-Match with only the frames written since, oldest first (the last key is the newest).
FRAME = re.compile(r"^mix/level/\d+$")


class MetersClient:
    """
    Polls the interface's meters (GET /meters?meters=a:b:c, which is polled, not long-polled) at a steady rate.
    Each request carries the last ETag in If-None-Match, which makes the interface send only the frames (mix/level/N)
    written since, in the order they were written, so a client can step its meters once for each frame whatever the poll
    rate. The first request has the whole ring. Every frame is passed on, even one equal to the one before, because it
    is a new point in time; the other arrays (ext/input and so on) are passed on only when they change.

    Like DatastoreClient it reports STATUS_OFFLINE once when the interface cannot be reached, backs off, and reports
    STATUS_ONLINE (followed by every array again) when it is back.
    """
    def __init__(
        self,
        avb_url: str,
        meters: str = DEFAULT_METERS,
        rate: float = DEFAULT_RATE,
        retry_delay: float = 1.0,
        max_retry_delay: float = 10.0,
        timeout: float = 5.0,
    ) -> None:
        self.avb_url = avb_url
        self.meters = meters
        self.interval = 1.0 / max(MIN_RATE, min(MAX_RATE, rate))
        self.retry_delay = retry_delay
        self.max_retry_delay = max_retry_delay
        self.timeout = aiohttp.ClientTimeout(total=timeout, connect=3)
        self.enabled = False

    def stop(self) -> None:
        self.enabled = False

    @property
    def url(self) -> str:
        return f"{self.avb_url}/meters?meters={self.meters}"

    async def _emit(self, callback: Callable[[Any], Any], message: Any) -> bool:
        try:
            result = callback(message)
            if inspect.isawaitable(result):
                await result
        except Exception as err:  # pylint: disable=broad-except
            logger.info(f"meters: consumer is gone ({err!r}), stopping.")
            self.stop()
            return False
        return True

    async def run(self, write_message_callback: Callable[[Any], Any]) -> None:
        self.enabled = True
        delay = self.retry_delay
        online: Optional[bool] = None
        last: dict[str, Any] = {}
        etag: Optional[str] = None  # the meter clock of the last answer: ask for what came after it

        async with aiohttp.ClientSession(timeout=self.timeout) as session:
            while self.enabled:
                try:
                    headers = {"If-None-Match": etag} if etag else {}
                    async with session.get(self.url, headers=headers) as response:
                        if response.status == 304:  # nothing newer
                            await asyncio.sleep(self.interval)
                            continue
                        if response.status != 200:
                            raise aiohttp.ClientResponseError(
                                response.request_info, response.history,
                                status=response.status, message=response.reason or "unexpected status",
                            )
                        clock = response.headers.get("ETag")
                        frame = await response.json(content_type=None)
                except UPSTREAM_ERRORS as err:
                    if not self.enabled:
                        break
                    logger.warning(f"meters: interface unreachable ({err!r}), retrying in {delay:.1f}s")
                    last = {}
                    etag = None  # the interface's clock starts again when it is power cycled
                    if online is not False:
                        online = False
                        if not await self._emit(write_message_callback, {STATUS_KEY: STATUS_OFFLINE}):
                            break
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, self.max_retry_delay)
                    continue

                delay = self.retry_delay
                if online is not True:
                    online = True
                    if not await self._emit(write_message_callback, {STATUS_KEY: STATUS_ONLINE}):
                        break
                etag = clock or etag
                changed: dict[str, Any] = {}
                for key, value in frame.items():  # (the interface's order is the order they were written)
                    if FRAME.match(key):
                        changed[key] = value
                    elif last.get(key) != value:
                        changed[key] = value
                        last[key] = value
                if changed:
                    if clock is not None:
                        changed[CLOCK_KEY] = int(clock) if clock.isdigit() else clock
                    if not await self._emit(write_message_callback, changed):
                        break
                await asyncio.sleep(self.interval)
