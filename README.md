# MOTU AVB Websocket Bridge

A tornado websocket server to bridge HTTP requests to/from a MOTU AVB interface's datastore API.

For Datastore API, see [MOTU AVB Datastore API Docs](https://cdn-data.motu.com/downloads/audio/AVB/docs/MOTU%20AVB%20Web%20API.pdf)

For testing connectivity to a virtual device, use my [MOTU Development AVB Server](https://github.com/ChristopherJohnston/motu_server) repository.

# Usage

In the command line at the project root, call

```
./run --avbserver http://localhost:8888 --port 8889
```

Websocket connections can be made from, for example, Chrome DevTools as follows:

```
var ws = new WebSocket("ws://localhost:8889/datastore");
ws.onopen = function() {
    console.log("opened")
};

ws.onmessage = function (evt) {
    console.log(evt.data)
};
```

Updates can be sent using:

```
ws.send(JSON.stringify({ "ext/ibankDisplayOrder": "2:1:0"}));
```

# Meters

The interface serves its meters by polling (`GET /meters?meters=mix/level:ext/input`), so the bridge polls for a client and pushes what changed:

```
var ws = new WebSocket("ws://localhost:8889/meters?meters=mix/level:ext/input&rate=10");
ws.onmessage = function (evt) { console.log(evt.data) };
```

- `meters` is the colon separated list of groups to ask for (default `mix/level:ext/input`); `rate` is how many times a second to poll, 1 to 30 (default 10).
- The interface writes a reading of the mixer's levels (a *frame*, one `mix/level/N` key) about 15.6 times a second into a ring of 15. The bridge asks for the frames written since its last request (it sends the last meter ETag in `If-None-Match`, which makes the interface answer with only those), so a message has the new `mix/level/N` frames **in the order they were written, the last being the newest**, whatever the poll rate: usually one or two. The first message has the whole ring. A frame equal to the one before is still a frame (a new point in time), so every one is passed on; the other arrays (`ext/input` and so on) are passed on only when they change. A client can step its meters once for each frame.
- `bridge/clock` is the interface's meter clock (the ETag of the poll) and `bridge/status` is as below.
- The values are linear amplitude: `ext/input` is amplitude x 255 and `mix/level` amplitude x 1000. The layout of the arrays is in the [emulator](https://github.com/ChristopherJohnston/motu_server)'s `meters.py`.

# Interface availability

The MOTU interface is not always powered on, so the bridge keeps running when it cannot be reached. It never closes websocket connections because of this. Instead it sends a message using the reserved key `bridge/status`:

```
{"bridge/status": "offline"}   // the interface cannot be reached
{"bridge/status": "online"}    // the interface responded; the full datastore follows
```

- `offline` is sent once when the interface becomes unreachable (including when a client connects while it is switched off), and again if an update sent by the client could not be delivered.
- The bridge keeps retrying with exponential backoff (1s up to 10s) and resets its ETag, so after a power cycle `online` is followed by the complete datastore.
- Clients should treat `bridge/status` as a bridge message, not a datastore key.
