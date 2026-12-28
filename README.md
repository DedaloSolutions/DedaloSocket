# DedaloSocket

A WebSocket server and two clients (Node.js and browser) written from scratch in TypeScript, without runtime dependencies. On top of [RFC 6455](https://www.rfc-editor.org/rfc/rfc6455) they add a small protocol with named events, responses, handshake data and heartbeat.

> [!IMPORTANT]
> This is an **educational project**: it was written to learn how WebSockets work, down to the bytes of each frame. In production use [`ws`](https://github.com/websockets/ws) or [Socket.IO](https://socket.io).
>
> The API looks like Socket.IO, but the two are **not compatible**: a Socket.IO client can't talk to this server, and vice versa.

| Package | Contents |
| --- | --- |
| [`@dedalosolutions/socket`](packages/socket) | Server and Node.js client |
| [`@dedalosolutions/socket-client`](packages/socket-client) | Browser client |

## Quick start

The packages are not on the npm registry. Install the ones you need from the files attached to a [release](https://github.com/DedaloSolutions/DedaloSocket/releases), replacing `0.0.1` with the version you want:

```sh
# Server and Node.js client
npm install https://github.com/DedaloSolutions/DedaloSocket/releases/download/v0.0.1/dedalosolutions-socket-0.0.1.tgz

# Browser client
npm install https://github.com/DedaloSolutions/DedaloSocket/releases/download/v0.0.1/dedalosolutions-socket-client-0.0.1.tgz
```

Server:

```ts
import { createServer } from 'http';
import { Server } from '@dedalosolutions/socket';

const http = createServer();
const server = new Server();

server.on('connection', (uuid, socket, handshake) => {
    console.log(`${uuid} connected`, handshake);

    // The returned value is the response
    socket.on('sum', ([a, b]) => a + b);
    socket.on('error', (error) => console.error(error));
    socket.on('close', ({ code, reason }) => console.log(`${uuid} disconnected`, code, reason));
});

server.listen(http);
http.listen(3000);
```

Client, with the same code in the browser and in Node.js (there, import it from `@dedalosolutions/socket`):

```ts
import { Client } from '@dedalosolutions/socket-client';

const client = new Client();

// Add the handlers before connecting: events may arrive right after the handshake
client.on('news', (data) => console.log(data));

await client.connect('ws://localhost:3000', { handshake: { token: 'abc' }, reconnectTimeout: 5000 });

client.emit('sum', [1, 2], (response) => {
    if(response instanceof Error)
        console.error(response.message);    // Timeout, or the remote handler failed
    else
        console.log(response);              // 3
});
```

The complete API is in the README of each package.

## Protocol

After the HTTP upgrade, every message is a **binary** WebSocket message. Data is encoded as JSON in UTF-8.

### Handshake

```
client                                   server
  | -------- HTTP upgrade request -------> |
  | <------ 101 Switching Protocols ------ |
  | ---- handshake data (any JSON) ------> |  "handshake" handlers accept or refuse
  | <------- {"pingInterval":5000} ------- |  connection open on the server
  |  connection open on the client         |
```

If a handler refuses the connection, the server closes it with code 1008 instead of sending its data. A client that doesn't complete the handshake in time (10 seconds by default) is disconnected.

### Messages

The first byte is the type. Integers are big endian.

| Type | Message | Format after the type |
| --- | --- | --- |
| `0` | Ping | id (1 byte) |
| `1` | Pong | id of the ping (1 byte) |
| `2` | Request | id (4 bytes), length of the event name (1 byte), event name, JSON payload |
| `3` | Response | id of the request (4 bytes), JSON payload |
| `4` | Failure | id of the request (4 bytes) |

- A request with id `0` doesn't need a response. The other ids are chosen by the sender, skipping the ones that are still waiting.
- A failure means that the remote handler threw an error. It has no details, because they could reveal internal information: the full error goes to the local `error` event of the side where the handler runs.

For example, `emit('sum', [1, 2], callback)` sends:

```
02  00 00 00 01  03  73 75 6d  5b 31 2c 32 5d
|   |            |   |         |
|   id           |   "sum"     "[1,2]"
type             length of the name
```

### Heartbeat

The server sends a ping as soon as the connection opens, and again 5 seconds after each pong. If the pong doesn't arrive in 2 seconds, the connection is closed. The client closes the connection when no ping arrives for `pingInterval` + 500 ms. These pings are messages of this protocol, not WebSocket ping frames, because browsers don't expose the latter to JavaScript.

### Close codes

| Code | Meaning |
| --- | --- |
| `1002` | Malformed frame or message, or handshake not completed in time |
| `1006` | Connection lost, or ping without answer (never sent, only reported by the `close` event) |
| `1007` | Invalid JSON or UTF-8 |
| `1008` | Connection refused by a `handshake` handler |
| `1009` | Message larger than `maxPayload` |
| `1011` | A `handshake` handler failed |

A browser can only send 1000 and the codes from 3000 to 4999, so the browser client uses `4002` and `4007` in place of 1002 and 1007.

## Design choices

- **Incremental reading.** TCP is a stream: a packet can contain half a frame or ten frames. Data is collected in a queue that doubles its size when it's full, so the cost stays linear even when it arrives one byte at a time.
- **Limits checked early.** The size declared by a frame is compared with `maxPayload` (1 MiB by default) before its content is received. The limit applies to the whole message, even when it's fragmented.
- **Reading and handlers are independent.** A slow handler doesn't block the following messages, so responses can arrive in a different order from the requests.
- **Errors never crash the process.** Invalid data closes only the connection it came from. Errors thrown by your handlers go to the `error` event or, if nobody listens to it, to a process warning (to the console in the browser).
- **One base class.** Server and Node.js client share the same code for frames, events and requests. Only the browser client is separate, because it relies on the native `WebSocket`.

## Known limits

- No extensions (such as `permessage-deflate`) and no subprotocols.
- Data is JSON only: binary data must be encoded, for example in base64.
- No rooms, broadcast or fallback transports. To reach every client, loop over `server.sockets`.
- Events sent while disconnected are not queued: `emit` fails.
- `maxPayload` limits the size of a message, not the number of requests in progress, and there is no rate limiting.
- The browser client has no `maxPayload`, because the browser receives the whole message before handing it over.
- Text messages are not part of the protocol: they are ignored and reported by the `error` event.
- The published code is obfuscated: to read or debug it, use this repository.

## Development

Node.js 22 or later is required.

```sh
npm install
npm run lint
npm test
npm run compile
npm run build           # lint, tests, compilation and obfuscation, then a check on the packed files
```

To see it working, run `npm run example -w packages/socket` and, in another terminal, `npm run example -w packages/socket-client`.

The tests also check the protocol against [`ws`](https://github.com/websockets/ws), which is only a development dependency.

To publish a release, set the same version in the `package.json` of both packages, commit, then push a tag with that version (for example `v0.0.1`): a GitHub Action builds the packages and attaches them to the release.

## License

[MIT](LICENSE)
