# @dedalosolutions/socket

A WebSocket server and Node.js client written from scratch, without runtime dependencies, with named events, responses, handshake data and heartbeat. For the browser use [`@dedalosolutions/socket-client`](https://github.com/DedaloSolutions/DedaloSocket/tree/main/packages/socket-client).

> This is an **educational project**. In production use [`ws`](https://github.com/websockets/ws) or [Socket.IO](https://socket.io). It is **not compatible** with Socket.IO.

The package is not on the npm registry. Install the file attached to a [release](https://github.com/DedaloSolutions/DedaloSocket/releases), replacing `0.0.1` with the version you want:

```sh
npm install https://github.com/DedaloSolutions/DedaloSocket/releases/download/v0.0.1/dedalosolutions-socket-0.0.1.tgz
```

It requires Node.js 22 or later, and works with both `import` and `require`.

## Server

```ts
import { createServer } from 'http';
import { Server } from '@dedalosolutions/socket';

const http = createServer();
const server = new Server({ maxPayload: 64 * 1024 });

// Optional: refuse a connection by returning false, or a promise of false
server.on('handshake', (data, req) => req.headers.origin === 'https://example.com' && data?.token === 'abc');

server.on('connection', async (uuid, socket, handshake) => {
    socket.on('echo', (data) => data);
    await socket.emit('welcome', { uuid });
});

server.listen(http);
http.listen(3000);
```

### `new Server(options?)`

| Option | Default | Description |
| --- | --- | --- |
| `maxPayload` | 1 MiB | Maximum size of a received message, in bytes. Beyond it the connection is closed with code 1009 |
| `handshakeTimeout` | 10000 | Maximum time for a client to send its handshake data, in ms |

- `listen(httpServer)` handles the upgrade requests of an HTTP or HTTPS server.
- `sockets` contains the current connections by uuid, including the ones that are completing the handshake.
- `on('handshake', (data, req) => ...)` runs before the connection is accepted. If a handler returns `false` the client is refused with code 1008.
- `on('connection', (uuid, socket, data) => ...)` runs when the socket is open.
- `off(event, handler?)` removes a handler or, without it, all the handlers of that event.

If you don't want the `Server` class, `Socket.fromUpgradeRequest(req, socket, options?)` creates a single connection. It returns `null` when the request isn't valid.

## Client

```ts
import { Client } from '@dedalosolutions/socket';

const client = new Client();

client.on('welcome', (data) => console.log(data));
await client.connect('ws://localhost:3000', { handshake: { token: 'abc' }, reconnectTimeout: 5000 });
```

### `connect(url, options?)`

The promise ends when the server has accepted the connection, and fails if it can't be completed.

| Option | Default | Description |
| --- | --- | --- |
| `handshake` | `null` | Data for the `handshake` and `connection` events of the server |
| `reconnectTimeout` | none | Delay before trying again when the connection fails or is lost, in ms. Without it the client doesn't reconnect |
| `maxPayload` | 1 MiB | Same as the server |
| `connectTimeout` | 10000 | Maximum time to complete the connection, in ms |

## Methods of `Socket` and `Client`

- `emit(event, data, callback?, timeout = 5000)` sends an event. With a callback it asks for a response, and the callback receives the response or an `Error` (timeout, or remote handler failed). The promise ends when the data has been handed to the operating system.
- `on(event, handler)` handles an event. The returned value, also through a promise, is the response; with more than one handler, the first value that isn't `undefined` is used.
- `off(event, handler?)` removes a handler or, without it, all the handlers of that event.
- `disconnect(code = 1000, reason = '', timeout = 5000)` closes the connection and waits for the other side to confirm. After it, the client doesn't reconnect. The reason can be 123 bytes long.
- `status` is `handshake`, `open`, `closing` or `closed`. The client also has `connecting`.

The names `handshake`, `open`, `error`, `close` and `*` are reserved. `error` receives an `Error`; `close` receives `{ code, reason }`.

The protocol, the design choices and the known limits are described in the [main README](https://github.com/DedaloSolutions/DedaloSocket#readme).

## License

[MIT](LICENSE)
