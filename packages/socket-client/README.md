# @dedalosolutions/socket-client

Browser client for [`@dedalosolutions/socket`](https://github.com/DedaloSolutions/DedaloSocket/tree/main/packages/socket), with named events, responses, heartbeat and automatic reconnection. It has no runtime dependencies.

> This is an **educational project**. In production use the native `WebSocket` with [`ws`](https://github.com/websockets/ws), or [Socket.IO](https://socket.io). It is **not compatible** with Socket.IO.

The package is not on the npm registry. Install the file attached to a [release](https://github.com/DedaloSolutions/DedaloSocket/releases), replacing `0.0.1` with the version you want:

```sh
npm install https://github.com/DedaloSolutions/DedaloSocket/releases/download/v0.0.1/dedalosolutions-socket-client-0.0.1.tgz
```

```ts
import { Client } from '@dedalosolutions/socket-client';

const client = new Client();

// Add the handlers before connecting: events may arrive right after the handshake
client.on('news', (data) => console.log(data));
client.on('close', ({ code, reason }) => console.log('Disconnected', code, reason));

await client.connect('wss://example.com', { handshake: { token: 'abc' }, reconnectTimeout: 5000 });

client.emit('echo', 'hello', (response) => {
    if(response instanceof Error)
        console.error(response.message);
    else
        console.log(response);
});
```

## `connect(url?, options?)`

The promise ends when the server has accepted the connection, and fails if it can't be completed. The url and the options you leave out keep the value of the previous call.

| Option | Default | Description |
| --- | --- | --- |
| `handshake` | `null` | Data for the `handshake` and `connection` events of the server |
| `reconnectTimeout` | none | Delay before trying again when the connection fails or is lost, in ms. Use `null` to turn it off |
| `connectTimeout` | 10000 | Maximum time to complete the connection, in ms |

## Other methods

- `emit(event, data, callback?, timeout = 5000)` sends an event. With a callback it asks for a response, and the callback receives the response or an `Error` (timeout, or remote handler failed). It throws if the client isn't connected.
- `on(event, handler)` handles an event. The returned value, also through a promise, is the response.
- `off(event, handler?)` removes a handler or, without it, all the handlers of that event.
- `disconnect(code = 1000, reason = '')` closes the connection, or cancels the one in progress. After it, the client doesn't reconnect. Browsers only allow code 1000 and the ones from 3000 to 4999.
- `status` is `connecting`, `handshake`, `open`, `closing` or `closed`.

The names `handshake`, `open`, `error`, `close` and `*` are reserved. `open` and `close` receive the native event; `error` receives the native event, or an `Error` when it comes from the protocol or from one of your handlers.

The protocol and the known limits are described in the [main README](https://github.com/DedaloSolutions/DedaloSocket#readme).

## License

[MIT](LICENSE)
