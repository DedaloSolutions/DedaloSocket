import { createServer } from 'http';
import { Server, Client } from './src';


(
    async () => {
        const server = createServer(
            (req, res) => {
                res.writeHead(200, { 'Content-Type': 'text/plain' });
                res.end('Hello, world!');
            }
        );

        server.listen(3000,
            () => {
                console.log('[Server] Server running at http://localhost:3000/');
            }
        );


        const serverWebsocket = new Server();
        await serverWebsocket.listen(server);

        serverWebsocket.on('connection',
            async (uuid, socket, handshake) => {
                console.log('[Server] Client connected with uuid ' + uuid + ' and handshake', handshake);

                // Imposto l'handler per la disconnessione
                socket.on('close',
                    ({ code, reason }) => {
                        console.log('[Server] Client with uuid ' + uuid + ' disconnected');
                    }
                )

                // Imposto l'handler per l'evento "echo", che restituisce il payload
                socket.on('echo', 
                    (data) => {
                        return data;
                    }
                )

                // Imposto l'handler per l'evento "log", che stampa l'evento
                socket.on('log',
                    (data) => {
                        console.log('[Server] Received event "log" with data ', data);
                    }
                )

                // Attendo che finisca l'handshake
                await new Promise<void>(
                    (resolve) => {
                        const interval = setInterval(
                            () => {
                                if(socket.status !== 'open')
                                    return;

                                clearInterval(interval);
                                resolve();
                            },
                        100);
                    }
                )
                

                console.log('[Server] Emitted event "echo" with', { from: 'Server' });

                await socket.emit('echo', { from: 'Server' }, 
                    (response) => {
                        console.log('[Server] Event "echo" responded with ', response);
                    }
                );

                await socket.emit('log', { from: 'Server' });
            }
        );
    }
)();