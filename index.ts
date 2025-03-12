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
                console.log('[Server] Client connected with uuid ' + uuid);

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


                // Sollevo un'evento "echo"
                console.log('[Server] Emitted event "echo" with ', { surname: 'Ravera' });

                await socket.emit('echo', { surname: 'Ravera' },
                    (response) => {
                        console.log('[Server] Event "echo" responded with ', response);
                    }
                ) 

                setTimeout(
                    () => {
                        socket.emit('log', { event: 'fromServer' } );
                    },
                1 * 1000);
            }
        );





        setTimeout(
            async () => {
                // Istanzio il client
                const client = new Client();

                // Connetto il client
                await client.connect({
                    url: 'ws://localhost:3000',
                    reconnectTimeout: 5 * 1000
                });

                // Imposto l'handler per l'evento "echo", che restituisce il payload
                client.on('echo', 
                    (data) => {
                        return data;
                    }
                )

                // Imposto l'handler per l'evento "log", che stampa l'evento
                client.on('log',
                    (data) => {
                        console.log('[Client] Received event "log" with data ', data);
                    }
                )

                // Attendo che finisca l'handshake
                await new Promise<void>(
                    (resolve) => {
                        const interval = setInterval(
                            () => {
                                if(client.status !== 'open')
                                    return;

                                clearInterval(interval);
                                resolve();
                            },
                        100);
                    }
                )

                // Sollevo un'evento "echo"
                console.log('[Client] Emitted event "echo" with', { name: 'Elia' });

                await client.emit('echo', { name: 'Elia' }, 
                    (response) => {
                        console.log('[Client] Event "echo" responded with ', response);
                    }
                );

                setTimeout(
                    () => {
                        client.emit('log', { event: 'fromClient' });
                    },
                1 * 1000);


                // Disconnetto il client dopo 5 secondi
                setTimeout(() => client.disconnect(), 60 * 1000);
            },
        5 * 1000)
    }
)();