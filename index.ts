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
                console.log('Server running at http://localhost:3000/');
            }
        );


        const serverWebsocket = new Server();
        await serverWebsocket.listen(server);

        serverWebsocket.on('connection',
            async (uuid, socket, handsocket) => {
                console.log('Client connected with uuid ' + uuid);

                socket.on('echo', 
                    (data) => {
                        return data;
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

                socket.emit('echo', { surname: 'Ravera' },
                    (response) => {
                        console.log('Event "echo" responded with ', response);
                    }
                )
            }
        );





        setTimeout(
            async () => {
                const client = new Client();

                await client.connect({
                    url: 'ws://localhost:3000',
                    // reconnectTimeout: 5 * 1000
                });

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

                client.on('echo', 
                    (data) => {
                        return data;
                    }
                )

                /*
                client.emit('echo', { name: 'Elia' }, 
                    (response) => {
                        console.log('Event "echo" responded with ', response);
                    }
                );
                */

                setTimeout(
                    () => {
                        client.disconnect();
                    },
                5 * 1000);
            },
        5 * 1000)
    }
)();