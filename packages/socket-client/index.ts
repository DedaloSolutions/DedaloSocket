import { Client } from './src';


(
    async () => {
        try {
            // Istanzio il client
            const client = new Client();

            // Connetto il client
            await client.connect('ws://localhost:3000',
            {
                handshake: { yay: 'works' },
                reconnectTimeout: 5 * 1000
            }).catch(
                (err) => {
                    console.log(err);
                }
            )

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
            console.log('[Client] Emitted event "echo" with', { from: 'Client' });

            await client.emit('echo', { from: 'Client' }, 
                (response) => {
                    console.log('[Client] Event "echo" responded with ', response);
                }
            );

            client.emit('log', { event: 'fromClient' });
                
        } catch (exception) {
            console.error(exception);
        }
    }
)();