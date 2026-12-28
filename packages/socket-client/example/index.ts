import { Client } from '../src';


void (
    async () => {
        try {
            // Istanzio il client
            const client = new Client();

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

            // Connetto il client; Gli handler vanno impostati prima, perché i messaggi possono arrivare insieme all'handshake
            await client.connect('ws://localhost:3000',
            {
                handshake: { yay: 'works' },
                reconnectTimeout: 5 * 1000
            });

            // Sollevo un'evento "echo"
            console.log('[Client] Emitted event "echo" with', { from: 'Client' });

            client.emit('echo', { from: 'Client' },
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