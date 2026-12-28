import { Client } from '../../src';
import { sleep, startRawServer, until } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Riconnessione del Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let client: Client;

        trackRejections();

        beforeEach(async () => { server = await startServer(); client = new Client(); });
        afterEach(
            async () => {
                await client.disconnect(1000, '', 0).catch(() => {});
                await server.stop();
            }
        );

        const open = async () => {
            await client.connect(server.url, { reconnectTimeout: 30, handshake: 'dati' });
            await until(() => client.status === 'open', 'in attesa del client');
            return server.connection();
        };

        test('Non si riconnette dopo una chiusura volontaria',
            async () => {
                await open();
                await client.disconnect();
                await sleep(80);

                expect(client.status).toBe('closed');
                expect(server.connections.length).toBe(1);
            }
        );

        test('Si riconnette con gli stessi dati se la connessione viene chiusa dal server',
            async () => {
                const socket = await open();
                await socket.disconnect(1001, '', 0);

                await server.connection(1);
                await until(() => client.status === 'open', 'in attesa della riconnessione');
                expect(server.connections[1].handshake).toBe('dati');
            }
        );

        test('disconnect annulla la riconnessione in attesa',
            async () => {
                const socket = await open();
                await socket.disconnect(1001, '', 0);
                await until(() => client.status === 'closed', 'in attesa della chiusura');

                await client.disconnect();
                await sleep(80);
                expect(server.connections.length).toBe(1);
                await expect(client.disconnect()).rejects.toThrow('already disconnected');
            }
        );

        test('disconnect interrompe un tentativo di connessione in corso',
            async () => {
                const silent = await startRawServer(() => {}, { respond: false });
                const connecting = client.connect(silent.url, { reconnectTimeout: 30 });
                const failed = expect(connecting).rejects.toThrow('closed');

                await until(() => silent.peers.length === 1, 'in attesa della connessione');
                await client.disconnect();
                await failed;
                await sleep(80);

                expect(client.status).toBe('closed');
                expect(silent.peers.length).toBe(1);
                await silent.stop();
            }
        );

        test('connect annulla la riconnessione in attesa',
            async () => {
                const socket = await open();
                await socket.disconnect(1001, '', 0);
                await until(() => client.status === 'closed', 'in attesa della chiusura');

                await client.connect(server.url);
                await sleep(80);
                expect(server.connections.length).toBe(2);
            }
        );

        test('Si può riaprire la connessione subito dopo averla chiusa',
            async () => {
                await open();

                for(let i = 0; i < 5; i++) {
                    await client.disconnect(1000, '', 0);
                    await client.connect(server.url);
                    await sleep(5);
                    expect(client.status).toBe('open');
                }
            }
        );

        test('Se il server non risponde alla chiusura la connessione caduta viene ripristinata',
            async () => {
                (client as any).heartbeatInterval = 1;
                await client.connect(server.url, { reconnectTimeout: 20 });
                await server.connection();

                // Simulo l'assenza di ping: il client chiude da solo, ma non è una chiusura voluta dall'utente
                (client as any).heartbeatInterval = 20;
                (client as any).checkHeartbeat();
                await server.connection(1);
            }
        );
    }
);
