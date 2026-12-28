import { Client } from '../../src';
import { sleep, startRawServer, until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Riconnessione del Client browser',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let client: Client;

        trackRejections();

        beforeEach(async () => { server = await startServer(); client = new Client(); });
        afterEach(
            async () => {
                await client.disconnect().catch(() => {});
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
                await expect(client.disconnect()).rejects.toThrow('isn\'t connected');
            }
        );

        test('disconnect interrompe un tentativo di connessione in corso',
            async () => {
                const silent = await startRawServer(() => {}, { respond: false });
                const failed = expect(client.connect(silent.url, { reconnectTimeout: 30 })).rejects.toBeDefined();

                await until(() => silent.peers.length === 1, 'in attesa della connessione');
                await client.disconnect();
                await failed;
                await sleep(80);

                expect(client.status).toBe('closed');
                // Il WebSocket di Node 22 riapre una connessione TCP senza usarla: conto solo le richieste di upgrade
                expect(silent.peers.filter((peer) => peer.header !== '').length).toBe(1);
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
                await until(() => client.status === 'open', 'in attesa del client');
                expect(server.connections.length).toBe(2);
            }
        );
    }
);
