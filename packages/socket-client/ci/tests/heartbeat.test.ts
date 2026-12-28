import { Client } from '../../src';
import { sleep, startRawServer, until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Ping tra server e client',
    () => {
        trackRejections();

        test('Il client risponde ai ping e la connessione resta aperta',
            async () => {
                const server = await startServer();
                const client = new Client();
                server.server.on('connection', (_, socket) => { Object.assign(socket, { pingInterval: 10, pingTimeout: 200 }); });
                await client.connect(server.url);

                const socket = await server.connection();
                const first = (socket as any).pingId;
                await until(() => (socket as any).pingId > first + 5, 'in attesa di più ping');

                expect(client.status).toBe('open');
                expect(server.errors).toEqual([]);
                await client.disconnect();
                await server.stop();
            }
        );

        test('Senza ping dal server il client chiude la connessione e si riconnette',
            async () => {
                // Il client attende 500 ms oltre l'intervallo dichiarato dal server
                const server = await startRawServer((peer) => { peer.send('{"pingInterval":-450}'); });
                const client = new Client();
                await client.connect(server.url, { reconnectTimeout: 10 });

                // Finché arrivano i ping la connessione resta aperta
                for(let i = 0; i < 6; i++) {
                    await sleep(20);
                    server.peers[0].send(Buffer.from([0, i]));
                }

                expect(server.peers.length).toBe(1);

                // Smettendo di inviarli il client chiude
                expect((await server.peers[0].nextClose()).code).toBe(1000);
                server.peers[0].send(Buffer.from([3, 232]), { opcode: 8 });
                server.peers[0].socket.end();
                await until(() => server.peers.length === 2, 'in attesa della riconnessione');

                await until(() => client.status === 'open', 'in attesa della connessione');
                await Promise.all([client.disconnect(), server.peers[1].nextClose().then(() => { server.peers[1].send(Buffer.from([3, 232]), { opcode: 8 }); server.peers[1].socket.end(); })]);
                await server.stop();
            }
        );
    }
);
