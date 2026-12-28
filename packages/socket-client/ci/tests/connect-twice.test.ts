import { Client } from '../../src';
import { sleep } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Chiamate ripetute a connect',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        const client = new Client();

        trackRejections();
        beforeEach(async () => { server = await startServer(); });
        afterEach(async () => { await client.disconnect(); await server.stop(); });

        test('Con una connessione aperta fallisce senza chiuderla',
            async () => {
                await client.connect(server.url);
                await expect(client.connect(server.url)).rejects.toThrow('already');

                await sleep(20);
                expect(client.status).toBe('open');
                expect(server.connections[0].socket.status).toBe('open');
            }
        );

        test('Con una connessione in corso fallisce senza interromperla',
            async () => {
                const first = client.connect(server.url);
                await expect(client.connect(server.url)).rejects.toThrow('already');

                await first;
                expect(client.status).toBe('open');
                expect(server.connections.length).toBe(1);
            }
        );
    }
);
