import { Client } from '../../src';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { within } from '../../../socket/ci/helpers/raw';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Rifiuto delle connessioni del Client browser',
    () => {
        trackRejections();

        test('connect fallisce se il server rifiuta i dati di handshake',
            async () => {
                const server = await startServer();
                const client = new Client();
                server.server.on('handshake', (data) => data === 'valido');

                await expect(within(client.connect(server.url, { handshake: 'altro' }), 'in attesa di connect', 500)).rejects.toThrow('1008: Connection refused');
                await client.connect(server.url, { handshake: 'valido' });
                expect(client.status).toBe('open');

                await client.disconnect();
                await server.stop();
            }
        );
    }
);
