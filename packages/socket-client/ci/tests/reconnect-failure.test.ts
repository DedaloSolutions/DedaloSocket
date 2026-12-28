import { Client } from '../../src';
import { until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Riconnessione fallita del Client browser',
    () => {
        trackRejections();

        test('Notifica l\'errore e ritenta, senza promise respinte non gestite',
            async () => {
                const server = await startServer();
                const client = new Client();
                let errors = 0;

                client.on('error', () => { errors++; });
                await client.connect(server.url, { reconnectTimeout: 10 });
                await server.connection();
                await server.stop();

                await until(() => errors >= 3, 'in attesa di più tentativi');

                // Interrompo i tentativi
                (client as any).reconnectTimeout = null;
            }
        );
    }
);
