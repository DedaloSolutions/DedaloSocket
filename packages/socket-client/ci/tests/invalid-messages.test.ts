import { Client } from '../../src';
import { INVALID_MESSAGES, readResponse, request, response } from '../../../socket/ci/helpers/messages';
import { RawPeer, startRawServer, until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';

describe('Messaggi non validi ricevuti dal Client browser',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;
        let peer: RawPeer | undefined;
        let client: Client;
        let errors: unknown[];

        trackRejections();

        beforeEach(
            async () => {
                peer = undefined;

                // Gli eventi di un client del test precedente non devono finire tra quelli del nuovo
                const received: any[] = errors = [];

                server = await startRawServer((connected) => { peer = connected; connected.send('{"pingInterval":5000}'); });
                client = new Client();
                client.on('error', (error) => { received.push(error); });
                await client.connect(server.url);
                await until(() => client.status === 'open' && peer != undefined, 'in attesa del client');
            }
        );

        afterEach(async () => { await server.stop(); });

        // Un browser può chiudere la connessione solo con il codice 1000 o con i codici da 3000 a 4999: 1002 diventa 4002 e 1007 diventa 4007
        // Il client non invia ping, quindi non ha motivo di leggere il contenuto dei pong
        test.each(INVALID_MESSAGES.filter(([name]) => name !== 'un pong vuoto'))('Con %s chiude la connessione',
            async (_, message, code) => {
                peer!.send(message);

                expect((await peer!.nextClose()).code).toBe(code + 3000);
                expect(errors.length).toBe(1);
            }
        );

        test('Un messaggio testuale genera un errore, ma non chiude la connessione',
            async () => {
                peer!.send('ciao', { opcode: 1 });
                await until(() => errors.length === 1, 'in attesa dell\'evento error');
                expect(errors[0]).toEqual(new Error('Received non-standard text message: ciao'));
                expect(client.status).toBe('open');
            }
        );

        test('Una risposta senza richiesta e un evento riservato generano un errore',
            async () => {
                peer!.send(response(9));
                peer!.send(request(0, 'close'));
                await until(() => errors.length === 2, 'in attesa degli eventi error');
            }
        );

        test('Un evento di nome constructor è un evento come gli altri',
            async () => {
                peer!.send(request(1, 'constructor'));
                expect(readResponse(await peer!.nextMessage(3)).payload).toBe(null);
            }
        );
    }
);
