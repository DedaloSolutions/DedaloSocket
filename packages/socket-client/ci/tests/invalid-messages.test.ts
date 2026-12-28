import { Client } from '../../src';
import { RawPeer, startRawServer, until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';

const REQUEST = Buffer.from([2, 0, 1]);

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

        // Un browser può chiudere la connessione solo con il codice 1000 o con i codici da 3000 a 4999
        test.each<[string, Buffer, number]>([
            ['un frame binario vuoto', Buffer.alloc(0), 4002],
            ['una richiesta troncata', Buffer.from([2, 0]), 4002],
            ['una richiesta con il nome troncato', Buffer.from([2, 0, 5, 97]), 4002],
            ['una risposta senza id', Buffer.from([3]), 4002],
            ['un tipo di messaggio sconosciuto', Buffer.from([200, 1, 2]), 4002],
            ['una richiesta con un JSON non valido', Buffer.concat([REQUEST, Buffer.from('a{"b":')]), 4007],
            ['una richiesta con un UTF-8 non valido', Buffer.concat([REQUEST, Buffer.from('a"'), Buffer.from([0xff, 0x22])]), 4007]
        ])('Con %s chiude la connessione',
            async (_, message, code) => {
                peer!.send(message);

                expect((await peer!.nextClose()).code).toBe(code);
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
                peer!.send(Buffer.concat([Buffer.from([3, 9]), Buffer.from('1')]));
                peer!.send(Buffer.concat([Buffer.from([2, 0, 5]), Buffer.from('close1')]));
                await until(() => errors.length === 2, 'in attesa degli eventi error');
            }
        );

        test('Un evento di nome constructor è un evento come gli altri',
            async () => {
                peer!.send(Buffer.concat([Buffer.from([2, 1, 11]), Buffer.from('constructor1')]));
                expect((await peer!.nextMessage(3)).subarray(2).toString()).toBe('null');
            }
        );
    }
);
