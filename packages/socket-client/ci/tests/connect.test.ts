import { Client } from '../../src';
import { sleep, startRawServer, within } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';

const HELLO = '{"pingInterval":5000}';

describe('Connessione del Client browser',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;
        let client: Client;

        trackRejections();
        beforeEach(() => { client = new Client(); });
        afterEach(
            async () => {
                await server.stop();
                await client.disconnect().catch(() => {});
            }
        );

        test('connect termina, e l\'evento open viene sollevato, quando lo stato è open',
            async () => {
                server = await startRawServer(async (peer) => { await sleep(40); peer.send(HELLO); });
                const seen: string[] = [];

                client.on('open', () => { seen.push(client.status); client.emit('pronto', null); });
                await client.connect(server.url);

                expect(client.status).toBe('open');
                expect(seen).toEqual(['open']);
                expect((await server.peers[0].nextMessage(2)).toString()).toContain('pronto');
            }
        );

        test.each([['non invia i suoi dati', undefined], ['invia dati non validi', '{no'], ['invia dati di un altro protocollo', '"ciao"']])(
            'connect fallisce se il server %s',
            async (_, hello) => {
                server = await startRawServer((peer) => { if(hello != undefined) peer.send(hello); });

                await expect(within(client.connect(server.url, { connectTimeout: 60 }), 'in attesa di connect', 300)).rejects.toThrow(hello == undefined ? 'Timeout' : 'Invalid');
                expect(client.status).not.toBe('open');
            }
        );

        test('connect fallisce se il server non risponde alla richiesta di upgrade',
            async () => {
                server = await startRawServer(() => {}, { respond: false });
                await expect(within(client.connect(server.url, { connectTimeout: 60 }), 'in attesa di connect', 300)).rejects.toThrow('Timeout');
                expect(client.status).toBe('closed');
            }
        );

        test('connect fallisce se il server chiude prima di inviare i suoi dati',
            async () => {
                server = await startRawServer((peer) => { peer.send(Buffer.from([0x03, 0xf0]), { opcode: 8 }); peer.socket.end(); });
                await expect(within(client.connect(server.url), 'in attesa di connect', 300)).rejects.toThrow('1008');
            }
        );
    }
);
