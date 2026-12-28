import { Client } from '../../src';
import { RawPeer, startRawServer, until } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';

describe('Dati inviati dal Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;
        let client: Client;
        let peer: RawPeer;

        trackRejections();

        beforeEach(
            async () => {
                server = await startRawServer((connected) => { connected.send('{"pingInterval":5000}'); });
                client = new Client();
                await client.connect(server.url);
                peer = server.peers[0];
            }
        );

        afterEach(async () => { await server.stop(); });

        test('Il frame di chiusura è mascherato, sia chiudendo sia rispondendo ad una chiusura',
            async () => {
                await client.disconnect(1000, '', 0);
                expect((await peer.nextClose()).masked).toBe(true);

                await client.connect(server.url);
                server.peers[1].send(Buffer.from([3, 232]), { opcode: 8 });
                expect(await server.peers[1].nextClose()).toEqual({ code: 1000, reason: '', masked: true });
            }
        );

        test('Il pong contiene solo il tipo e il contenuto del ping',
            async () => {
                peer.send(Buffer.from([0, 7]));
                expect(await peer.nextMessage(1)).toEqual(Buffer.from([1, 7]));
            }
        );

        test('L\'header Host contiene la porta, se non è quella predefinita',
            async () => {
                await until(() => peer.header !== '', 'in attesa della richiesta');
                expect(peer.header).toContain(`\r\nHost: 127.0.0.1:${server.port}\r\n`);
            }
        );

        test('La richiesta contiene percorso e parametri, anche senza percorso o protocollo',
            async () => {
                const cases = [['/a/b?c=1', '/a/b?c=1'], ['?c=1', '/?c=1'], ['', '/']];

                for(const [suffix, path] of cases) {
                    await client.disconnect(1000, '', 0);
                    await client.connect(server.url + suffix);
                    expect(server.peers[server.peers.length - 1].header).toContain(`GET ${path} HTTP/1.1\r\n`);
                }

                await client.disconnect(1000, '', 0);
                await client.connect(server.url.replace('ws://', ''));
                expect(client.status).toBe('open');
            }
        );
    }
);
