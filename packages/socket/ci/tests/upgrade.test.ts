import { Duplex } from 'stream';
import { Client, Socket } from '../../src';
import { connectRaw, openRaw, startRawServer, upgradeRequest } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Conformità alla RFC 6455',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();
        beforeEach(async () => { server = await startServer(); });
        afterEach(async () => { await server.stop(); });

        test.each([
            ['con un metodo diverso da GET', upgradeRequest({}, 'POST'), 405],
            ['con un altro protocollo in Upgrade', upgradeRequest({ 'Upgrade': 'h2c' }), 400],
            ['senza chiave', upgradeRequest({ 'Sec-WebSocket-Key': undefined }), 400],
            ['con una chiave non valida', upgradeRequest({ 'Sec-WebSocket-Key': 'abc' }), 400],
            ['senza versione', upgradeRequest({ 'Sec-WebSocket-Version': undefined }), 426],
            ['con una versione diversa da 13', upgradeRequest({ 'Sec-WebSocket-Version': '8' }), 426]
        ])('Rifiuta una richiesta %s',
            async (_, request, status) => {
                const peer = await connectRaw(server.port, request);

                expect(peer.header).toMatch(new RegExp(`^HTTP/1.1 ${status} `));
                await peer.waitClosed();
                expect(server.server.sockets).toEqual({});

                if(status === 426)
                    expect(peer.header).toContain('Sec-WebSocket-Version: 13');
            }
        );

        test.each([[undefined, false], ['keep-alive', false], ['keep-alive, Upgrade', true]])('Con l\'header Connection %s la richiesta è valida: %s',
            (connection, valid) => {
                const tcp = new Duplex({ read() {}, write(_chunk, _encoding, callback) { callback(); } });
                const headers = { connection, 'upgrade': 'WebSocket', 'sec-websocket-version': '13', 'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==' };

                expect(Socket.fromUpgradeRequest({ method: 'GET', headers } as any, tcp) !== null).toBe(valid);
                tcp.destroy();
            }
        );

        test('Accetta header con maiuscole e minuscole diverse',
            async () => {
                const peer = await connectRaw(server.port, upgradeRequest({ 'Upgrade': 'WebSocket', 'Connection': 'keep-alive, Upgrade' }));
                expect(peer.header).toMatch(/^HTTP\/1.1 101 /);
            }
        );

        test.each<[string, Parameters<Awaited<ReturnType<typeof openRaw>>['send']>[1]]>([
            ['non mascherato', { masked: false }],
            ['con un bit riservato', { rsv: 4 }],
            ['con un opcode riservato', { opcode: 3 }],
            ['di controllo con un opcode riservato', { opcode: 11 }]
        ])('Il server chiude con 1002 un frame %s',
            async (_, options) => {
                const peer = await openRaw(server.port);
                peer.send(Buffer.from([1, 1]), options);
                expect((await peer.nextClose()).code).toBe(1002);
            }
        );

        test('Il Client Node chiude con 1002 un frame mascherato',
            async () => {
                const raw = await startRawServer((peer) => { peer.send('{"pingInterval":5000}'); });
                const client = new Client();
                await client.connect(raw.url);

                raw.peers[0].send(Buffer.from([0, 1]), { masked: true });
                expect((await raw.peers[0].nextClose()).code).toBe(1002);
                await raw.stop();
            }
        );
    }
);
