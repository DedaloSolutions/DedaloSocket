import { Client } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { RawPeer, acceptResponse, connectRaw, openRaw, rawFrame, sleep, startRawServer, upgradeRequest } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const HELLO = '{"pingInterval":5000}';

/**
 * Invia i dati in pacchetti separati, della dimensione indicata
 */
async function writeInChunks(peer: RawPeer, data: Buffer, size: number): Promise<void> {
    for(let i = 0; i < data.length; i += size) {
        peer.socket.write(data.subarray(i, i + size));
        await sleep(1);
    }
}

describe('Dati divisi o uniti in modo diverso dai messaggi, ricevuti dal server',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();

        beforeEach(
            async () => {
                server = await startServer();
                server.server.on('connection', (_, socket) => { socket.on('echo', (data) => data); });
            }
        );

        afterEach(async () => { await server.stop(); });

        test('Ricompone i messaggi ricevuti un byte alla volta, handshake compreso',
            async () => {
                const peer = await connectRaw(server.port);
                peer.socket.setNoDelay(true);

                await writeInChunks(peer, rawFrame('{"token":1}', { masked: true }), 1);
                await writeInChunks(peer, rawFrame(request(1, 'echo', 'x'.repeat(130)), { masked: true }), 1);

                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'x'.repeat(130) });
                expect(server.connections[0].handshake).toEqual({ token: 1 });
            }
        );

        test('Ricompone un messaggio grande diviso in più pacchetti',
            async () => {
                const peer = await openRaw(server.port);
                const text = 'dedalo'.repeat(10000);

                await writeInChunks(peer, rawFrame(request(1, 'echo', text), { masked: true }), 7919);
                expect(readResponse(await peer.nextMessage(3)).payload === text).toBe(true);
            }
        );

        test('Gestisce i messaggi arrivati insieme all\'handshake',
            async () => {
                const peer = await connectRaw(server.port);

                peer.socket.write(Buffer.concat([rawFrame('null', { masked: true }), rawFrame(request(1, 'echo', 'a'), { masked: true }), rawFrame(request(2, 'echo', 'b'), { masked: true })]));

                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'a' });
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 2, payload: 'b' });
            }
        );

        test('Gestisce i messaggi arrivati insieme alla richiesta di upgrade',
            async () => {
                const early = Buffer.concat([Buffer.from(upgradeRequest()), rawFrame('null', { masked: true }), rawFrame(request(1, 'echo', 'a'), { masked: true })]);
                const peer = await connectRaw(server.port, early);

                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'a' });
            }
        );

        test('Gestisce i messaggi arrivati insieme ad un evento riservato',
            async () => {
                const peer = await openRaw(server.port);
                peer.socket.write(Buffer.concat([rawFrame(request(0, 'close'), { masked: true }), rawFrame(request(1, 'echo', 'a'), { masked: true })]));

                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'a' });
            }
        );
    }
);

describe('Dati divisi o uniti in modo diverso dai messaggi, ricevuti dal Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>> | undefined;

        trackRejections();
        afterEach(async () => { await server?.stop(); });

        test('Ricompone la risposta HTTP e i messaggi ricevuti un byte alla volta',
            async () => {
                server = await startRawServer(
                    async (peer) => {
                        const key = /sec-websocket-key: (.*)/i.exec(peer.header)![1];
                        peer.socket.setNoDelay(true);
                        await writeInChunks(peer, Buffer.concat([Buffer.from(acceptResponse(key)), rawFrame(HELLO), rawFrame(request(1, 'echo', 'ciao'))]), 1);
                    },
                { respond: false });

                const client = new Client();
                client.on('echo', (data) => data);
                await client.connect(server.url);

                expect(readResponse(await server.peers[0].nextMessage(3))).toEqual({ id: 1, payload: 'ciao' });
            }
        );

        test('Gestisce i messaggi arrivati insieme ad un evento riservato',
            async () => {
                server = await startRawServer((peer) => { peer.socket.write(Buffer.concat([rawFrame(HELLO), rawFrame(request(0, 'close')), rawFrame(request(1, 'echo', 'a'))])); });

                const client = new Client();
                client.on('echo', (data) => data);
                await client.connect(server.url);

                expect(readResponse(await server.peers[0].nextMessage(3))).toEqual({ id: 1, payload: 'a' });
            }
        );
    }
);
