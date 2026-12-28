import { Client } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { openRaw, rawFrame, sleep, startRawServer } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Richieste contemporanee',
    () => {
        trackRejections();

        // Due richieste nello stesso pacchetto TCP
        const packet = (masked: boolean) => Buffer.concat([rawFrame(request(1, 'lento'), { masked }), rawFrame(request(2, 'veloce'), { masked })]);

        test('Un handler lento del server non blocca i messaggi dello stesso pacchetto',
            async () => {
                const server = await startServer();
                const peer = await openRaw(server.port);
                const socket = await server.connection();
                socket.on('lento', async () => { await sleep(100); return 'lento'; });
                socket.on('veloce', () => 'veloce');

                peer.socket.write(packet(true));
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 2, payload: 'veloce' });
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'lento' });
                await server.stop();
            }
        );

        test('Un handler lento del Client Node non blocca i messaggi dello stesso pacchetto',
            async () => {
                const server = await startRawServer((peer) => { peer.send('{"pingInterval":5000}'); });
                const client = new Client();
                client.on('lento', async () => { await sleep(100); return 'lento'; });
                client.on('veloce', () => 'veloce');
                await client.connect(server.url);

                server.peers[0].socket.write(packet(false));
                expect(readResponse(await server.peers[0].nextMessage(3))).toEqual({ id: 2, payload: 'veloce' });
                expect(readResponse(await server.peers[0].nextMessage(3))).toEqual({ id: 1, payload: 'lento' });
                await server.stop();
            }
        );

        test('Un handler che non termina non impedisce la chiusura',
            async () => {
                const server = await startServer();
                const peer = await openRaw(server.port);
                (await server.connection()).on('infinito', () => new Promise(() => {}));

                peer.socket.write(Buffer.concat([rawFrame(request(1, 'infinito'), { masked: true }), rawFrame(Buffer.from([3, 232]), { opcode: 8, masked: true })]));
                expect((await peer.nextClose()).code).toBe(1000);
                await server.stop();
            }
        );
    }
);
