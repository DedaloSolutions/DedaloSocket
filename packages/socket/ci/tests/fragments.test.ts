import { Client, Server } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { openRaw, startRawServer, until } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Messaggi frammentati',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();

        beforeEach(
            async () => {
                server = await startServer(new Server({ maxPayload: 1000 }));
                server.server.on('connection', (_, socket) => { socket.on('echo', (data) => data); });
            }
        );

        afterEach(async () => { await server.stop(); });

        test('Il server ricompone i frammenti, anche vuoti o intervallati da un ping',
            async () => {
                const peer = await openRaw(server.port);
                const message = request(1, 'echo', 'frammentato');

                peer.send(message.subarray(0, 4), { fin: false });
                peer.send('', { opcode: 0, fin: false });
                peer.send('ping', { opcode: 9 });
                peer.send(message.subarray(4, 9), { opcode: 0, fin: false });
                peer.send(message.subarray(9), { opcode: 0 });

                expect((await peer.next((frame) => frame.opcode === 10)).payload.toString()).toBe('ping');
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'frammentato' });

                // Il messaggio successivo non deve risentire del precedente
                peer.send(request(2, 'echo', 'intero'));
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 2, payload: 'intero' });
            }
        );

        test('Il Client Node ricompone i frammenti',
            async () => {
                const raw = await startRawServer((peer) => { peer.send('{"pingInterval":5000}'); });
                const client = new Client();
                client.on('echo', (data) => data);
                await client.connect(raw.url);

                const message = request(1, 'echo', 'frammentato');
                raw.peers[0].send(message.subarray(0, 4), { fin: false });
                raw.peers[0].send(message.subarray(4), { opcode: 0 });

                expect(readResponse(await raw.peers[0].nextMessage(3))).toEqual({ id: 1, payload: 'frammentato' });
                await raw.stop();
            }
        );

        test('Una continuazione senza un messaggio iniziato chiude con 1002',
            async () => {
                const peer = await openRaw(server.port);
                peer.send('a', { opcode: 0 });
                expect((await peer.nextClose()).code).toBe(1002);
            }
        );

        test('Un nuovo messaggio prima del termine del precedente chiude con 1002',
            async () => {
                const peer = await openRaw(server.port);
                peer.send(request(1, 'echo'), { fin: false });
                peer.send(request(2, 'echo'));
                expect((await peer.nextClose()).code).toBe(1002);
            }
        );

        test('La dimensione massima vale per la somma dei frammenti',
            async () => {
                const peer = await openRaw(server.port);
                peer.send(Buffer.alloc(600), { fin: false });
                peer.send(Buffer.alloc(401), { opcode: 0, fin: false });
                expect((await peer.nextClose()).code).toBe(1009);
                await until(() => Object.keys(server.server.sockets).length === 0, 'in attesa della chiusura');
            }
        );

        test.each([['frammentati', Buffer.from('a'), false], ['oltre 125 byte', Buffer.alloc(126), true]])('I frame di controllo %s chiudono con 1002',
            async (_, payload, fin) => {
                const peer = await openRaw(server.port);
                peer.send(payload, { opcode: 9, fin });
                expect((await peer.nextClose()).code).toBe(1002);
            }
        );
    }
);
