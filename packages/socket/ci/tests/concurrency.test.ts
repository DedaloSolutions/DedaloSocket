import { Client } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { openRaw, rawFrame, sleep, startRawServer, within } from '../helpers/raw';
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

        test('Oltre 255 richieste in attesa ricevono ciascuna la propria risposta',
            async () => {
                const server = await startServer();
                const client = new Client();
                await client.connect(server.url);
                const socket = await server.connection();

                // Le risposte partono solo quando tutte le richieste sono in attesa
                let release = () => {};
                let count = 0;
                const all = new Promise<void>((resolve) => { release = resolve; });
                const handler = async (data: number) => {
                    if(++count === 600)
                        release();

                    await all;
                    return data;
                };

                socket.on('echo', handler);
                client.on('echo', handler);

                const values = Array.from({ length: 300 }, (_, i) => i);
                const send = (peer: any) => values.map((i) => new Promise((resolve) => { void peer.emit('echo', i, resolve); }));

                const responses = await within(Promise.all([Promise.all(send(client)), Promise.all(send(socket))]), 'in attesa delle risposte', 1500);
                expect(responses).toEqual([values, values]);

                await client.disconnect();
                await server.stop();
            }
        );

        test('Gli id ripartono da 1 dopo il massimo, saltando quelli ancora in attesa',
            async () => {
                const server = await startServer();
                const client = new Client();
                await client.connect(server.url);
                (await server.connection()).on('echo', async (data) => { await sleep(20); return data; });

                const send = (value: string) => new Promise((resolve) => { void client.emit('echo', value, resolve); });

                const first = send('primo');                        // Id 1, ancora in attesa
                (client as any).requestId = 0xffffffff;
                const others = [send('massimo'), send('ripartito'), send('successivo')];

                expect(await within(Promise.all([first, ...others]), 'in attesa delle risposte')).toEqual(['primo', 'massimo', 'ripartito', 'successivo']);
                expect((client as any).requestId).toBe(4);

                await client.disconnect();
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
