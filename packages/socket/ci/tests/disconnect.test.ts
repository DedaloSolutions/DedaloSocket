import { Client } from '../../src';
import { request } from '../helpers/messages';
import { openRaw, sleep, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const CLOSE = Buffer.from([3, 232]);

describe('Chiusura della connessione',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();
        beforeEach(async () => { server = await startServer(); });
        afterEach(async () => { await server.stop(); });

        test('disconnect attende il frame di chiusura anche se prima arrivano altri messaggi',
            async () => {
                const peer = await openRaw(server.port);
                const socket = await server.connection();
                const received: any[] = [];
                socket.on('evento', (data) => { received.push(data); });

                const result = socket.disconnect(1000, 'fine', 500);
                await peer.nextClose();
                peer.send(request(0, 'evento', 'ultimo'));
                await sleep(20);
                peer.send(CLOSE, { opcode: 8 });

                await within(result, 'in attesa di disconnect', 300);
                expect(received).toEqual(['ultimo']);
                expect(socket.status).toBe('closed');
            }
        );

        test('Il timeout di disconnect viene annullato dopo la chiusura',
            async () => {
                const peer = await openRaw(server.port);
                const socket = await server.connection();
                const clear = jest.spyOn(globalThis, 'clearTimeout');
                const set = jest.spyOn(globalThis, 'setTimeout');

                const result = socket.disconnect(1000, '', 54321);
                const timer = set.mock.results[set.mock.calls.findIndex(([, ms]) => ms === 54321)].value;
                await peer.nextClose();
                peer.send(CLOSE, { opcode: 8 });
                await result;

                const cleared = clear.mock.calls.some(([value]) => value === timer);
                clearTimeout(timer);
                clear.mockRestore();
                set.mockRestore();
                expect(cleared).toBe(true);
            }
        );

        test('disconnect termina se l\'altro lato chiude la connessione TCP senza rispondere',
            async () => {
                const peer = await openRaw(server.port);
                const result = (await server.connection()).disconnect(1000, '', 1000);
                await peer.nextClose();
                peer.socket.destroy();
                await within(result, 'in attesa di disconnect', 300);
            }
        );

        test('disconnect fallisce, chiudendo comunque, se la risposta non arriva in tempo',
            async () => {
                const peer = await openRaw(server.port);
                const socket = await server.connection();

                await expect(socket.disconnect(1000, '', 30)).rejects.toThrow('Timeout');
                expect(socket.status).toBe('closed');
                await peer.waitClosed();
            }
        );

        test('Dopo il frame di chiusura non vengono inviati altri dati',
            async () => {
                const peer = await openRaw(server.port);
                const socket = await server.connection();
                socket.on('evento', () => 'risposta');

                const result = socket.disconnect(1000, '', 500);
                await peer.nextClose();
                peer.send('ping', { opcode: 9 });
                peer.send(request(1, 'evento'));
                await sleep(20);
                peer.send(CLOSE, { opcode: 8 });
                await result;
                await peer.waitClosed();
                expect(peer.frames).toEqual([]);
            }
        );

        test('Server e Client Node possono chiudere insieme',
            async () => {
                const client = new Client();
                await client.connect(server.url);
                const socket = await server.connection();

                await within(Promise.all([client.disconnect(), socket.disconnect()]), 'in attesa della chiusura', 500);
                expect([client.status, socket.status]).toEqual(['closed', 'closed']);
            }
        );
    }
);

