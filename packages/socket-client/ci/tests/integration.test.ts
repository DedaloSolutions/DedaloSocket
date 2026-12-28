import { Client } from '../../src';
import type { Socket } from '../../../socket/src';
import { sleep, until, within } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Server e Client browser',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let client: Client;
        let socket: Socket;

        trackRejections();

        beforeEach(
            async () => {
                server = await startServer();
                client = new Client();
                await client.connect(server.url, { handshake: { token: 'abc' } });
                socket = await server.connection();
            }
        );

        afterEach(
            async () => {
                await client.disconnect().catch(() => {});
                await server.stop();
            }
        );

        const request = (peer: { emit: (...args: any[]) => any }, event: string, payload: any, timeout?: number) =>
            within(new Promise<any>((resolve) => { void peer.emit(event, payload, resolve, timeout); }), `in attesa della risposta a ${event}`);

        test('Consegna i dati di handshake', () => { expect(server.connections[0].handshake).toEqual({ token: 'abc' }); });

        test.each([0, 125, 126, 65535, 65536, 500000])('Scambia messaggi con %i caratteri in entrambe le direzioni',
            async (length) => {
                const data = { testo: 'x'.repeat(length), altro: 'perché 🙂' };
                socket.on('echo', (value) => value);
                client.on('echo', async (value) => value);

                expect(await request(client, 'echo', data)).toEqual(data);
                expect(await request(socket, 'echo', data)).toEqual(data);
            }
        );

        test('Consegna gli eventi senza risposta, nell\'ordine di invio',
            async () => {
                const received: any[] = [];
                client.on('log', (data) => { received.push(data); });

                for(let i = 0; i < 50; i++)
                    await socket.emit('log', i);

                await until(() => received.length === 50, 'in attesa degli eventi');
                expect(received).toEqual(Array.from({ length: 50 }, (_, i) => i));
            }
        );

        test('Segnala il timeout di una richiesta',
            async () => {
                socket.on('lento', () => sleep(60));
                expect(await request(client, 'lento', null, 20)).toEqual(new Error('Timeout'));
                await sleep(60);
            }
        );

        test('Smette di richiamare un handler rimosso',
            async () => {
                const handler = () => 'primo';
                client.on('evento', handler);
                client.on('evento', () => 'secondo');
                expect(await request(socket, 'evento', null)).toBe('primo');

                client.off('evento', handler);
                expect(await request(socket, 'evento', null)).toBe('secondo');
                expect(() => client.off('evento', handler)).toThrow('wasn\'t found');

                client.off('evento');
                expect(await request(socket, 'evento', null)).toBe(null);
            }
        );

        test('Rifiuta gli eventi riservati, i nomi troppo lunghi e l\'invio senza connessione',
            async () => {
                expect(() => client.emit('close', null)).toThrow('class internal event');
                expect(() => client.emit('è'.repeat(128), null)).toThrow('too long');
                await client.disconnect();
                expect(() => client.emit('evento', null)).toThrow('not connected');
            }
        );

        test('Notifica la chiusura ad entrambi i lati; Con una ragione non valida la connessione resta aperta',
            async () => {
                const closed: any[] = [];
                socket.on('close', (data) => { closed.push(data); });
                client.on('close', ({ code, reason }) => { closed.push({ code, reason }); });

                await expect(client.disconnect(1000, 'x'.repeat(124))).rejects.toBeDefined();
                expect(client.status).toBe('open');

                await client.disconnect(4000, 'fine');
                await until(() => closed.length === 2, 'in attesa degli eventi di chiusura');
                expect(closed).toEqual([{ code: 4000, reason: 'fine' }, { code: 4000, reason: 'fine' }]);
            }
        );
    }
);
