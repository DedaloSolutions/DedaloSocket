import { Client } from '../../src';
import { sleep, until, within } from '../helpers/raw';
import { startServer } from '../helpers/server';

type TestServer = Awaited<ReturnType<typeof startServer>>;

const request = (peer: { emit: Client['emit'] }, event: string, payload: any, timeout?: number) =>
    within(new Promise<any>((resolve, reject) => { peer.emit(event, payload, resolve, timeout).catch(reject); }), `in attesa della risposta a ${event}`);

describe('Server e Client Node',
    () => {
        let server: TestServer;
        let client: Client;

        beforeEach(
            async () => {
                server = await startServer();
                client = new Client();

                await client.connect(server.url, { handshake: { token: 'abc' } });
                await until(() => client.status === 'open', 'in attesa del client');
                await server.connection();
            }
        );

        afterEach(
            async () => {
                if(client.status === 'open')
                    await client.disconnect(1000, '', 0);

                await until(() => Object.keys(server.server.sockets).length === 0, 'in attesa della chiusura');
                await server.stop();
            }
        );

        test('Consegna i dati di handshake',
            () => {
                expect(server.connections[0].handshake).toEqual({ token: 'abc' });
                expect(server.connections[0].socket.handshake).toEqual({ token: 'abc' });
                expect(Object.keys(server.server.sockets)).toEqual([server.connections[0].uuid]);
            }
        );

        test('Scambia eventi e risposte in entrambe le direzioni',
            async () => {
                const socket = await server.connection();
                socket.on('somma', ([a, b]) => a + b);
                client.on('echo', async (data) => data);

                expect(await request(client, 'somma', [1, 2])).toBe(3);
                expect(await request(socket, 'echo', { testo: 'perché 🙂' })).toEqual({ testo: 'perché 🙂' });
            }
        );

        test.each([125, 126, 65535, 65536, 200000])('Scambia messaggi da %i caratteri in entrambe le direzioni',
            async (length) => {
                const text = 'x'.repeat(length);
                const socket = await server.connection();
                socket.on('echo', (data) => data);
                client.on('echo', (data) => data);

                expect(await request(client, 'echo', text) === text).toBe(true);
                expect(await request(socket, 'echo', text) === text).toBe(true);
            }
        );

        test('Consegna gli eventi senza risposta',
            async () => {
                const received: any[] = [];
                (await server.connection()).on('log', (data) => { received.push(data); });

                await client.emit('log', 'uno');
                await until(() => received.length === 1, 'in attesa dell\'evento');
                expect(received).toEqual(['uno']);
            }
        );

        test('Segnala il timeout di una richiesta',
            async () => {
                (await server.connection()).on('lento', () => sleep(60));

                expect(await request(client, 'lento', null, 20)).toEqual(new Error('Timeout'));
                await sleep(60);
            }
        );

        test('Smette di richiamare un handler rimosso',
            async () => {
                const socket = await server.connection();
                const handler = () => 'primo';

                socket.on('evento', handler);
                socket.on('evento', () => 'secondo');
                expect(await request(client, 'evento', null)).toBe('primo');

                socket.off('evento', handler);
                expect(await request(client, 'evento', null)).toBe('secondo');
                expect(() => socket.off('evento', handler)).toThrow('wasn\'t found');
            }
        );

        test('Rifiuta gli eventi riservati e i nomi troppo lunghi',
            async () => {
                await expect(client.emit('close', null)).rejects.toThrow('class internal event');
                await expect(client.emit('è'.repeat(128), null)).rejects.toThrow('too long');
            }
        );

        test('Notifica la chiusura ad entrambi i lati e rimuove la connessione dal server',
            async () => {
                const closed: any[] = [];
                (await server.connection()).on('close', (data) => { closed.push(data); });
                client.on('close', (data) => { closed.push(data); });

                await client.disconnect(4000, 'fine');
                await until(() => closed.length === 2, 'in attesa degli eventi di chiusura');

                expect(closed).toEqual([{ code: 4000, reason: 'fine' }, { code: 4000, reason: 'fine' }]);
                expect(client.status).toBe('closed');
                expect(server.server.sockets).toEqual({});
                await expect(client.emit('evento', null)).rejects.toThrow('not connected');
            }
        );
    }
);
