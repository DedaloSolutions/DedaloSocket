import { Client } from '../../src';
import type { Socket } from '../../../socket/src';
import { sleep, until, within } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

const SECRET = new Error('password del database: 1234');

describe('Errori negli handler dell\'utente nel Client browser',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let client: Client;
        let socket: Socket;
        let errors: unknown[];

        trackRejections();

        beforeEach(
            async () => {
                const received: unknown[] = errors = [];

                server = await startServer();
                client = new Client();
                client.on('error', (error) => { received.push(error); });
                await client.connect(server.url);
                socket = await server.connection();
                await until(() => client.status === 'open', 'in attesa del client');
            }
        );

        afterEach(
            async () => {
                if(client.status === 'open')
                    await client.disconnect();

                await until(() => Object.keys(server.server.sockets).length === 0, 'in attesa della chiusura');
                await server.stop();
            }
        );

        test.each([
            ['un\'eccezione', () => { throw SECRET; }],
            ['una promise respinta', async () => { await sleep(1); throw SECRET; }],
            ['un valore non convertibile in JSON', () => BigInt(10)]
        ])('Con %s chi attende riceve un errore generico e quello completo resta locale',
            async (_, handler) => {
                socket.on('evento', handler);
                client.on('evento', handler);

                expect(await within(new Promise((resolve) => { client.emit('evento', null, resolve); }), 'in attesa del server', 400)).toEqual(new Error('The remote handler failed'));
                expect(await within(new Promise((resolve, reject) => { socket.emit('evento', null, resolve).catch(reject); }), 'in attesa del client', 400)).toEqual(new Error('The remote handler failed'));
                expect(errors.length).toBe(1);
                expect(server.errors.length).toBe(1);
            }
        );

        test('Un errore nel callback di una risposta arriva all\'evento error',
            async () => {
                socket.on('evento', () => 1);
                socket.on('sospeso', () => new Promise(() => {}));
                client.emit('evento', null, () => { throw SECRET; });
                client.emit('evento', null, async () => { throw SECRET; });
                client.emit('sospeso', null, () => { throw SECRET; }, 1);

                await until(() => errors.length === 3, 'in attesa degli eventi error');
                expect(errors).toEqual([SECRET, SECRET, SECRET]);
            }
        );

        test('Un errore nell\'evento close arriva all\'evento error',
            async () => {
                client.on('close', () => { throw SECRET; });
                client.on('close', async () => { throw SECRET; });
                await client.disconnect();
                await until(() => errors.length === 2, 'in attesa degli eventi error');
            }
        );

        test('Un dato non convertibile in JSON fa fallire emit senza lasciare richieste in sospeso',
            async () => {
                const callback = jest.fn();

                expect(() => client.emit('evento', BigInt(10), callback, 20)).toThrow('BigInt');
                await sleep(40);
                expect(callback).not.toHaveBeenCalled();
            }
        );

        test('Un dato undefined viene inviato come null',
            async () => {
                socket.on('evento', (data) => ({ data }));
                expect(await within(new Promise((resolve) => { client.emit('evento', undefined, resolve); }), 'in attesa della risposta')).toEqual({ data: null });
            }
        );
    }
);
