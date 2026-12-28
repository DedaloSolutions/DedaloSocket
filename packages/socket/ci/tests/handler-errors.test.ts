import { Client, Socket } from '../../src';
import { sleep, until, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const SECRET = new Error('password del database: 1234');

describe('Errori negli handler dell\'utente',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let client: Client;
        let socket: Socket;
        let clientErrors: Error[];

        trackRejections();

        beforeEach(
            async () => {
                const errors: Error[] = clientErrors = [];

                server = await startServer();
                client = new Client();
                client.on('error', (error) => { errors.push(error); });
                await client.connect(server.url);
                await until(() => client.status === 'open', 'in attesa del client');
                socket = await server.connection();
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

        const request = (peer: Client | Socket, event: string, payload: any = null) =>
            within(new Promise<any>((resolve, reject) => { peer.emit(event, payload, resolve).catch(reject); }), 'in attesa della risposta', 400);

        test.each([
            ['un\'eccezione', () => { throw SECRET; }],
            ['una promise respinta', async () => { await sleep(1); throw SECRET; }],
            ['un valore non convertibile in JSON', () => BigInt(10)]
        ])('Con %s chi attende riceve un errore generico e quello completo resta locale',
            async (_, handler) => {
                socket.on('evento', handler);
                client.on('evento', handler);

                expect(await request(client, 'evento')).toEqual(new Error('The remote handler failed'));
                expect(await request(socket, 'evento')).toEqual(new Error('The remote handler failed'));

                expect(server.errors.length).toBe(1);
                expect(clientErrors.length).toBe(1);
                expect(client.status).toBe('open');
            }
        );

        test('L\'errore completo arriva all\'evento error locale',
            async () => {
                socket.on('evento', () => { throw SECRET; });
                await client.emit('evento', null);

                await until(() => server.errors.length === 1, 'in attesa dell\'evento error');
                expect(server.errors[0]).toBe(SECRET);
            }
        );

        test('Un errore nel callback di una risposta arriva all\'evento error',
            async () => {
                socket.on('evento', () => 1);
                socket.on('sospeso', () => new Promise(() => {}));
                await client.emit('evento', null, () => { throw SECRET; });
                await client.emit('evento', null, async () => { throw SECRET; });
                await client.emit('sospeso', null, () => { throw SECRET; }, 1);

                await until(() => clientErrors.length === 3, 'in attesa degli eventi error');
                expect(clientErrors).toEqual([SECRET, SECRET, SECRET]);
                expect(client.status).toBe('open');
            }
        );

        test('Un errore nell\'evento connection arriva all\'evento error del socket',
            async () => {
                server.server.on('connection', () => { throw SECRET; });
                server.server.on('connection', async () => { throw SECRET; });

                const other = new Client();
                await other.connect(server.url);
                await server.connection(1);
                await until(() => server.errors.length === 2, 'in attesa degli eventi error');
                await other.disconnect(1000, '', 0);
            }
        );

        test('Un errore nell\'evento close non impedisce agli altri handler di essere richiamati',
            async () => {
                const closed: number[] = [];
                socket.on('close', () => { throw SECRET; });
                socket.on('close', async () => { throw SECRET; });
                socket.on('close', ({ code }) => { closed.push(code); });

                await client.disconnect(1000, '', 0);
                await until(() => closed.length === 1 && server.errors.length === 2, 'in attesa degli eventi');
            }
        );

        test('Un errore nell\'evento error viene segnalato come warning, senza richiamare di nuovo l\'evento',
            async () => {
                const warning = jest.spyOn(process, 'emitWarning').mockImplementation(() => {});
                socket.on('error', () => { throw SECRET; });
                socket.on('evento', () => { throw new Error('primo'); });

                await client.emit('evento', null);
                await until(() => warning.mock.calls.length === 1, 'in attesa del warning');
                expect(warning).toHaveBeenCalledWith(SECRET);
                expect(server.errors.length).toBe(1);
                warning.mockRestore();
            }
        );

        test('Un dato non convertibile in JSON respinge emit senza lasciare richieste in sospeso',
            async () => {
                const callback = jest.fn();

                await expect(client.emit('evento', BigInt(10), callback, 20)).rejects.toThrow('BigInt');
                await sleep(40);
                expect(callback).not.toHaveBeenCalled();
            }
        );

        test('Un dato undefined viene inviato come null',
            async () => {
                socket.on('evento', (data) => ({ data }));
                expect(await request(client, 'evento', undefined)).toEqual({ data: null });
            }
        );
    }
);
