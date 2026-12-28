import { Client, Server } from '../../src';
import { request } from '../helpers/messages';
import { connectRaw, openRaw, sleep, until, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const MIB = 1024 * 1024;

describe('Connessioni interrotte',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();
        afterEach(async () => { await server.stop(); });

        const count = () => Object.keys(server.server.sockets).length;

        test.each([['chiude', 'end'], ['interrompe', 'resetAndDestroy']] as const)('Il server dimentica chi %s la connessione prima dell\'handshake',
            async (_, method) => {
                server = await startServer();
                const peer = await connectRaw(server.port);
                expect(count()).toBe(1);

                peer.socket[method]();
                await until(() => count() === 0, 'in attesa della rimozione');
            }
        );

        test('Il server chiude chi non completa l\'handshake in tempo',
            async () => {
                server = await startServer(new Server({ handshakeTimeout: 50 }));
                const silent = await connectRaw(server.port);
                const open = await openRaw(server.port);

                expect((await silent.nextClose()).code).toBe(1002);
                await silent.waitClosed();
                await sleep(30);
                expect(count()).toBe(1);
                expect(open.closed).toBe(false);
            }
        );

        test.each([['chiude', 'end'], ['interrompe', 'resetAndDestroy']] as const)('Il server notifica con 1006 chi %s la connessione TCP',
            async (_, method) => {
                server = await startServer();
                const peer = await openRaw(server.port);
                const closed: any[] = [];
                (await server.connection()).on('close', (data) => { closed.push(data); });

                peer.socket[method]();
                await until(() => closed.length > 0, 'in attesa dell\'evento close');
                await sleep(20);
                expect(closed).toEqual([{ code: 1006, reason: '' }]);
                expect(count()).toBe(0);
            }
        );

        test('Il Client Node notifica con 1006 la caduta della connessione e si riconnette',
            async () => {
                server = await startServer();
                const client = new Client();
                const closed: any[] = [];
                client.on('close', (data) => { closed.push(data); });
                await client.connect(server.url, { reconnectTimeout: 10 });
                await server.connection();

                (server.connections[0].socket as any).socket.destroy();
                await server.connection(1);
                expect(closed).toEqual([{ code: 1006, reason: '' }]);
                await client.disconnect(1000, '', 0);
            }
        );

        test('La connessione TCP viene chiusa anche se l\'altro lato non la chiude mai',
            async () => {
                server = await startServer();
                const peer = await openRaw(server.port);
                const socket = await server.connection();
                const tcp = (socket as any).socket;
                const closed: any[] = [];
                socket.on('close', (data) => { closed.push(data); });

                // L'altro lato non legge più: i dati in attesa di essere inviati non possono essere consegnati
                peer.socket.pause();
                for(let i = 0; i < 20; i++)
                    void socket.emit('dati', 'x'.repeat(MIB)).catch(() => {});

                await within(socket.disconnect(1000, 'fine', 0), 'in attesa di disconnect');
                await until(() => closed.length === 1, 'in attesa dell\'evento close', 300);
                await until(() => tcp.destroyed, 'in attesa della chiusura TCP', 1500);
            }
        );

        test('Un ping senza risposta chiude la connessione, uno con risposta la mantiene',
            async () => {
                server = await startServer();
                const peer = await connectRaw(server.port);
                const socket = Object.values(server.server.sockets)[0];
                Object.assign(socket, { pingInterval: 20, pingTimeout: 40 });
                peer.send('null');

                for(let i = 0; i < 3; i++) {
                    const ping = await peer.nextMessage(0);
                    peer.send(Buffer.from([1, ping[1]]));
                }

                expect(socket.status).toBe('open');
                await peer.waitClosed();
                expect(socket.status).toBe('closed');
                expect(count()).toBe(0);
                peer.send(request(0, 'evento'));
            }
        );
    }
);
