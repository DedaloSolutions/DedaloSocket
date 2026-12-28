import { Client, Socket } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { connectRaw, sleep, startRawServer, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Stato all\'apertura della connessione',
    () => {
        trackRejections();

        test('Nell\'evento connection il socket è già utilizzabile',
            async () => {
                const server = await startServer();
                const seen: any[] = [];

                server.server.on('connection',
                    async (_, socket: Socket) => {
                        seen.push(socket.status, socket.handshake);
                        await socket.emit('benvenuto', 'ciao');
                    }
                );

                const peer = await connectRaw(server.port);
                peer.send('{"token":1}');

                expect((await peer.nextMessage(2)).toString()).toContain('benvenuto"ciao"');
                expect(seen).toEqual(['open', { token: 1 }]);
                expect(server.errors).toEqual([]);
                await server.stop();
            }
        );

        test('connect del Client Node termina quando lo stato è open',
            async () => {
                const server = await startRawServer(
                    async (peer) => {
                        await sleep(40);
                        peer.send('{"pingInterval":5000}');
                    }
                );

                const client = new Client();
                await client.connect(server.url);
                expect(client.status).toBe('open');

                client.on('echo', (data) => data);
                server.peers[0].send(request(1, 'echo', 1));
                expect(readResponse(await server.peers[0].nextMessage(3)).payload).toBe(1);
                await server.stop();
            }
        );

        test.each([['non invia i suoi dati', undefined], ['invia dati non validi', '{no'], ['invia dati di un altro protocollo', '"ciao"']])(
            'connect del Client Node fallisce se il server %s',
            async (_, hello) => {
                const server = await startRawServer((peer) => { if(hello != undefined) peer.send(hello); });
                const client = new Client();

                await expect(within(client.connect(server.url, { connectTimeout: 60 }), 'in attesa di connect', 300)).rejects.toThrow(hello == undefined ? 'Timeout' : 'Invalid');
                expect(client.status).toBe('closed');
                await server.stop();
            }
        );
    }
);
