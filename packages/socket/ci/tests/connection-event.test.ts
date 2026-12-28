import { Socket } from '../../src';
import { connectRaw } from '../helpers/raw';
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
    }
);
