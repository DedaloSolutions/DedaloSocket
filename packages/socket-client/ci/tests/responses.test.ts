import { Client } from '../../src';
import { request, response } from '../../../socket/ci/helpers/messages';
import { startRawServer, until } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';

describe('Risposte',
    () => {
        trackRejections();

        test('Una risposta doppia richiama il callback una volta sola',
            async () => {
                const server = await startRawServer((peer) => { peer.send('{"pingInterval":5000}'); });
                const client = new Client();
                const errors: any[] = [];
                const responses: any[] = [];
                client.on('error', (error) => { errors.push(error); });
                await client.connect(server.url);

                void client.emit('evento', null, (data) => { responses.push(data); });
                expect(await server.peers[0].nextMessage(2)).toEqual(request(1, 'evento'));
                server.peers[0].send(response(1, 'prima'));
                server.peers[0].send(response(1, 'seconda'));

                await until(() => errors.length === 1 || responses.length === 2, 'in attesa delle risposte');
                expect(responses).toEqual(['prima']);
                expect(errors[0].message).toContain('no pending request');
                expect((client as any).pendingRequests.size).toBe(0);
                await server.stop();
            }
        );
    }
);
