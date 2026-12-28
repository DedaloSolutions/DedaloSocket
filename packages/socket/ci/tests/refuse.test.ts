import { Client, Socket } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { connectRaw, rawFrame, sleep, until, upgradeRequest, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

describe('Rifiuto delle connessioni',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();
        beforeEach(async () => { server = await startServer(); });
        afterEach(async () => { await server.stop(); });

        const connect = (handshake: any) => {
            const client = new Client();
            return within(client.connect(server.url, { handshake }), 'in attesa di connect', 500).then(() => client);
        };

        test.each([['subito', (data: any) => data === 'valido'], ['con una promise', async (data: any) => { await sleep(10); return data === 'valido'; }]])(
            'Un handler dell\'evento handshake può rifiutare in base ai dati, %s',
            async (_, handler) => {
                server.server.on('handshake', handler);

                await expect(connect('altro')).rejects.toThrow('1008: Connection refused');
                expect(server.connections).toEqual([]);
                await until(() => Object.keys(server.server.sockets).length === 0, 'in attesa della rimozione');

                const client = await connect('valido');
                expect(client.status).toBe('open');
                expect(server.connections.length).toBe(1);
                await client.disconnect();
            }
        );

        test('Un handler può rifiutare in base all\'header Origin',
            async () => {
                server.server.on('handshake', (_, req) => req.headers.origin === 'https://esempio.it');

                for(const [origin, accepted] of [['https://altro.it', false], ['https://esempio.it', true]] as const) {
                    const peer = await connectRaw(server.port, upgradeRequest({ 'Origin': origin }));
                    peer.send('null');

                    if(accepted)
                        await peer.nextMessage(0);
                    else
                        expect((await peer.nextClose()).code).toBe(1008);
                }
            }
        );

        test('Un handler che non restituisce false accetta la connessione; Basta un rifiuto per chiuderla',
            async () => {
                server.server.on('handshake', () => {});
                const client = await connect(null);
                await client.disconnect();

                const refuse = () => false;
                server.server.on('handshake', refuse);
                await expect(connect(null)).rejects.toThrow('1008');

                server.server.off('handshake', refuse);
                await (await connect(null)).disconnect();
            }
        );

        test.each([['un\'eccezione', () => { throw new Error('interno'); }], ['una promise respinta', async () => { throw new Error('interno'); }]])(
            'Un handler che fallisce con %s rifiuta la connessione, senza rivelare l\'errore',
            async (_, handler) => {
                // Nessuno può ancora ascoltare l'evento "error" del socket, quindi l'errore dev'essere segnalato come warning
                const warning = jest.spyOn(process, 'emitWarning').mockImplementation(() => {});

                server.server.on('handshake', handler);
                await expect(connect(null)).rejects.toThrow('1011: Internal error');
                expect(server.connections).toEqual([]);
                expect(warning).toHaveBeenCalledWith(new Error('interno'));
                warning.mockRestore();
            }
        );

        test('I messaggi arrivati durante la verifica vengono gestiti dopo, se la connessione è accettata',
            async () => {
                server.server.on('handshake', () => sleep(30));
                server.server.on('connection', (_, socket) => { socket.on('echo', (data) => data); });

                const peer = await connectRaw(server.port);
                peer.socket.write(Buffer.concat([rawFrame('null', { masked: true }), rawFrame(request(1, 'echo', 'a'), { masked: true })]));
                await sleep(10);
                expect(server.connections).toEqual([]);
                peer.send(request(2, 'echo', 'b'));

                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 1, payload: 'a' });
                expect(readResponse(await peer.nextMessage(3))).toEqual({ id: 2, payload: 'b' });
            }
        );

        test('Vale anche per un Socket creato senza Server',
            async () => {
                server.http.removeAllListeners('upgrade');
                server.http.on('upgrade',
                    (req, tcp) => { Socket.fromUpgradeRequest(req, tcp)!.on('handshake', (data) => data === 'valido'); }
                );

                await expect(connect('altro')).rejects.toThrow('1008');
                await (await connect('valido')).disconnect();
            }
        );
    }
);
