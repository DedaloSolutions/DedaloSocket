import { Client } from '../../src';
import { acceptResponse, startRawServer, until, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';

const HELLO = '{"pingInterval":5000}';

describe('Connessione del Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;

        trackRejections();
        afterEach(async () => { await server.stop(); });

        const connect = (options = {}) => {
            const client = new Client();
            return { client, result: within(client.connect(server.url, options), 'in attesa di connect', 500) };
        };

        test('Fallisce se il server chiude senza rispondere all\'handshake',
            async () => {
                server = await startRawServer((peer) => { peer.socket.end(); }, { respond: false });
                const { client, result } = connect();

                await expect(result).rejects.toThrow('closed before');
                expect(client.status).toBe('closed');
            }
        );

        test('Fallisce se la connessione viene interrotta durante l\'handshake',
            async () => {
                server = await startRawServer((peer) => { peer.socket.resetAndDestroy(); }, { respond: false });
                await expect(connect().result).rejects.toThrow('ECONNRESET');
            }
        );

        test('Fallisce allo scadere del tempo se il server non risponde',
            async () => {
                server = await startRawServer(() => {}, { respond: false });
                const { client, result } = connect({ connectTimeout: 50 });

                await expect(result).rejects.toThrow('Timeout');
                expect(client.status).toBe('closed');
                await until(() => server.peers[0].closed, 'in attesa della chiusura della connessione TCP');
            }
        );

        test('Fallisce se il server rifiuta la richiesta',
            async () => {
                server = await startRawServer((peer) => { peer.socket.write('HTTP/1.1 403 Forbidden\r\n\r\n'); }, { respond: false });
                const { result } = connect();

                await expect(result).rejects.toThrow('403');
                await until(() => server.peers[0].closed, 'in attesa della chiusura della connessione TCP');
            }
        );

        test('Fallisce se la chiave restituita non è quella attesa',
            async () => {
                server = await startRawServer((peer) => { peer.socket.write(acceptResponse('altra')); }, { respond: false });
                await expect(connect().result).rejects.toThrow('sec-websocket-accept');
            }
        );

        test('Riesce anche se il server usa un\'altra descrizione per il codice 101',
            async () => {
                server = await startRawServer(
                    (peer) => {
                        const key = /sec-websocket-key: (.*)/i.exec(peer.header)![1];
                        peer.socket.write(acceptResponse(key).replace('Switching Protocols', 'Ok'));
                        peer.send(HELLO);
                    },
                { respond: false });

                const { client, result } = connect({ connectTimeout: 50 });
                await result;
                await new Promise((resolve) => setTimeout(resolve, 80));
                expect(client.status).toBe('open');
            }
        );
    }
);
