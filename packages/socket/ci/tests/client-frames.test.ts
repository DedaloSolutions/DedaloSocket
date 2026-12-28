import { Client } from '../../src';
import { RawPeer, startRawServer } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';

describe('Dati inviati dal Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;
        let client: Client;
        let peer: RawPeer;

        trackRejections();

        beforeEach(
            async () => {
                server = await startRawServer((connected) => { connected.send('{"pingInterval":5000}'); });
                client = new Client();
                await client.connect(server.url);
                peer = server.peers[0];
            }
        );

        afterEach(async () => { await server.stop(); });

        test('Il pong contiene solo il tipo e il contenuto del ping',
            async () => {
                peer.send(Buffer.from([0, 7]));
                expect(await peer.nextMessage(1)).toEqual(Buffer.from([1, 7]));
            }
        );
    }
);
