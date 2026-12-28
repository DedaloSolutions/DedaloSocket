import { Client, Server } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { connectRaw, openRaw, startRawServer, until } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const MIB = 1024 * 1024;

/**
 * L'inizio di un frame binario che dichiara un payload della lunghezza indicata, senza inviarlo
 */
const announce = (length: number | bigint, masked: boolean) => {
    const header = Buffer.alloc(masked ? 14 : 10);
    header[0] = 0x82;
    header[1] = (masked ? 0x80 : 0) | 127;
    header.writeBigUInt64BE(BigInt(length), 2);
    return header;
};

describe('Dimensione massima dei messaggi ricevuti',
    () => {
        let server: Awaited<ReturnType<typeof startServer>> | undefined;
        let rawServer: Awaited<ReturnType<typeof startRawServer>> | undefined;

        trackRejections();

        afterEach(
            async () => {
                await server?.stop();
                await rawServer?.stop();
                server = rawServer = undefined;
            }
        );

        test('Il server accetta un messaggio di 1 MiB',
            async () => {
                server = await startServer();
                const peer = await openRaw(server.port);
                (await server.connection()).on('lunghezza', (data) => data.length);

                const overhead = request(1, 'lunghezza', '').length;
                peer.send(request(1, 'lunghezza', 'x'.repeat(MIB - overhead)));
                expect(readResponse(await peer.nextMessage(3)).payload).toBe(MIB - overhead);
            }
        );

        test.each([['un byte oltre il limite', MIB + 1], ['la lunghezza massima', BigInt('0x7fffffffffffffff')]])(
            'Il server chiude con 1009, senza attendere i dati, chi dichiara %s',
            async (_, length) => {
                server = await startServer();
                const peer = await openRaw(server.port);
                peer.socket.write(announce(length, true));

                expect((await peer.nextClose()).code).toBe(1009);
                await peer.waitClosed();
                expect(server.server.sockets).toEqual({});
            }
        );

        test('Il server chiude la connessione anche se il limite viene superato durante una chiusura',
            async () => {
                server = await startServer();
                const peer = await openRaw(server.port);
                const socket = await server.connection();

                socket.disconnect(1000, '', 500).catch(() => {});
                await peer.nextClose();
                peer.socket.write(announce(MIB + 1, true));
                await until(() => socket.status === 'closed', 'in attesa della chiusura', 300);
            }
        );

        test('Il limite del server è configurabile e vale anche per l\'handshake',
            async () => {
                server = await startServer(new Server({ maxPayload: 100 }));

                const peer = await openRaw(server.port, 'x'.repeat(98));
                peer.send(Buffer.alloc(101));
                expect((await peer.nextClose()).code).toBe(1009);

                const other = await connectRaw(server.port);
                other.send(JSON.stringify('x'.repeat(99)));
                expect((await other.nextClose()).code).toBe(1009);
            }
        );

        test('Il Client Node chiude con 1009 oltre 1 MiB o il limite configurato',
            async () => {
                rawServer = await startRawServer((peer) => { peer.send('{"pingInterval":5000}'); });

                for(const [maxPayload, length] of [[undefined, MIB + 1], [100, 101]]) {
                    const client = new Client();
                    await client.connect(rawServer.url, { maxPayload });
                    await until(() => client.status === 'open', 'in attesa del client');

                    const peer = rawServer.peers[rawServer.peers.length - 1];
                    peer.socket.write(announce(length!, false));
                    expect((await peer.nextClose()).code).toBe(1009);
                    await until(() => client.status === 'closed', 'in attesa della chiusura');
                }
            }
        );
    }
);
