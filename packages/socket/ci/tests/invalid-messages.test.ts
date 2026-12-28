import { Client } from '../../src';
import { RawPeer, connectRaw, openRaw, sleep, startRawServer, until } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const REQUEST = Buffer.from([2, 0, 1]);

// Messaggi che non rispettano il protocollo e codice con il quale va chiusa la connessione
const INVALID: Array<[string, Buffer, number]> = [
    ['un frame binario vuoto', Buffer.alloc(0), 1002],
    ['una richiesta troncata', Buffer.from([2, 0]), 1002],
    ['una richiesta con il nome troncato', Buffer.from([2, 0, 5, 97]), 1002],
    ['una risposta senza id', Buffer.from([3]), 1002],
    ['un pong vuoto', Buffer.from([1]), 1002],
    ['un tipo di messaggio sconosciuto', Buffer.from([200, 1, 2]), 1002],
    ['una richiesta con un JSON non valido', Buffer.concat([REQUEST, Buffer.from('a{"b":')]), 1007],
    ['una richiesta con un UTF-8 non valido', Buffer.concat([REQUEST, Buffer.from('a"'), Buffer.from([0xff, 0x22])]), 1007]
];

describe('Messaggi non validi ricevuti dal server',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;

        trackRejections();
        beforeEach(async () => { server = await startServer(); });
        afterEach(async () => { await server.stop(); });

        test('Un handshake con un JSON non valido chiude la connessione',
            async () => {
                const peer = await connectRaw(server.port);
                peer.send('{non valido');

                expect((await peer.nextClose()).code).toBe(1007);
                await peer.waitClosed();
            }
        );

        test.each(INVALID)('Con %s chiude la connessione senza coinvolgere le altre',
            async (_, message, code) => {
                const other = await openRaw(server.port);
                const peer = await openRaw(server.port);
                peer.send(message);

                expect((await peer.nextClose()).code).toBe(code);
                await peer.waitClosed();
                await until(() => server.errors.length === 1, 'in attesa dell\'evento error');
                expect(Object.keys(server.server.sockets)).toEqual([server.connections[0].uuid]);
                expect(other.closed).toBe(false);
            }
        );

        test.each(['constructor', 'toString', '__proto__'])('Un evento di nome %s è un evento come gli altri',
            async (name) => {
                const peer = await openRaw(server.port);
                const received: any[] = [];

                peer.send(Buffer.concat([Buffer.from([2, 1, name.length]), Buffer.from(name), Buffer.from('1')]));
                expect((await peer.nextMessage(3)).subarray(2).toString()).toBe('null');

                (await server.connection()).on(name, (data) => { received.push(data); });
                peer.send(Buffer.concat([Buffer.from([2, 0, name.length]), Buffer.from(name), Buffer.from('2')]));
                await until(() => received.length === 1, 'in attesa dell\'evento');
                expect(received).toEqual([2]);
            }
        );

        test('Una risposta che non può più essere inviata non genera errori non gestiti',
            async () => {
                const peer = await openRaw(server.port);
                (await server.connection()).on('lento', () => sleep(30));

                peer.send(Buffer.concat([Buffer.from([2, 1, 5]), Buffer.from('lento1')]));
                await sleep(10);
                peer.socket.destroy();
                await sleep(50);
            }
        );
    }
);

describe('Messaggi non validi ricevuti dal Client Node',
    () => {
        let server: Awaited<ReturnType<typeof startRawServer>>;
        let peer: RawPeer | undefined;
        let client: Client;
        let errors: Error[];

        trackRejections();

        beforeEach(
            async () => {
                peer = undefined;

                // Gli eventi di un client del test precedente non devono finire tra quelli del nuovo
                const received: any[] = errors = [];

                server = await startRawServer((connected) => { peer = connected; connected.send('{"pingInterval":5000}'); });
                client = new Client();
                client.on('error', (error) => { received.push(error); });
                await client.connect(server.url);
                await until(() => client.status === 'open' && peer != undefined, 'in attesa del client');
            }
        );

        afterEach(async () => { await server.stop(); });

        // Il client non invia ping, quindi non ha motivo di leggere il contenuto dei pong
        test.each(INVALID.filter(([name]) => name !== 'un pong vuoto'))('Con %s chiude la connessione',
            async (_, message, code) => {
                peer!.send(message);

                expect((await peer!.nextClose()).code).toBe(code);
                await until(() => client.status === 'closed', 'in attesa della chiusura');
                expect(errors.length).toBe(1);
            }
        );

        test('Un evento di nome constructor è un evento come gli altri',
            async () => {
                peer!.send(Buffer.concat([Buffer.from([2, 1, 11]), Buffer.from('constructor1')]));
                expect((await peer!.nextMessage(3)).subarray(2, 6).toString()).toBe('null');
            }
        );
    }
);
