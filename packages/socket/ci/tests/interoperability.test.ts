import { AddressInfo } from 'net';
import WebSocket, { WebSocketServer } from 'ws';
import { Client } from '../../src';
import { readResponse, request } from '../helpers/messages';
import { until, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';
import { startServer } from '../helpers/server';

const SIZES = [0, 125, 126, 65535, 65536, 500000];

describe('Interoperabilità del server con il client di ws',
    () => {
        let server: Awaited<ReturnType<typeof startServer>>;
        let ws: WebSocket;
        let messages: Buffer[];

        trackRejections();

        beforeEach(
            async () => {
                server = await startServer();
                server.server.on('connection', (_, socket) => { socket.on('echo', (data) => data); });

                const received: Buffer[] = messages = [];
                ws = new WebSocket(server.url);
                ws.on('message', (data) => { received.push(data as Buffer); });
                await within(new Promise((resolve) => { ws.once('open', resolve); }), 'in attesa dell\'apertura');
                ws.send(Buffer.from('null'));
                await until(() => messages.length === 2, 'in attesa di handshake e ping');
            }
        );

        afterEach(async () => { ws.terminate(); await server.stop(); });

        test('Riceve i dati di handshake e il primo ping',
            () => {
                expect(JSON.parse(messages[0].toString())).toEqual({ pingInterval: 5000 });
                expect(messages[1][0]).toBe(0);
            }
        );

        test.each(SIZES)('Scambia un messaggio con %i caratteri',
            async (size) => {
                ws.send(request(1, 'echo', 'x'.repeat(size)));
                await until(() => messages.length === 3, 'in attesa della risposta');
                expect(readResponse(messages[2])).toEqual({ id: 1, payload: 'x'.repeat(size) });
            }
        );

        test('Riceve un messaggio frammentato',
            async () => {
                const message = request(1, 'echo', 'frammentato');
                ws.send(message.subarray(0, 5), { fin: false });
                ws.send(message.subarray(5, 9), { fin: false });
                ws.send(message.subarray(9), { fin: true });
                await until(() => messages.length === 3, 'in attesa della risposta');
                expect(readResponse(messages[2]).payload).toBe('frammentato');
            }
        );

        test('Risponde ai ping del protocollo',
            async () => {
                const pong = new Promise<Buffer>((resolve) => { ws.once('pong', resolve); });
                ws.ping('dati');
                expect((await within(pong, 'in attesa del pong')).toString()).toBe('dati');
            }
        );

        test('Completa la chiusura iniziata da entrambi i lati',
            async () => {
                const closed = new Promise((resolve) => { ws.once('close', (code, reason) => resolve({ code, reason: reason.toString() })); });
                await within((await server.connection()).disconnect(4000, 'è finita'), 'in attesa della chiusura');
                expect(await closed).toEqual({ code: 4000, reason: 'è finita' });

                const other = new WebSocket(server.url);
                await new Promise((resolve) => { other.once('open', resolve); });
                other.send(Buffer.from('null'));
                const socket = await server.connection(1);
                const received = new Promise((resolve) => { socket.on('close', resolve); });
                const otherClosed = new Promise((resolve) => { other.once('close', resolve); });
                other.close(4001, 'ciao');
                expect(await within(received, 'in attesa della chiusura')).toEqual({ code: 4001, reason: 'ciao' });
                expect(await otherClosed).toBe(4001);
            }
        );
    }
);

describe('Interoperabilità del Client Node con il server di ws',
    () => {
        let server: WebSocketServer;
        let ws: WebSocket;
        let messages: Buffer[];
        let client: Client;

        trackRejections();

        beforeEach(
            async () => {
                const received: Buffer[] = messages = [];
                server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
                server.on('connection',
                    (socket) => {
                        ws = socket;
                        socket.on('message', (data) => { received.push(data as Buffer); });
                        socket.send(Buffer.from('{"pingInterval":5000}'));
                    }
                );
                await new Promise((resolve) => { server.once('listening', resolve); });

                client = new Client();
                client.on('echo', (data) => data);
                await client.connect(`ws://127.0.0.1:${(server.address() as AddressInfo).port}`, { handshake: 'dati' });
                await until(() => messages.length === 1, 'in attesa dell\'handshake');
            }
        );

        afterEach(
            async () => {
                server.clients.forEach((socket) => socket.terminate());
                await new Promise((resolve) => { server.close(resolve); });
            }
        );

        test('Invia i dati di handshake e risponde ai ping',
            async () => {
                expect(messages[0].toString()).toBe('"dati"');
                ws.send(Buffer.from([0, 9]));
                await until(() => messages.length === 2, 'in attesa del pong');
                expect(messages[1]).toEqual(Buffer.from([1, 9]));
            }
        );

        test.each(SIZES)('Scambia un messaggio con %i caratteri',
            async (size) => {
                ws.send(request(1, 'echo', 'x'.repeat(size)));
                await until(() => messages.length === 2, 'in attesa della risposta');
                expect(readResponse(messages[1])).toEqual({ id: 1, payload: 'x'.repeat(size) });
            }
        );

        test('Completa la chiusura',
            async () => {
                const closed = new Promise((resolve) => { ws.once('close', (code, reason) => resolve({ code, reason: reason.toString() })); });
                await within(client.disconnect(4000, 'fine'), 'in attesa della chiusura');
                expect(await closed).toEqual({ code: 4000, reason: 'fine' });
            }
        );
    }
);
