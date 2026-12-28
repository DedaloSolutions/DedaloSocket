import { Client } from '../../src';
import { sleep, within } from '../../../socket/ci/helpers/raw';
import { trackRejections } from '../../../socket/ci/helpers/rejections';
import { startServer } from '../../../socket/ci/helpers/server';

describe('Richieste contemporanee del Client browser',
    () => {
        trackRejections();

        test('Oltre 255 richieste in attesa ricevono ciascuna la propria risposta',
            async () => {
                const server = await startServer();
                const client = new Client();
                await client.connect(server.url);
                const socket = await server.connection();

                // Le risposte partono solo quando tutte le richieste sono in attesa
                let release = () => {};
                let count = 0;
                const all = new Promise<void>((resolve) => { release = resolve; });
                const handler = async (data: number) => {
                    if(++count === 600)
                        release();

                    await all;
                    return data;
                };

                socket.on('echo', handler);
                client.on('echo', handler);

                const values = Array.from({ length: 300 }, (_, i) => i);
                const send = (peer: any) => values.map((i) => new Promise((resolve) => { void peer.emit('echo', i, resolve); }));

                const responses = await within(Promise.all([Promise.all(send(client)), Promise.all(send(socket))]), 'in attesa delle risposte', 1500);
                expect(responses).toEqual([values, values]);

                await client.disconnect();
                await server.stop();
            }
        );

        test('Gli id ripartono da 1 dopo il massimo, saltando quelli ancora in attesa',
            async () => {
                const server = await startServer();
                const client = new Client();
                await client.connect(server.url);
                (await server.connection()).on('echo', async (data) => { await sleep(20); return data; });

                const send = (value: string) => new Promise((resolve) => { void client.emit('echo', value, resolve); });

                const first = send('primo');                        // Id 1, ancora in attesa
                (client as any).requestId = 0xffffffff;
                const others = [send('massimo'), send('ripartito'), send('successivo')];

                expect(await within(Promise.all([first, ...others]), 'in attesa delle risposte')).toEqual(['primo', 'massimo', 'ripartito', 'successivo']);
                expect((client as any).requestId).toBe(4);

                await client.disconnect();
                await server.stop();
            }
        );
    }
);
