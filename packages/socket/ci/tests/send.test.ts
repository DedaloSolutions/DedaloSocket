import { Duplex } from 'stream';
import { Socket } from '../../src';
import { rawFrame, until, within } from '../helpers/raw';
import { trackRejections } from '../helpers/rejections';

describe('Invio con il buffer del socket TCP pieno',
    () => {
        trackRejections();

        test('emit termina anche se la connessione cade prima che il buffer si svuoti',
            async () => {
                let blocked = false;
                let flush: (error?: Error) => void = () => {};

                // Un socket con il buffer sempre pieno, che da un certo punto non consegna più i dati
                const tcp = new Duplex({
                    writableHighWaterMark: 1,
                    read() {},
                    write(_chunk, _encoding, callback) {
                        if(blocked)
                            flush = callback;
                        else
                            callback();
                    },
                    // Come un vero socket TCP, notifica l'errore a chi sta ancora scrivendo
                    destroy(error, callback) {
                        flush(new Error('closed'));
                        callback(error);
                    }
                });

                const socket = new Socket(tcp);
                tcp.push(rawFrame('null', { masked: true }));
                await until(() => socket.status === 'open', 'in attesa dell\'handshake');

                blocked = true;
                const first = socket.emit('primo', null).then(() => 'inviato', () => 'fallito');
                const second = socket.emit('secondo', null).then(() => 'inviato', () => 'fallito');

                // Il primo viene consegnato, poi la connessione cade
                flush();
                await new Promise((resolve) => setImmediate(resolve));
                tcp.destroy();

                expect(await within(Promise.all([first, second]), 'in attesa di emit', 300)).toEqual(['inviato', 'fallito']);
            }
        );
    }
);
