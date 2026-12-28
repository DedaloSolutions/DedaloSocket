import { createServer } from 'http';
import { AddressInfo } from 'net';
import { Duplex } from 'stream';
import { Server, Socket } from '../../src';
import { until } from './raw';

/**
 * Avvia un server HTTP con la libreria in ascolto e raccoglie le connessioni aperte
 */
export async function startServer(server: Server = new Server()) {
    const http = createServer();
    const connections: Array<{ uuid: string, socket: Socket, handshake: any }> = [];
    const errors: Error[] = [];
    const tcp = new Set<Duplex>();

    http.on('connection', (socket) => { tcp.add(socket); });

    server.on('connection',
        (uuid, socket, handshake) => {
            connections.push({ uuid, socket, handshake });
            socket.on('error', (error) => { errors.push(error); });
        }
    );

    server.listen(http);
    await new Promise<void>((resolve) => http.listen(0, '127.0.0.1', resolve));

    const port = (http.address() as AddressInfo).port;

    return {
        server,
        http,
        port,
        url: `ws://127.0.0.1:${port}`,
        connections,
        errors,

        /**
         * Attende la connessione con l'indice specificato
         */
        connection: async (index: number = 0): Promise<Socket> => {
            await until(() => connections[index]?.socket.status === 'open', 'in attesa di una connessione');
            return connections[index].socket;
        },

        stop: async () => {
            tcp.forEach((socket) => socket.destroy());
            await new Promise((resolve) => http.close(resolve));
        }
    };
}
