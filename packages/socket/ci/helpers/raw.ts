import crypto from 'crypto';
import net from 'net';
import { AddressInfo } from 'net';

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const WAIT = Number(process.env.TEST_WAIT ?? 2000); // Tempo massimo di attesa di un dato, in ms

// I server ancora aperti vanno chiusi anche se un test fallisce, altrimenti jest non termina
const running = new Set<() => Promise<void>>();
afterAll(async () => { await Promise.all([...running].map((stop) => stop())); });

export interface RawFrame { fin: boolean, opcode: number, masked: boolean, payload: Buffer }

/**
 * Attende che una promise termini, fallendo dopo un tempo limite con un messaggio leggibile
 */
export async function within<T>(promise: Promise<T>, description: string, ms: number = WAIT): Promise<T> {
    let timeout: NodeJS.Timeout;

    return Promise.race([
        promise,
        new Promise<never>((_, reject) => { timeout = setTimeout(() => reject(new Error(`Tempo scaduto: ${description}`)), ms); })
    ]).finally(() => clearTimeout(timeout));
}

/**
 * Attende che una condizione sia vera
 */
export async function until(condition: () => boolean, description: string, ms: number = WAIT): Promise<void> {
    const start = Date.now();

    while(!condition()) {
        if(Date.now() - start > ms)
            throw new Error(`Tempo scaduto: ${description}`);

        await sleep(5);
    }
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/**
 * Costruisce un frame senza usare il codice della libreria, anche non valido
 */
export function rawFrame(payload: Buffer | string, { opcode = 2, fin = true, rsv = 0, masked = false }: { opcode?: number, fin?: boolean, rsv?: number, masked?: boolean } = {}): Buffer {
    const data = Buffer.from(payload);
    const length = data.length < 126 ? Buffer.from([data.length]) : data.length < 65536 ? Buffer.alloc(3) : Buffer.alloc(9);

    if(length.length === 3) {
        length[0] = 126;
        length.writeUInt16BE(data.length, 1);
    } else if(length.length === 9) {
        length[0] = 127;
        length.writeBigUInt64BE(BigInt(data.length), 1);
    }

    const first = Buffer.from([(fin ? 0x80 : 0) | (rsv << 4) | opcode]);

    if(!masked)
        return Buffer.concat([first, length, data]);

    const mask = crypto.randomBytes(4);
    length[0] |= 0x80;
    return Buffer.concat([first, length, mask, data.map((byte, i) => byte ^ mask[i % 4])]);
}

/**
 * Un lato della connessione che parla il protocollo websocket direttamente su TCP.
 * Serve ad inviare dati che la libreria non invierebbe mai e a controllare i byte ricevuti.
 */
export class RawPeer {
    public readonly frames: RawFrame[] = [];
    public closed: boolean = false;
    public header: string = '';
    private buffer: Buffer = Buffer.alloc(0);

    constructor(public readonly socket: net.Socket, private readonly masked: boolean) {
        socket.on('error', () => {});
        socket.on('close', () => { this.closed = true; });
        socket.on('data', (data) => { this.buffer = Buffer.concat([this.buffer, data]); this.parse(); });
    }

    private parse(): void {
        if(this.header === '') {
            const end = this.buffer.indexOf('\r\n\r\n');

            if(end === -1)
                return;

            this.header = this.buffer.subarray(0, end).toString();
            this.buffer = this.buffer.subarray(end + 4);
        }

        while(this.buffer.length >= 2) {
            const masked = (this.buffer[1] & 0x80) !== 0;
            let length = this.buffer[1] & 0x7f;
            let offset = 2;

            if(length === 126) {
                if(this.buffer.length < 4) return;
                length = this.buffer.readUInt16BE(2);
                offset = 4;
            } else if(length === 127) {
                if(this.buffer.length < 10) return;
                length = Number(this.buffer.readBigUInt64BE(2));
                offset = 10;
            }

            const mask = masked ? this.buffer.subarray(offset, offset + 4) : Buffer.alloc(4);
            offset += masked ? 4 : 0;

            if(this.buffer.length < offset + length)
                return;

            const payload = Buffer.from(this.buffer.subarray(offset, offset + length)).map((byte, i) => byte ^ mask[i % 4]);
            this.frames.push({ fin: (this.buffer[0] & 0x80) !== 0, opcode: this.buffer[0] & 0x0f, masked, payload: Buffer.from(payload) });
            this.buffer = this.buffer.subarray(offset + length);
        }
    }

    /**
     * Invia un frame, mascherandolo se questo lato è il client
     */
    public send(payload: Buffer | string, options: Parameters<typeof rawFrame>[1] = {}): void {
        this.socket.write(rawFrame(payload, { masked: this.masked, ...options }));
    }

    /**
     * Estrae il prossimo frame ricevuto che rispetta la condizione, scartando i precedenti
     */
    public async next(condition: (frame: RawFrame) => boolean = () => true, description: string = 'un frame'): Promise<RawFrame> {
        let found: RawFrame | undefined;

        await until(
            () => {
                while(found == undefined && this.frames.length > 0) {
                    const frame = this.frames.shift()!;

                    if(condition(frame))
                        found = frame;
                }

                return found != undefined;
            },
        `in attesa di ${description}`);

        return found!;
    }

    /**
     * Attende il frame di chiusura e ne restituisce codice e ragione
     */
    public async nextClose(): Promise<{ code: number, reason: string, masked: boolean }> {
        const { payload, masked } = await this.next((frame) => frame.opcode === 8, 'un frame di chiusura');
        // Un frame vuoto equivale ad una chiusura normale: è ciò che inviano i browser se non viene indicato un codice
        return { code: payload.length === 0 ? 1000 : payload.readUInt16BE(0), reason: payload.subarray(2).toString(), masked };
    }

    /**
     * Attende un messaggio del tipo indicato (vedi MESSAGE)
     */
    public async nextMessage(type: number): Promise<Buffer> {
        return (await this.next((frame) => frame.opcode === 2 && frame.payload[0] === type, `un messaggio di tipo ${type}`)).payload;
    }

    public async waitClosed(): Promise<void> {
        await until(() => this.closed, 'in attesa della chiusura della connessione TCP');
    }
}

/**
 * L'header di una richiesta di upgrade valida
 */
export function upgradeRequest(headers: { [name: string]: string | undefined } = {}, method: string = 'GET'): string {
    const all: { [name: string]: string | undefined } = {
        'Host': 'localhost',
        'Upgrade': 'websocket',
        'Connection': 'Upgrade',
        'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==',
        'Sec-WebSocket-Version': '13',
        ...headers
    };

    return [`${method} / HTTP/1.1`, ...Object.entries(all).filter(([, value]) => value != undefined).map(([name, value]) => `${name}: ${value}`), '', ''].join('\r\n');
}

/**
 * Apre una connessione TCP verso il server e invia la richiesta di upgrade
 */
export async function connectRaw(port: number, request: string | Buffer = upgradeRequest()): Promise<RawPeer> {
    const socket = net.connect(port, '127.0.0.1');
    const peer = new RawPeer(socket, true);

    socket.write(request);
    await until(() => peer.header !== '' || peer.closed, 'in attesa della risposta alla richiesta di upgrade');
    return peer;
}

/**
 * Apre una connessione e completa l'handshake
 */
export async function openRaw(port: number, handshake: any = null): Promise<RawPeer> {
    const peer = await connectRaw(port);

    peer.send(JSON.stringify(handshake));
    await peer.nextMessage(0); // Il server invia il primo ping appena termina l'handshake
    return peer;
}

/**
 * Avvia un server TCP che accetta l'upgrade e lascia al test il controllo della connessione
 */
export async function startRawServer(onConnection: (peer: RawPeer) => void, { respond = true }: { respond?: boolean } = {}) {
    const peers: RawPeer[] = [];

    const server = net.createServer(
        (socket) => {
            const peer = new RawPeer(socket, false);
            peers.push(peer);

            until(() => peer.header !== '' || peer.closed, 'in attesa della richiesta di upgrade').then(
                () => {
                    const key = /sec-websocket-key: (.*)/i.exec(peer.header)?.[1] ?? '';

                    if(respond)
                        socket.write(acceptResponse(key));

                    onConnection(peer);
                }
            ).catch(() => {});
        }
    );

    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));

    const stop = async () => {
        running.delete(stop);
        peers.forEach((peer) => peer.socket.destroy());
        await new Promise((resolve) => server.close(resolve));
    };

    running.add(stop);

    return {
        peers,
        port: (server.address() as AddressInfo).port,
        url: `ws://127.0.0.1:${(server.address() as AddressInfo).port}`,
        stop
    };
}

export function acceptResponse(key: string): string {
    const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
    return `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`;
}
