import { IncomingMessage } from 'http';
import internal from 'stream';
import crypto from 'crypto';
import Connection, { DEFAULT_MAX_PAYLOAD } from '../common/connection.class';
import { MESSAGE } from '../common/message';
import ProtocolError from '../common/protocol-error';

export interface SocketOptions {
    /** Dimensione massima di un messaggio ricevuto, in byte; Oltre il limite la connessione viene chiusa con il codice 1009. Predefinito: 1 MiB */
    maxPayload?: number;

    /** Tempo massimo entro il quale il client deve inviare i dati di handshake, in ms. Predefinito: 10 secondi */
    handshakeTimeout?: number;
}

const DEFAULT_HANDSHAKE_TIMEOUT = 10 * 1000;

/**
 * Rifiuta una richiesta di upgrade con una risposta HTTP
 * @param socket Il socket della richiesta
 * @param status Codice e descrizione della risposta
 * @param headers Opzionale. Gli header da aggiungere alla risposta
 */
function reject(socket: internal.Duplex, status: string, headers: string[] = []): null {
    // Senza un ascoltatore, un errore del socket terminerebbe il processo
    socket.on('error', () => {});
    socket.end([`HTTP/1.1 ${status}`, 'Connection: close', 'Content-Length: 0', ...headers, '', ''].join('\r\n'));

    return null;
}

export default class Socket extends Connection {
    private readonly pingInterval: number = 5 * 1000;  // Ogni quanto inviare un segnale di ping, in ms, dall'ultimo messaggio ricevuto
    private readonly pingTimeout: number = 2 * 1000;   // Quanto attendere per una risposta pong, in ms; Dev'essere minore del pingInterval
    private pingId: number = 1;
    private pendingPing?: number;                      // L'id del ping in attesa di risposta
    private timer?: NodeJS.Timeout;                    // Attende, a seconda della fase, l'handshake, il pong o il prossimo ping

    public handshake: any;


    /**
     * @param socket Il socket TCP, sul quale l'handshake HTTP è già avvenuto
     * @param options Opzionale. Le opzioni della connessione
     */
    constructor(socket: internal.Duplex, { maxPayload = DEFAULT_MAX_PAYLOAD, handshakeTimeout = DEFAULT_HANDSHAKE_TIMEOUT }: SocketOptions = {}) {
        super(false);

        this.maxPayload = maxPayload;

        this.attach(socket);

        // Una connessione che non completa l'handshake non deve restare aperta
        this.timer = setTimeout(() => this.fail(new ProtocolError(1002, 'Handshake timeout')), handshakeTimeout);

        // Invio le informazioni di handshake
        this.sendHandshake({ pingInterval: this.pingInterval });
    }

    /**
     * Ottiene lo stato attuale del websocket
     */
    get status(): 'handshake' | 'open' | 'closing' | 'closed' {
        return this._status as 'handshake' | 'open' | 'closing' | 'closed';
    }

    /**
     * Funzione di supporto interna
     * Completa la connessione con i dati di handshake del client
     * @param data I dati inviati dal client
     */
    protected receiveHandshake(data: any): void {
        // L'handshake è terminato in tempo
        clearTimeout(this.timer);

        // Salvo i dati e aggiorno lo stato prima di sollevare l'evento, in modo che gli handler possano già usare il socket
        this.handshake = data;
        this._status = 'open';

        // Sollevo l'evento
        this.raise('handshake', data);

        // Avvio il ping per controllare la stabilità della connessione
        this.sendPing();
    }

    /**
     * Funzione di supporto interna
     * Termina con successo il ping corrispondente
     * @param payload Il contenuto del ping, ovvero il suo id
     */
    protected receivePong(payload: Buffer): void {
        if(payload.length === 0)
            throw new ProtocolError(1002, 'Truncated message');

        // Se non è la risposta all'ultimo ping
        if(this.pendingPing == undefined || payload[0] !== this.pendingPing) {
            this.raise('error', new Error('Received a pong, but it doesn\'t match any ping'));
            return;
        }

        this.pendingPing = undefined;

        // Annullo il timeout del pong e programmo il prossimo ping
        clearTimeout(this.timer);
        this.timer = setTimeout(() => this.sendPing(), this.pingInterval);
    }

    /**
     * Funzione di supporto interna
     * Verifica che il client sia ancora connesso, chiudendo la connessione se non risponde
     */
    private sendPing(): void {
        // Se il socket non è connesso, evito di far richiesta di ping
        if(this._status !== 'open')
            return;

        // Genero un id
        this.pendingPing = this.pingId;
        this.pingId = (this.pingId + 1) % 256;

        // Se la risposta non arriva in tempo chiudo la connessione
        this.timer = setTimeout(() => this.close(1006, 'Ping timeout'), this.pingTimeout);

        // Invio il ping
        this.post(Buffer.from([MESSAGE.PING, this.pendingPing]));
    }

    /**
     * Funzione di supporto interna.
     * Disconnette immediatamente il websocket, senza inviare alcun pacchetto di conferma.
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    protected close(code: number = 1000, reason: string = ''): void {
        clearTimeout(this.timer);
        super.close(code, reason);
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'handshake', handler: (data: any) => void): void;
    public on(type: 'error', handler: (error: Error) => void): void;
    public on(type: 'close', handler: (data: { code: number, reason: string }) => void): void;
    public on(type: string, handler: (data: any) => any): void;
    public on(type: string, handler: (data: any) => any): void {
        super.on(type, handler);
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
    public off(type: 'handshake', handler?: (data: any) => void): void;
    public off(type: 'error', handler?: (error: Error) => void): void;
    public off(type: 'close', handler?: (data: { code: number, reason: string }) => void): void;
    public off(type: string, handler?: (data: any) => any): void;
    public off(type: string, handler?: (data: any) => any): void {
        super.off(type, handler);
    }


    /**
     * Crea un'istanza di websocket a partire da una richiesta di upgrade
     * @param req La richiesta HTTP dal server HTTP
     * @param socket Il socket al quale la richiesta arriva
     * @param options Opzionale. Le opzioni della connessione
     * @returns L'istanza di websocket o null, se la richiesta non è valida
     */
    public static fromUpgradeRequest(req: IncomingMessage, socket: internal.Duplex, options?: SocketOptions): Socket | null {
        const key = req.headers['sec-websocket-key'];

        // Verifico che la richiesta rispetti la RFC 6455
        if(req.method !== 'GET')
            return reject(socket, '405 Method Not Allowed', ['Allow: GET']);

        if(req.headers.upgrade?.toLowerCase() !== 'websocket' || !/(^|,)\s*upgrade\s*(,|$)/i.test(req.headers.connection ?? ''))
            return reject(socket, '400 Bad Request');

        if(req.headers['sec-websocket-version'] !== '13')
            return reject(socket, '426 Upgrade Required', ['Sec-WebSocket-Version: 13']);

        // La chiave è composta da 16 byte casuali in base64
        if(key == undefined || !/^[A-Za-z0-9+/]{22}==$/.test(key))
            return reject(socket, '400 Bad Request');

        // Invio l'handshake: genero l'hash di risposta
        const acceptKey = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');

        // Invio gli headers per il completamento degli handshake
        const headers = [
            'HTTP/1.1 101 Switching Protocols',
            'Upgrade: websocket',
            'Connection: Upgrade',
            `Sec-WebSocket-Accept: ${acceptKey}`
        ];

        socket.write(headers.join('\r\n') + '\r\n\r\n');

        // Restituisco l'istanza di client websocket
        return new Socket(socket, options);
    }
}