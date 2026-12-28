import { IncomingMessage } from 'http';
import internal from 'stream';
import crypto from 'crypto';
import Connection, { DEFAULT_MAX_PAYLOAD } from '../common/connection.class';
import { MESSAGE } from '../common/message';
import ProtocolError from '../common/protocol-error';

export interface SocketOptions {
    /** Dimensione massima di un messaggio ricevuto, in byte; Oltre il limite la connessione viene chiusa con il codice 1009. Predefinito: 1 MiB */
    maxPayload?: number;
}

export default class Socket extends Connection {
    private readonly pingInterval: number = 5 * 1000;  // Ogni quanto inviare un segnale di ping, in ms, dall'ultimo messaggio ricevuto
    private readonly pingTimeout: number = 2 * 1000;   // Quanto attendere per una risposta pong, in ms; Dev'essere minore del pingInterval
    private pingRequests: { [id: number]: () => void } = {};
    private pingId: number = 1;

    public handshake: any;


    /**
     * @param socket Il socket TCP, sul quale l'handshake HTTP è già avvenuto
     * @param options Opzionale. Le opzioni della connessione
     */
    constructor(socket: internal.Duplex, { maxPayload = DEFAULT_MAX_PAYLOAD }: SocketOptions = {}) {
        super(false);

        this.maxPayload = maxPayload;

        this.attach(socket);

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
        // Sollevo l'evento
        this.raise('handshake', data);

        // Salvo l'handshake nell'istanza
        this.handshake = data;

        // Aggiorno lo stato
        this._status = 'open';

        // Avvio il ping per controllare la stabilità della connessione
        void this.checkHeartbeat();
    }

    /**
     * Funzione di supporto interna
     * Termina con successo il ping corrispondente
     * @param payload Il contenuto del ping, ovvero il suo id
     */
    protected receivePong(payload: Buffer): void {
        if(payload.length === 0)
            throw new ProtocolError(1002, 'Truncated message');

        // Cerco il callback per terminare la richiesta di ping con successo
        const resolve = this.pingRequests[payload[0]];

        // Se non ho trovato la richiesta corrispondente
        if(resolve == undefined) {
            this.raise('error', new Error('Received a pong, but it doesn\'t match any ping'));
            return;
        }

        // Richiamo la funzione di risoluzione del ping
        resolve();
    }

    /**
     * Funzione di supporto interna
     * Richiamata al termine dell'handshake o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il websocket sia ancora connesso.
     */
    private async checkHeartbeat(): Promise<boolean> {
        return new Promise<boolean>(
            (resolve) => {
                // Se il socket non è connesso, evito di far richiesta di ping
                if(this._status !== 'open')
                    return;

                // Genero un id
                const id = this.pingId;
                this.pingId = (this.pingId + 1) % 256;

                // Creo un timeout per respingere il ping dopo un certo periodo di tempo
                const pingTimeout = setTimeout(
                    () => {
                        // Rimuovo la richiesta da pingRequests, in quanto scaduta
                        delete this.pingRequests[id];

                        // Chiudo la connessione forzatamente
                        void this.close();

                        // Sollevo un'errore all'interno della promise
                        resolve(false);
                    },
                this.pingTimeout);

                // Inserisco la funzione di risoluzione della promise
                this.pingRequests[id] = () => {
                    // Rimuovo la richiesta da pingRequests, in quanto completata
                    delete this.pingRequests[id];

                    // Termino il timeout
                    clearTimeout(pingTimeout);

                    // Termino la promise
                    resolve(true);

                    // Avvio un timeout per inviare il prossimo ping
                    setTimeout(
                        () => {
                            // Se il socket non è connesso, evito di far richiesta di ping
                            if(this._status !== 'open')
                                return;

                            // Altrimenti procedo con il ping
                            void this.checkHeartbeat();
                        },
                    this.pingInterval)
                }


                // Invio il ping
                this.post(Buffer.from([MESSAGE.PING, id]));
            }
        );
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
        // Estrapolo la chiave generata casualmente dal client
        const key = req.headers['sec-websocket-key'];

        // Se la chiave non è presente
        if(key == undefined) {
            // Distruggo il socket
            socket.destroy();

            // Esco dalla funzione
            return null;
        }


        // Altrimenti invio l'handshake: genero l'hash di risposta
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