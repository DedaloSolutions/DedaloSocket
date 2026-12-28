import crypto from 'crypto';
import net from 'net';
import tls from 'tls';
import Connection, { DEFAULT_MAX_PAYLOAD } from '../common/connection.class';
import { MESSAGE } from '../common/message';

const MAX_RESPONSE_LENGTH = 16 * 1024; // Dimensione massima della risposta HTTP all'handshake, in byte

export interface ConnectOptions {
    /** I dati da inviare al server durante l'handshake */
    handshake?: any;

    /** Dopo quanti ms ritentare la connessione, se cade o non riesce; Se assente non viene ritentata */
    reconnectTimeout?: number | null;

    /** Dimensione massima di un messaggio ricevuto, in byte; Oltre il limite la connessione viene chiusa con il codice 1009. Predefinito: 1 MiB */
    maxPayload?: number;
}

export default class Client extends Connection {
    private heartbeatInterval: number = (10 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url: string = '';
    private reconnectTimeout?: number | null = null;
    private handshake: any = null;


    constructor() {
        super(true);
    }

    /**
     * Connette il websocket
     * @param url L'url al quale connettersi, con protocollo ws:// o wss://
     * @param options Opzionale. Le opzioni della connessione, valide anche per le riconnessioni
     */
    public async connect(url: string, { handshake, reconnectTimeout, maxPayload }: ConnectOptions = {}): Promise<void> {
        try {
            // Se il websocket è già connesso
            if(this._status !== 'closed')
                // Sollevo un'errore
                throw new Error('The websocket is already connected');

            // Aggiorno lo stato
            this._status = 'connecting';

            // Imposto le informazioni dell'handshake e del timeout di riconnessione
            this.url = url;
            this.handshake = handshake ?? null;
            this.reconnectTimeout = reconnectTimeout ?? null;
            this.maxPayload = maxPayload ?? DEFAULT_MAX_PAYLOAD;

            // Estrapolo le informazioni dall'url
            const isSecure = url.startsWith('wss://');
            const urlWithoutProtocol = url.replace(/^wss?:\/\//, '');
            const [hostWithPort, ...pathParts] = urlWithoutProtocol.split('/');
            const [hostname, portString] = hostWithPort.split(':');
            const port = (portString ? Number.parseInt(portString) : ((isSecure) ? 443 : 80));
            const path = '/' + pathParts.join('/');

            // Creo una promise wrapper per creare e verificare l'avvenuta connessione del socket
            const connection = await new Promise<tls.TLSSocket | net.Socket>(
                (resolve, reject) => {
                    // Creo la connessione
                    const connection = isSecure ? tls.connect(port, hostname) : net.createConnection(port, hostname);

                    // Aggiungo l'handler in caso di errore
                    connection.once('error',
                        (exception) => {
                            // Sollevo l'eccezione
                            reject(exception);
                        }
                    );

                    // Aggiungo l'handler in caso di connessione avvenuta
                    connection.once('connect',
                        () => {
                            // Restituisco la connessione
                            resolve(connection);
                        }
                    );
                }
            );

            // Se la connessione non è stata terminata con successo
            if(connection === null) {
                // Dichiaro l'eccezione da sollevare
                const exception = new Error('Impossible to create the socket');

                // Sollevo l'evento
                this.raise('error', exception);

                // Sollevo l'errore
                throw exception;
            }


            // Creo una chiave casuale esadecimale di 16 byte
            const key = crypto.randomBytes(16).toString('base64');
            const expectedKey = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');

            // Invio l'handshake secondo il protocollo HTTP
            const headers = [
                `GET ${path} HTTP/1.1`,
                `Host: ${hostname}`,
                `Upgrade: websocket`,
                `Connection: Upgrade`,
                `Sec-WebSocket-Key: ${key}`,
                `Sec-WebSocket-Version: 13`
            ];

            connection.write(headers.join('\r\n') + '\r\n\r\n');

            // Attendo la risposta all'handshake
            const response = await this.readUpgradeResponse(connection);

            // Verifico che la request line indichi la comprensione dell'handshake
            if(response.requestLine !== 'HTTP/1.1 101 Switching Protocols')
                throw new Error('The request line of the handshake isn\'t valid');

            // Verifico che la chiave inviata alla richiesta sia conforme ai protocolli
            if(response.headers['sec-websocket-accept'] !== expectedKey)
                throw new Error('The sec-websocket-key isn\'t valid');

            // Inizializzo il socket
            this.attach(connection);

            // Se sono disponibili altri dati dopo il termine dell'handshake
            if(response.rest.length > 0)
                // Richiamo la funzione per gestire i messaggi
                this.receive(response.rest);

            // Invio le informazioni di handshake
            this.sendHandshake(this.handshake ?? null);
        } catch (exception) {
            // Sollevo l'evento
            this.raise('error', exception as Error);

            // Aggiorno lo stato
            this._status = 'closed';

            // Se la connessione è presente
            if(this.socket != undefined) {
                // Chiudo la connessione
                this.socket.end();

                // Elimino l'istanza del socket
                delete this.socket;
            }

            // Se è specificato un timeout per la riconnessione
            if(this.reconnectTimeout != undefined)
                setTimeout(
                    () => {
                        // Tento la riconnessione
                        this.connect(this.url, { handshake: this.handshake, reconnectTimeout: this.reconnectTimeout, maxPayload: this.maxPayload }).catch(
                            () => {
                                // Ignoro l'eccezione sollevata
                            }
                        )
                    },
                this.reconnectTimeout);

            // Sollevo l'errore nella promise
            throw exception;
        }
    }

    /**
     * Funzione di supporto interna
     * Attende e legge la risposta HTTP alla richiesta di upgrade
     * @param connection Il socket TCP
     * @returns La prima riga, gli header con i nomi in minuscolo e i dati arrivati dopo la risposta
     */
    private readUpgradeResponse(connection: net.Socket): Promise<{ requestLine: string, headers: Record<string, string>, rest: Buffer }> {
        return new Promise(
            (resolve, reject) => {
                let data = Buffer.alloc(0);

                const receive = (chunk: Buffer) => {
                    data = Buffer.concat([data, chunk]);

                    // Una riga vuota indica il termine della risposta
                    const length = data.indexOf('\r\n\r\n');

                    if(length === -1) {
                        if(data.length > MAX_RESPONSE_LENGTH) {
                            connection.off('data', receive);
                            reject(new Error('The response to the handshake is too long'));
                        }

                        return;
                    }

                    connection.off('data', receive);

                    // Ottengo request line e headers della risposta
                    const [requestLine, ...rawHeaders] = data.subarray(0, length).toString().split('\r\n');
                    const headers: Record<string, string> = {};

                    for(const header of rawHeaders) {
                        const separator = header.indexOf(':');
                        headers[header.slice(0, separator).trim().toLowerCase()] = header.slice(separator + 1).trim();
                    }

                    resolve({ requestLine, headers, rest: data.subarray(length + 4) });
                };

                connection.on('data', receive);
            }
        );
    }

    /**
     * Funzione di supporto interna.
     * Disconnette immediatamente il websocket, senza inviare alcun pacchetto di conferma.
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    protected async close(code: number = 1000, reason: string = ''): Promise<void> {
        // Se il socket è già chiuso
        if(this.socket == undefined || this._status === 'closed')
            // Esco dalla funzione
            return;

        // Chiudo la connessione
        await super.close(code, reason);

        // Se è specificato un timeout per la riconnessione
        if(this.reconnectTimeout != undefined)
            setTimeout(
                () => {
                    // Tento la riconnessione
                    this.connect(this.url, { handshake: this.handshake, reconnectTimeout: this.reconnectTimeout, maxPayload: this.maxPayload }).catch(
                        () => {
                            // Ignoro l'eccezione sollevata
                        }
                    )
                },
            this.reconnectTimeout)
    }


    /**
     * Ottiene lo stato attuale del websocket
     */
    get status(): 'connecting' | 'handshake' | 'open' | 'closing' | 'closed' {
        return this._status;
    }

    /**
     * Funzione di supporto interna
     * Completa la connessione con i dati di handshake del server
     * @param data I dati inviati dal server
     */
    protected receiveHandshake(data: { pingInterval: number }): void {
        // Ottengo la frequenza con il quale il server invia i ping
        this.heartbeatInterval = data.pingInterval + 500; // Aggiungo 500ms per la latenza

        // Aggiorno lo stato
        this._status = 'open';

        // Richiamo la funzione per verificare la stabilità della connessione
        this.checkHeartbeat();
    }

    /**
     * Funzione di supporto interna
     * Risponde al ping del server
     * @param payload Il contenuto del ping
     */
    protected receivePing(payload: Buffer): void {
        // Costruisco un frame di risposta
        const frame = Buffer.alloc(5 + 1 + payload.length);
        frame.writeUInt8(MESSAGE.PONG, 0);
        payload.copy(frame, 1);

        // Invio il payload
        this.post(frame);

        // Richiamo la funzione per verificare la stabilità della connessione
        this.checkHeartbeat();
    }

    /**
     * Funzione di supporto interna
     * Richiamata al termine dell'handshake o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il websocket sia ancora connesso.
     */
    private checkHeartbeat() {
        // Se è presente, rimuovo il timeout di heartbeat
        if(this.heartbeatTimeout != undefined)
            clearTimeout(this.heartbeatTimeout);

        // Imposto un nuovo timeout di heartbeat
        this.heartbeatTimeout = setTimeout(
            () => {
                // Verifico sia presente un socket connesso
                if(this._status !== 'open')
                    return;

                // Il server non ha effettuato richieste di ping; mi disconnetto
                this.disconnect().catch(() => {});
            },
        this.heartbeatInterval);
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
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
    public off(type: 'error', handler?: (error: Error) => void): void;
    public off(type: 'close', handler?: (data: { code: number, reason: string }) => void): void;
    public off(type: string, handler?: (data: any) => any): void;
    public off(type: string, handler?: (data: any) => any): void {
        super.off(type, handler);
    }
}
