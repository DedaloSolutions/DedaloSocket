import crypto from 'crypto';
import net from 'net';
import tls from 'tls';
import Connection, { DEFAULT_MAX_PAYLOAD } from '../common/connection.class';
import ProtocolError from '../common/protocol-error';

const MAX_RESPONSE_LENGTH = 16 * 1024; // Dimensione massima della risposta HTTP all'handshake, in byte
const DEFAULT_CONNECT_TIMEOUT = 10 * 1000; // Tempo massimo per completare la connessione, in ms, se non specificato

export interface ConnectOptions {
    /** I dati da inviare al server durante l'handshake */
    handshake?: any;

    /** Dopo quanti ms ritentare la connessione, se cade o non riesce; Se assente non viene ritentata */
    reconnectTimeout?: number | null;

    /** Dimensione massima di un messaggio ricevuto, in byte; Oltre il limite la connessione viene chiusa con il codice 1009. Predefinito: 1 MiB */
    maxPayload?: number;

    /** Tempo massimo per completare la connessione, handshake compreso, in ms. Predefinito: 10 secondi */
    connectTimeout?: number;
}

export default class Client extends Connection {
    private heartbeatInterval: number = (10 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url: string = '';
    private reconnectTimeout?: number | null = null;
    private handshake: any = null;
    private connectTimeout: number = DEFAULT_CONNECT_TIMEOUT;

    private reconnectTimer?: NodeJS.Timeout;        // La riconnessione in attesa
    private stopped: boolean = false;               // Indica se l'utente ha chiesto la disconnessione
    private abort?: (error: Error) => void;         // Interrompe la connessione in corso
    private opened?: () => void;                    // Termina la connessione in corso, all'arrivo dei dati di handshake del server


    constructor() {
        super(true);
    }

    /**
     * Connette il websocket
     * @param url L'url al quale connettersi, con protocollo ws:// o wss://
     * @param options Opzionale. Le opzioni della connessione, valide anche per le riconnessioni
     */
    public async connect(url: string, { handshake, reconnectTimeout, maxPayload, connectTimeout }: ConnectOptions = {}): Promise<void> {
        // Se il websocket è già connesso, o lo sta facendo, la connessione esistente non va alterata
        if(this._status !== 'closed')
            throw new Error('The websocket is already connected');

        try {
            // Aggiorno lo stato
            this._status = 'connecting';
            this.stopped = false;
            this.cancelReconnect();

            // Imposto le informazioni dell'handshake e del timeout di riconnessione
            this.url = url;
            this.handshake = handshake ?? null;
            this.reconnectTimeout = reconnectTimeout ?? null;
            this.maxPayload = maxPayload ?? DEFAULT_MAX_PAYLOAD;
            this.connectTimeout = connectTimeout ?? DEFAULT_CONNECT_TIMEOUT;

            // Estrapolo le informazioni dall'url
            const target = new URL(/^wss?:\/\//i.test(url) ? url : `ws://${url}`);
            const isSecure = target.protocol === 'wss:';
            const hostname = target.hostname.replace(/^\[|\]$/g, ''); // Gli indirizzi IPv6 sono tra parentesi quadre
            const port = target.port !== '' ? Number(target.port) : (isSecure ? 443 : 80);

            const connection = isSecure
                ? tls.connect({ port, host: hostname, servername: net.isIP(hostname) === 0 ? hostname : undefined })
                : net.createConnection(port, hostname);

            try {
                await this.untilFailure(connection, this.upgrade(connection, target));
            } catch (exception) {
                // La connessione non è utilizzabile
                connection.destroy();

                throw exception;
            }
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

            this.scheduleReconnect();

            // Sollevo l'errore nella promise
            throw exception;
        }
    }

    /**
     * Disconnette il websocket, annullando anche la connessione in corso o la riconnessione in attesa
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     * @param timeout Opzionale. Il tempo massimo, in ms, per attendere il pacchetto di chiusura di risposta.
     *                Se minore o uguale a 0, allora la connessione non attende il pacchetto di risposta e chiude immediatamente la connessione.
     */
    public async disconnect(code: number = 1000, reason: string = '', timeout: number = 5000): Promise<void> {
        // Una chiusura volontaria non deve causare una riconnessione
        const wasStopped = this.stopped;
        this.stopped = true;

        if(this.cancelReconnect())
            return;

        if(this.abort != undefined)
            return this.abort(new Error('The connection was closed by disconnect'));

        try {
            await super.disconnect(code, reason, timeout);
        } catch (error) {
            // Se il codice o la ragione non sono validi la connessione è rimasta aperta
            if(this.status === 'open')
                this.stopped = wasStopped;

            throw error;
        }
    }

    /**
     * Funzione di supporto interna
     * Attende il termine di una fase della connessione, fallendo se nel frattempo il socket TCP viene chiuso o scade il tempo massimo
     * @param connection Il socket TCP
     * @param phase La fase da attendere
     */
    private async untilFailure(connection: net.Socket, phase: Promise<void>): Promise<void> {
        let onError: (error: Error) => void;
        let onClose: () => void;
        let timeout: NodeJS.Timeout;

        const failure = new Promise<never>(
            (_, reject) => {
                onError = this.abort = reject;
                onClose = () => reject(new Error('The connection was closed before the end of the handshake'));
                timeout = setTimeout(() => reject(new Error('Timeout while connecting')), this.connectTimeout);

                connection.once('error', onError);
                connection.once('close', onClose);
            }
        );

        try {
            await Promise.race([phase, failure]);
        } finally {
            this.abort = undefined;
            clearTimeout(timeout!);
            connection.off('error', onError!);
            connection.off('close', onClose!);
        }
    }

    /**
     * Funzione di supporto interna
     * Effettua l'handshake HTTP, che trasforma la connessione TCP in un websocket
     * @param connection Il socket TCP
     * @param target L'url al quale connettersi
     */
    private async upgrade(connection: net.Socket, target: URL): Promise<void> {
        // Creo una chiave casuale esadecimale di 16 byte
        const key = crypto.randomBytes(16).toString('base64');
        const expectedKey = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');

        // Invio l'handshake secondo il protocollo HTTP; I dati vengono inviati appena la connessione è stabilita
        const headers = [
            `GET ${target.pathname}${target.search} HTTP/1.1`,
            `Host: ${target.host}`,
            `Upgrade: websocket`,
            `Connection: Upgrade`,
            `Sec-WebSocket-Key: ${key}`,
            `Sec-WebSocket-Version: 13`
        ];

        connection.write(headers.join('\r\n') + '\r\n\r\n');

        // Attendo la risposta all'handshake
        const response = await this.readUpgradeResponse(connection);

        // Verifico che la request line indichi la comprensione dell'handshake
        if(!/^HTTP\/1\.1 101( |$)/.test(response.requestLine))
            throw new Error(`The server refused the handshake: ${response.requestLine}`);

        // Verifico che la chiave inviata alla richiesta sia conforme ai protocolli
        if(response.headers['sec-websocket-accept'] !== expectedKey)
            throw new Error('The sec-websocket-accept header isn\'t valid');

        // Inizializzo il socket e invio le informazioni di handshake
        this.attach(connection);
        this.sendHandshake(this.handshake ?? null);

        // La connessione è completa solo quando arrivano i dati di handshake del server
        const opened = new Promise<void>((resolve) => { this.opened = resolve; });

        // Se sono disponibili altri dati dopo il termine dell'handshake
        if(response.rest.length > 0)
            // Richiamo la funzione per gestire i messaggi
            this.receive(response.rest);

        await opened;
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
    protected close(code: number = 1000, reason: string = ''): void {
        // Se il socket è già chiuso
        if(this.socket == undefined || this._status === 'closed')
            // Esco dalla funzione
            return;

        clearTimeout(this.heartbeatTimeout);

        // Se la connessione non è ancora completa è connect a fallire e a gestire la riconnessione
        if(this.abort != undefined) {
            this._status = 'closed';
            this.abort(new Error(`The connection was closed before the end of the handshake (${code}${reason === '' ? '' : `: ${reason}`})`));
            return;
        }

        // Chiudo la connessione
        super.close(code, reason);

        // Un handler dell'evento "close" potrebbe aver già avviato una nuova connessione
        if(this.status === 'closed')
            this.scheduleReconnect();
    }

    /**
     * Funzione di supporto interna
     * Programma la riconnessione, se è prevista e se la connessione non è stata chiusa dall'utente
     */
    private scheduleReconnect(): void {
        if(this.reconnectTimeout == undefined || this.stopped)
            return;

        this.reconnectTimer = setTimeout(
            () => {
                this.connect(this.url, {
                    handshake: this.handshake,
                    reconnectTimeout: this.reconnectTimeout,
                    maxPayload: this.maxPayload,
                    connectTimeout: this.connectTimeout
                }).catch(() => { /* L'errore è già notificato dall'evento "error" */ });
            },
        this.reconnectTimeout);
    }

    /**
     * Funzione di supporto interna
     * Annulla la riconnessione in attesa
     * @returns Se era presente una riconnessione in attesa
     */
    private cancelReconnect(): boolean {
        const pending = this.reconnectTimer != undefined;

        clearTimeout(this.reconnectTimer);
        this.reconnectTimer = undefined;

        return pending;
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
    protected receiveHandshake(data: any): void {
        if(typeof data?.pingInterval !== 'number')
            throw new ProtocolError(1002, 'Invalid handshake');

        // Ottengo la frequenza con il quale il server invia i ping
        this.heartbeatInterval = data.pingInterval + 500; // Aggiungo 500ms per la latenza

        // Aggiorno lo stato
        this._status = 'open';

        // Richiamo la funzione per verificare la stabilità della connessione
        this.checkHeartbeat();

        // Termino la connessione in corso
        this.opened?.();
    }

    /**
     * Funzione di supporto interna
     * Risponde al ping del server
     * @param payload Il contenuto del ping
     */
    protected receivePing(payload: Buffer): void {
        super.receivePing(payload);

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
                this.shutdown(1000, '', 5000).catch(() => {});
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
