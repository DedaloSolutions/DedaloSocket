import { MAX_ID, MESSAGE, RESERVED_EVENTS, concat, decodeData, decodeRequest, decodeResponse, encodeData, encodeFailure, encodeRequest, encodeResponse } from '../common/message';
import ProtocolError from '../common/protocol-error';
import toError from '../common/to-error';

const DEFAULT_CONNECT_TIMEOUT = 10 * 1000; // Tempo massimo per completare la connessione, in ms, se non specificato

export interface ConnectOptions {
    /** I dati da inviare al server durante l'handshake. Se assente, mantiene l'ultimo valore inserito */
    handshake?: any;

    /** Dopo quanti ms ritentare la connessione, se cade o non riesce; null per non ritentarla. Se assente, mantiene l'ultimo valore inserito */
    reconnectTimeout?: number | null;

    /** Tempo massimo per completare la connessione, handshake compreso, in ms. Se assente, mantiene l'ultimo valore inserito; Predefinito: 10 secondi */
    connectTimeout?: number;
}

export default class Client {
    private heartbeatInterval: number = (5 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url?: string;
    private reconnectTimeout?: number | null = null;
    private reconnectTimer?: ReturnType<typeof setTimeout>;     // La riconnessione in attesa
    private stopped: boolean = false;                           // Indica se l'utente ha chiesto la disconnessione
    private socket?: WebSocket;

    private handshake?: any;
    private waitingForHandshake: boolean = false;
    private connectTimeout: number = DEFAULT_CONNECT_TIMEOUT;
    private failed?: (error: Error) => void;                    // Fa fallire la connessione in corso; Non ha effetto se è già completa
    private opened?: () => void;                                // Termina la connessione in corso, all'arrivo dei dati di handshake del server

    private requestId: number = 1;
    private pendingRequests: Map<number, (data: any) => void> = new Map();

    // Una Map, a differenza di un oggetto, non contiene proprietà ereditate come "constructor"
    private handlers: Map<string, Array<(data: any) => any>> = new Map();


    /**
     * Connette il WebSocket
     * @param url L'url al quale connettersi. Obbligatorio alla prima connessione.
     * @param options Opzionale. Le opzioni della connessione, valide anche per le riconnessioni
     */
    public async connect(url: string | undefined = this.url, { handshake, reconnectTimeout, connectTimeout }: ConnectOptions = {}): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Se il WebSocket è già connesso, o lo sta facendo, la connessione esistente non va alterata
                if(this.socket?.readyState === WebSocket.OPEN || this.socket?.readyState === WebSocket.CONNECTING)
                    // Sollevo un'eccezione
                    return reject(new Error('The WebSocket is already connected'));


                // Se è presente una vecchia istanza
                if(this.socket != undefined) {
                    // Rimuovo tutti i listener
                    this.socket.onopen = () => {};
                    this.socket.onerror = () => {};
                    this.socket.onmessage = () => {};
                    this.socket.onclose = () => {};
                }

                // Inizializzo le proprietà all'interno della classe
                // Url
                if(this.url == undefined && url == undefined)
                    return reject(new Error('No url specified'));

                this.url = url || this.url!;

                // Reconnect timeout
                if(reconnectTimeout !== undefined)
                    this.reconnectTimeout = reconnectTimeout;

                // Handshake data
                if(handshake !== undefined)
                    this.handshake = handshake;

                // Connect timeout
                if(connectTimeout !== undefined)
                    this.connectTimeout = connectTimeout;

                // Annullo la riconnessione in attesa, sostituita da questa connessione
                this.stopped = false;
                this.cancelReconnect();

                // Aggiorno il flag per l'handshake
                this.waitingForHandshake = true;

                // Inizializzo il WebSocket
                const socket = this.socket = new WebSocket(this.url);

                // I messaggi vengono consegnati come ArrayBuffer, leggibili subito e quindi nell'ordine di arrivo
                socket.binaryType = 'arraybuffer';

                // Se la connessione non viene completata in tempo, la interrompo
                const timeout = setTimeout(
                    () => {
                        this.fail(new ProtocolError(4002, 'Timeout while connecting'));
                    },
                this.connectTimeout);

                this.failed = reject;

                // L'apertura del WebSocket non basta: la connessione è completa quando il server accetta i dati di handshake e invia i suoi
                let openEvent: Event;
                socket.onopen = (event: Event) => {
                    openEvent = event;
                    socket.send(encodeData(this.handshake ?? null));
                };

                this.opened = () => {
                    clearTimeout(timeout);
                    this.waitingForHandshake = false;

                    this.raise('open', openEvent);
                    resolve();
                };

                socket.onmessage = (event: MessageEvent) => this.receive(event.data);

                socket.onerror = (event: Event) => {
                    this.raise('error', event);
                    reject(event);
                };

                socket.onclose = (event: CloseEvent) => {
                    // Il WebSocket non è più utilizzabile
                    this.socket = undefined;

                    clearTimeout(timeout);
                    clearTimeout(this.heartbeatTimeout);

                    // Se la connessione non era ancora completa, connect fallisce; Altrimenti questa chiamata non ha effetto
                    reject(new Error(`The connection was closed before the end of the handshake (${event.code}${event.reason === '' ? '' : `: ${event.reason}`})`));

                    // Se è presente un timeout di riconnessione e la disconnessione non è stata richiesta dall'utente
                    if(this.reconnectTimeout != undefined && !this.stopped)
                        // Imposto il timeout per la riconnessione
                        this.reconnectTimer = setTimeout(() => this.connect().catch(() => { /* L'errore è già notificato dall'evento "error" */ }), this.reconnectTimeout);

                    // Sollevo l'evento
                    this.raise('close', event);
                };
            }
        )
    }

    /**
     * Disconnette il WebSocket, annullando anche la connessione in corso o la riconnessione in attesa
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    public async disconnect(code: number = 1000, reason: string = ''): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Se è in attesa una riconnessione, è sufficiente annullarla
                if(this.cancelReconnect()) {
                    this.stopped = true;
                    return resolve();
                }

                // Mi assicuro che il WebSocket non sia già disconnesso
                if(this.socket == undefined || this.socket.readyState === WebSocket.CLOSING || this.socket.readyState === WebSocket.CLOSED)
                    return reject(new Error('The WebSocket isn\'t connected or is already trying to close the connection'));

                // Termino la promise alla disconnessione effettuata; L'evento "close" segue sempre un eventuale errore.
                // Interrompendo una connessione in corso l'evento può arrivare subito, quindi mi metto in ascolto prima di chiudere
                const socket = this.socket;
                const closed = () => resolve();
                socket.addEventListener('close', closed, { once: true });

                // Una chiusura volontaria non deve causare una riconnessione
                this.stopped = true;

                try {
                    socket.close(code, reason);
                } catch (error) {
                    // Il codice o la ragione non sono validi: la connessione resta aperta
                    socket.removeEventListener('close', closed);
                    this.stopped = false;
                    reject(error as Error);
                }
            }
        )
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
     * Ottiene lo stato attuale del WebSocket
     */
    get status(): 'connecting' | 'handshake' | 'open' | 'closing' | 'closed' {
        switch(this.socket?.readyState) {
            case WebSocket.CONNECTING:
                return 'connecting';

            case WebSocket.OPEN:
                return (this.waitingForHandshake) ? 'handshake' : 'open';

            case WebSocket.CLOSING:
                return 'closing';

            case WebSocket.CLOSED:
            default:
                return 'closed';
        }
    }


    /**
     * Funzione di supporto interna
     * Richiamata alla connessione o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il WebSocket sia ancora connesso.
     */
    private checkHeartbeat = () => {
        // Se è presente, rimuovo il timeout di heartbeat
        if(this.heartbeatTimeout != undefined)
            clearTimeout(this.heartbeatTimeout);

        // Imposto un nuovo timeout di heartbeat
        this.heartbeatTimeout = setTimeout(
            () => {
                // Verifico sia presente un socket connesso
                if(this.socket == undefined || this.status !== 'open')
                    return;

                // Il server non ha effettuato richieste di ping; mi disconnetto
                this.socket?.close();
            },
        this.heartbeatInterval);
    }


    /**
     * Funzione di supporto interna
     * Genera l'id di una richiesta, saltando quelli ancora in attesa di risposta e lo 0, che indica una richiesta senza risposta
     */
    private nextRequestId(): number {
        while(this.requestId > MAX_ID || this.pendingRequests.has(this.requestId))
            this.requestId = this.requestId >= MAX_ID ? 1 : this.requestId + 1;

        return this.requestId++;
    }

    /**
     * Solleva un'evento e invia la richiesta al client
     * @param eventName Il nome dell'evento
     * @param payload Il payload da mandare con l'evento; Sarà il primo parametro della funzione richiamata dal server
     * @param callback La funzione di callback; se presente, richiede una risposta al server e richiama il callback con la risposta come parametro
     * @param requestTimeout Opzionale, il tempo in ms dopo il quale considerare la richiesta in timeout
     */
    public emit(eventName: string, payload: any, callback?: (response: any) => void, requestTimeout: number = 5 * 1000): void {
        // Mi assicuro che il WebSocket sia connesso
        if(this.socket == undefined || this.status !== 'open')
            throw new Error('The WebSocket is not connected');

        // Mi assicuro che non sia un evento gestito dalla classe
        if(RESERVED_EVENTS.includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');

        if(new TextEncoder().encode(eventName).length > 255)
            throw new Error('Event name too long (max 255 bytes)');


        // Ottengo un id univoco
        const id = (callback == undefined) ? 0 : this.nextRequestId();

        // Costruisco il messaggio prima di registrare la richiesta, perché il payload potrebbe non essere convertibile in JSON
        const message = encodeRequest(id, eventName, payload);

        // Se è presente un callback
        if(callback != undefined) {
            // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
            const timeout = setTimeout(
                () => {
                    // Elimino la richiesta in attesa
                    this.pendingRequests.delete(id);

                    // Richiamo il callback con un errore di timeout
                    this.guard(() => callback(new Error('Timeout')));
                },
            requestTimeout);

            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests.set(id, (response: any) => {
                // Elimino la richiesta in sospeso, che può ricevere una sola risposta
                this.pendingRequests.delete(id);

                // Rimuovo il timeout
                clearTimeout(timeout);

                // Richiamo il callback con la risposta
                this.guard(() => callback(response));
            });
        }

        // Invio il messaggio
        this.socket.send(message);
    }

    /**
     * Funzione di supporto interna
     * Gestisce un messaggio in arrivo
     * @param data Il contenuto del messaggio
     */
    private receive(data: string | ArrayBuffer): void {
        this.receiveMessage(data).catch((error) => this.fail(error));
    }

    /**
     * Funzione di supporto interna
     * Gestisce un errore avvenuto durante la gestione di un messaggio.
     * Se la causa sono dati non validi chiude la connessione, perché quelli successivi non sarebbero attendibili.
     * @param error L'errore
     */
    private fail(error: Error): void {
        this.raise('error', error);

        if(error instanceof ProtocolError) {
            this.failed?.(error);
            this.socket?.close(error.code, error.message);
        }
    }

    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo e gestisce richieste e risposte asincrone
     * @param data Il contenuto del messaggio
     */
    private async receiveMessage(data: string | ArrayBuffer): Promise<void> {
        // Non sono previsti messaggi di tipo testuale
        if(typeof data === 'string')
            throw new Error(`Received non-standard text message: ${data}`);

        const message = new Uint8Array(data);

        // Se non ho ancora ricevuto le informazioni sull'handshake
        if(this.waitingForHandshake) {
            // Ottengo la frequenza con il quale il server invia i ping
            const pingInterval = decodeData(message)?.pingInterval;

            if(typeof pingInterval !== 'number')
                throw new ProtocolError(4002, 'Invalid handshake');

            this.heartbeatInterval = pingInterval + 500; // Aggiungo 500ms per la latenza

            // La connessione è completa: da ora verifico che arrivino i ping del server
            this.opened!();
            this.checkHeartbeat();

            // Esco dalla funzione
            return;
        }

        // Il primo byte contiene il tipo di messaggio
        switch(message[0]) {
            case MESSAGE.PING:
                // Rispondo con lo stesso contenuto
                this.socket!.send(concat([MESSAGE.PONG], message.subarray(1)));

                // Richiamo la funzione per verificare la connessione
                this.checkHeartbeat();
                break;

            case MESSAGE.PONG:
                break;

            case MESSAGE.REQUEST:
                await this.receiveRequest(message);
                break;

            case MESSAGE.RESPONSE:
            case MESSAGE.FAILURE:
                this.receiveResponse(message);
                break;

            default:
                throw new ProtocolError(4002, message.length === 0 ? 'Empty message' : 'Unknown message type');
        }
    }

    /**
     * Funzione di supporto interna
     * Richiama gli handler dell'evento richiesto e, se necessario, invia la risposta
     * @param message Il messaggio ricevuto
     */
    private async receiveRequest(message: Uint8Array): Promise<void> {
        const { id, eventName, payload: rawPayload } = decodeRequest(message);

        // Mi assicuro che non sia un evento gestito dalla classe
        if(RESERVED_EVENTS.includes(eventName))
            throw new Error(`Received emit for a reserved event: ${eventName}`);

        const payload = decodeData(rawPayload);

        // Se un handler fallisce, l'errore completo resta locale: chi attende la risposta sa solo che la richiesta non è riuscita
        let response: Uint8Array<ArrayBuffer>;

        try {
            // Vale il risultato del primo handler che ne restituisce uno
            let result: any;

            for(const handler of this.handlers.get(eventName) ?? []) {
                // Richiamo l'handler
                const handlerResult = await handler.call(undefined, payload);

                if(result === undefined)
                    result = handlerResult;
            }

            // Se l'id è 0 la risposta non è richiesta
            if(id === 0)
                return;

            response = encodeResponse(id, result);
        } catch (error) {
            this.report(error);

            if(id === 0)
                return;

            response = encodeFailure(id);
        }

        this.socket!.send(response);
    }

    /**
     * Funzione di supporto interna
     * Consegna una risposta a chi ha effettuato la richiesta
     * @param message Il messaggio ricevuto
     */
    private receiveResponse(message: Uint8Array): void {
        const { id, payload } = decodeResponse(message);

        // Cerco la richiesta in sospeso
        const resolve = this.pendingRequests.get(id);

        if(resolve == undefined)
            throw new Error(`Received a response for id ${id} but no pending request was found`);

        resolve(message[0] === MESSAGE.FAILURE ? new Error('The remote handler failed') : decodeData(payload));
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'open', handler: (event: Event) => void): void
    public on(type: 'error', handler: (error: Event | Error) => void): void
    public on(type: 'close', handler: (event: CloseEvent) => void): void
    public on(type: string, handler: (data: any) => any): void
    public on(type: string, handler: (data: any) => any): void {
        // Aggiungo l'handler a quelli già presenti
        this.handlers.set(type, [...this.handlers.get(type) ?? [], handler]);
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
    public off(type: 'open', handler?: (event: Event) => void): void
    public off(type: 'error', handler?: (error: Event | Error) => void): void
    public off(type: 'close', handler?: (event: CloseEvent) => void): void
    public off(type: string, handler?: (data: any) => any): void
    public off(type: string, handler?: (data: any) => any): void {
        // Se non è presente un handler da eliminare
        if(handler == undefined) {
            // Rimuovo tutti gli handler del tipo specificato
            this.handlers.delete(type);

            // Esco dalla funzione
            return;
        }

        // Trovo l'indice dell'handler; Uso una copia per non alterare un'eventuale iterazione in corso
        const handlers = [...this.handlers.get(type) ?? []];
        const index = handlers.indexOf(handler);

        // Se non l'ho trovato
        if(index === -1)
            throw new Error(`Attempted to remove an handler for ${type} event type but it wasn't found`);

        // Rimuovo l'handler
        handlers.splice(index, 1);
        this.handlers.set(type, handlers);
    }

    /**
     * Funzione di supporto interna
     * Richiama del codice fornito dall'utente, notificando gli errori con l'evento "error" invece di propagarli
     * @param run La funzione da eseguire, che può restituire una promise
     */
    private guard(run: () => any): void {
        try {
            Promise.resolve(run()).catch((error) => this.report(error));
        } catch (error) {
            this.report(error);
        }
    }

    /**
     * Funzione di supporto interna
     * Notifica un errore del codice fornito dall'utente con l'evento "error" o, se nessuno lo ascolta, nella console
     * @param error L'errore, che può essere qualunque valore
     */
    private report(error: unknown): void {
        if((this.handlers.get('error') ?? []).length > 0)
            this.raise('error', toError(error));
        else
            // eslint-disable-next-line no-console
            console.error(error);
    }

    /**
     * Funzione di supporto interna
     * Solleva un'evento richiamando tutti gli handler ad esso associati
     * @param type Il tipo di evento
     * @param data Il parametro da passare agli handler
     */
    private raise(type: 'open', data: Event): void;
    private raise(type: 'error', data: Event | Error): void;
    private raise(type: 'close', data: CloseEvent): void;
    private raise(type: 'open' | 'error' | 'close', data?: any): void {
        for(const handler of this.handlers.get(type) ?? []) {
            if(type !== 'error') {
                this.guard(() => handler(data));
                continue;
            }

            // Un errore nell'evento "error" non può essere notificato con lo stesso evento, che si ripeterebbe all'infinito
            try {
                // eslint-disable-next-line no-console
                Promise.resolve(handler(data)).catch((error) => console.error(error));
            } catch (error) {
                // eslint-disable-next-line no-console
                console.error(error);
            }
        }
    }
}