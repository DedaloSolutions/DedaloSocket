import WebSocket from 'ws';

export default class Client {
    private heartbeatInterval: number = (5 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url?: string;
    private reconnectTimeout?: number | null = null;
    private socket?: WebSocket;

    private handshakeData?: any;
    private handshakeStatus: 'waiting' | 'sent-info' | 'completed' = 'waiting';

    private requestId: number = 1;
    private pendingRequests: { [id: number]: (data: Buffer | Error) => void } = {};

    private handlers: {
        open?: Array<(event: WebSocket.Event) => void>,
        error?: Array<(event: WebSocket.ErrorEvent) => void>,
        close?: Array<(event: WebSocket.CloseEvent) => void>,
        '*'?: Array<(type: string, data: any) => void>
    } & {
        [eventName: string]: Array<(data: any, callback: (result: any) => Promise<void> | void) => any>
    } = {};


    /**
     * Connette il websocket
     * @param url L'url al quale connettersi. Obbligatorio alla prima connessione.
     * @param allowReject Opzionale, indica se sollevare eccezioni in caso di errore. Default: false
     * @param reconnectTimeout Opzionale, indica il periodo di tempo in ms prima di ritentare la connessione. Se non specificato, mantiene l'ultimo valore inserito.
     */
    public async connect({ url, allowReject, handshakeData, reconnectTimeout }: { url?: string, allowReject?: boolean, handshakeData?: any, reconnectTimeout?: number | null } = {}): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Verifico che il websocket non sia già istanziato OPPURE già connesso
                if(this.socket != undefined && this.socket.readyState === WebSocket.OPEN) {
                    // Se posso sollevare un'eccezione
                    if(allowReject !== true)
                        reject(new Error('The websocket is already connected'));
                    else
                        // Altrimenti termino la promise
                        resolve();
                }


                // Se è presente una vecchia istanza
                if(this.socket != undefined) {
                    // Rimuovo tutti i listener
                    this.socket.removeAllListeners();
                    this.socket.off('ping', this.checkHeartbeat);

                    // Reimposto il flag per l'handshake
                    this.handshakeStatus = 'waiting';
                }

                // Inizializzo le proprietà all'interno della classe
                // Url
                if(this.url == undefined && url == undefined)
                    reject(new Error('No url specified'));

                this.url = url || this.url!;

                // Reconnect timeout
                if(reconnectTimeout !== undefined)
                    this.reconnectTimeout = reconnectTimeout;

                // Handshake data
                if(handshakeData !== undefined)
                    this.handshakeData = handshakeData;


                // Inizializzo il websocket
                this.socket = new WebSocket(this.url);


                // Aggiungo i listener per l'heartbeat
                this.socket.addEventListener('open', this.checkHeartbeat);
                this.socket.addEventListener('message', this.checkHeartbeat);
                this.socket.on('ping', 
                    (payload) => {
                        // Rispondo con un pong
                        this.socket?.pong(payload);

                        // Riavvio il timeout per l'heartbeat
                        this.checkHeartbeat();
                    }
                );
                this.socket.addEventListener('close',
                    () => {
                        // Se è presente un timeout per l'heartbeat
                        if(this.heartbeatTimeout != undefined)
                            clearTimeout(this.heartbeatTimeout);
                    }
                )


                // Aggiungo i listener per la riconnessione, se necessari
                if(this.reconnectTimeout != undefined)
                    this.socket.addEventListener('close',
                        () => {
                            setTimeout(() => this.connect(), this.reconnectTimeout!);
                        }
                    )

                
                // Aggiungo i listener per gestire le richieste e le risposte
                this.socket.addEventListener('message', (event) => this.handle(event));


                // Aggiungo i listener alla nuova istanza per gli handler associati esternamente
                this.socket.addEventListener('open', (event) => this.raise('open', event));
                this.socket.addEventListener('error', (event) => this.raise('error', event));
                this.socket.addEventListener('close', (event) => this.raise('close', event));
        

                // Dichiaro le funzioni per la promise
                const connected = () => { resolve(); cleanup(); } // Termino la promise alla connessione effettuata e avvio l'heartbeat
                const error = (err: WebSocket.ErrorEvent) => { allowReject ? reject(err) : resolve(); cleanup(); } // Sollevo un'errore nella promise
 
                // Aggiungo i listener per la promise
                this.socket.addEventListener('open', connected, { once: true })
                this.socket.addEventListener('error', error, { once: true });

                // Funzione di supporto per eliminare i listener correlati alla promise
                const cleanup = () => {
                    this.socket?.removeEventListener('open', connected);
                    this.socket?.removeEventListener('error', error);
                }
            }
        )
    }

    /**
     * Disconnette il websocket
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    public async disconnect(code?: number, reason?: string): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Mi assicuro che il websocket non sia già disconnesso
                if(this.socket == undefined || this.socket.readyState === WebSocket.CLOSING || this.socket.readyState === WebSocket.CLOSED)
                    return reject(new Error('The websocket isn\'t connected or is already trying to close the connection'));

                // Effettuo la richiesta di disconnessione
                this.socket.close(code, reason);


                // Dichiaro le funzioni per la promise
                const closed = () => { resolve(); cleanup(); } // Termino la promise alla disconnessione effettuata
                const error = (err: WebSocket.ErrorEvent) => { reject(err); cleanup(); } // Sollevo un'errore nella promise

                // Aggiungo i listener per la promise
                this.socket.addEventListener('close', closed, { once: true })
                this.socket.addEventListener('error', error, { once: true });

                // Funzione di supporto per eliminare i listener correlati alla promise
                const cleanup = () => {
                    this.socket?.removeEventListener('close', closed);
                    this.socket?.removeEventListener('error', error);
                }
            }
        )
       

    }

    /**
     * Ottiene lo stato attuale del websocket
     */
    get status(): 'connecting' | 'handshake' | 'open' | 'closing' | 'closed' {
        switch(this.socket?.readyState) {
            case WebSocket.CONNECTING:
                return 'connecting';

            case WebSocket.OPEN:
                return (this.handshakeStatus === 'completed') ? 'open' : 'handshake';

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
     * Verifica che i ping del server arrivino e che, quindi, il websocket sia ancora connesso.
     */
    private checkHeartbeat = () => {
        // Se è presente, rimuovo il timeout di heartbeat
        if(this.heartbeatTimeout != undefined)
            clearTimeout(this.heartbeatTimeout);

        // Imposto un nuovo timeout di heartbeat
        this.heartbeatTimeout = setTimeout(
            () => {
                // Verifico sia presente un socket connesso
                if(this.socket != undefined && this.socket.readyState !== WebSocket.OPEN)
                    return;

                // Il server non ha effettuato richieste di ping; mi disconnetto
                this.socket?.close();
            },
        this.heartbeatInterval);
    }


    /**
     * Solleva un'evento e invia la richiesta al client
     * @param eventName Il nome dell'evento
     * @param payload Il payload da mandare con l'evento; Sarà il primo parametro della funzione richiamata dal server
     * @param callback La funzione di callback; se presente, richiede una risposta al server e richiama il callback con la risposta come parametro
     * @param requestTimeout Opzionale, il tempo in ms dopo il quale considerare la richiesta in timeout
     */
    public emit(eventName: string, payload: any, callback?: (response: any) => void, requestTimeout: number = 5 * 1000): void {
        // Mi assicuro che il websocket sia connesso
        if(this.socket == undefined || this.status !== 'open')
            throw new Error('The websocket is not connected');

        // Mi assicuro che non sia un evento gestito dalla classe
        if(['handshake', 'open', 'error', 'close', '*'].includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');

        
        // Se è specificato un callback, ottengo un id univoco e incremento requestId
        const id = (callback == undefined) ? 0 : this.requestId;

        // Estrapolo il nome dell'evento e lo valido
        const eventNameBytes = Buffer.from(eventName, 'utf-8');

        if(eventNameBytes.length > 255)
            throw new Error('Event name too long (max 255 bytes)');
        
        // Se è presente un callback
        if(callback != undefined) {
            // Incremento il requestId fino a 127, evitando lo zero
            this.requestId = (this.requestId + 1) % 128 || 1;

            // Imposto il timeout per definire la richiesta senza risposta
            const timeout = setTimeout(
                () => {
                    // Elimino la richiesta in sospeso
                    delete this.pendingRequests[id];

                    // Richiamo il callback con un'errore
                    callback(new Error('Timeout'));
                },
            requestTimeout);

            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests[id] = (response: Buffer | Error) => {
                // Se il callback è stato richiamato per una risposta
                if(!(response instanceof Error))
                    // Fermo il timeout
                    clearTimeout(timeout);

                // Richiamo il callback
                callback(response);
            }
        }


        const frame = Buffer.concat([
            Buffer.from([
                id | 0x80,               // Bit di richiesta (1) + Id univoco della richiesta; 0 se non è presente una funzione di callback
                eventNameBytes.length    // La lunghezza del nome dell'evento (max 1 byte)
            ]),
            eventNameBytes,              // Il nome dell'evento
            this.encode(payload)         // Il payload della richiesta
        ]);

        // Invio il frame
        this.socket.send(frame);
    }

    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo e gestire richieste e risposte asincrone
     */
    private handle({ data: rawData }: WebSocket.MessageEvent): void {
        // Inizializzo la variabile che conterrà il buffer
        let data: Buffer = Buffer.alloc(0);
        
        // Qualsiasi tipo di data che ricevo, lo trasformo in buffer
        if(rawData instanceof Buffer)
            data = rawData;
        
        if(typeof rawData === 'string')
            data = Buffer.from(rawData, 'utf-8');
    
        if(rawData instanceof ArrayBuffer)
            data = Buffer.from(rawData);
    
        if(Array.isArray(rawData))
            data = Buffer.concat(rawData);


        // Se non ho ancora ricevuto le informazioni sull'handshake
        if(this.handshakeStatus === 'waiting') {
            // Ottengo la frequenza con il quale il server invia i ping
            const { pingInterval } = this.decode(data) as { pingInterval: number };
            this.heartbeatInterval = pingInterval + 500; // Aggiungo 500ms per la latenza

            // Invio le informazioni di autenticazione, se presenti
            const handshakeFrame = this.encode(this.handshakeData === undefined ? null : this.handshakeData);
            this.socket?.send(handshakeFrame);

            // Aggiorno il flag
            this.handshakeStatus = 'sent-info';

            // Esco dalla funzione
            return;
        }

        // Se ho già ricevuto il primo frame di handshake
        else if(this.handshakeStatus === 'sent-info') {
            // Dichiaro l'handshake come concluso
            this.handshakeStatus = 'completed';

            // Esco dalla funzione
            return;
        }

        
        // Estrapolo il primo byte
        const firstByte = data.readUInt8(0);

        // Estrapolo l'id del messaggio
        const id = firstByte & 0x7F;

        // Controllo se è una richiesta o una risposta
        const isRequest = (firstByte & 0x80) !== 0;

        // Se è una richiesta
        if(isRequest) {
            // Estraggo la lunghezza del nome dell'evento (secondo byte)
            const eventNameLength = data.readUInt8(1);

            // Estraggo il nome dell'evento
            const eventName = data.slice(2, 2 + eventNameLength).toString('utf-8');

            // Mi assicuro che non sia un evento gestito dalla classe
            if(['handshake', 'open', 'error', 'close', '*'].includes(eventName)) {
                // TODO: Sollevo un'errore

                // Esco dalla funzione
                return;
            }

            // Estraggo il payload
            const payload = this.decode(data.slice(2 + eventNameLength));


            // Ottengo gli handler collegati a quell'evento
            const specificHandlers = this.handlers[eventName] ?? [];

            // Dichiaro il flag e il callback per gestire la risposta, se richiesta
            let answered: boolean = false;

            const callback = (result: any) => {
                // Verifico che la richiesta necessiti una risposta e che non sia già stata data
                if(id === 0 && answered)
                    return;

                // Verifico che sia presente un risultato
                if(result === undefined)
                    return;


                // Invio il frame di risposta
                const frame = Buffer.concat([ Buffer.from([ id & 0x7F ]), this.encode(result) ]);
                this.socket?.send(frame);

                // Aggiorno il flag
                answered = true;
            }

            for(const handler of specificHandlers)
                // Richiamo l'handler
                handler.call(undefined, payload, callback);


            // Ottengo gli handler generici
            const genericHandlers = this.handlers['*'] ?? [];

            // Per ogni handler generico
            for(const handler of genericHandlers)
                // Richiamo l'handler
                handler.call(undefined, eventName, payload);

            
            // Verifico se era necessaria una risposta ma non ho trovato nessun handler
            if(!answered && id !== 0) {
                // TODO: Sollevo un'errore
            }

            // Esco dalla funzione
            return;
        }

        // Altrimenti è una risposta
        // Cerco la funzione da richiamare tra le richieste in attesa
        const resolve = this.pendingRequests[id];

        if(resolve == undefined) {
            // TODO: Sollevo un'errore

            // Esco dalla funzione
            return;
        }

        // Estrapolo il payload
        const payload = this.decode(data.slice(1));

        // Richiamo la funzione
        resolve(payload);
    }


    /**
     * Funzione di supporto interna
     * Richiamata prima di emettere un evento e convertire i dati in un JSON Buffer
     * @param data I dati da codificare in un buffer
     * @returns Il buffer rappresentante i dati in JSON
     */
    private encode(data: any): Buffer {
        return Buffer.from(JSON.stringify(data), 'utf-8');
    }

    /**
     * Funzione di supporto interna
     * Richiamata dopo aver ricevuto una richiesta o una risposta dal websocket
     * @param data Il Buffer da decodificare 
     * @returns Il dato originale, tratto dal contenuto in JSON del Buffer
     */
    private decode(data: Buffer): any {
        return JSON.parse(data.toString('utf-8'));
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'open', handler: (event: WebSocket.Event) => void): void
    public on(type: 'error', handler: (event: WebSocket.ErrorEvent) => void): void
    public on(type: 'close', handler: (event: WebSocket.CloseEvent) => void): void
    public on(type: '*', handler: (type: string, data: any) => void): void
    public on(type: string, handler: (data: any, callback: (result: any) => Promise<void> | void) => any): void
    public on(type: string, handler: (((event: WebSocket.Event) => void) | ((event: WebSocket.ErrorEvent) => void)) | ((event: WebSocket.CloseEvent) => void) | ((type: string, data: any) => void) | ((data: any, callback: (result: any) => Promise<void> | void) => any)): void {
        // Mi assicuro che l'array sia inizializzato
        if(this.handlers[type] == undefined)
            this.handlers[type] = [];

        // Aggiungo l'handler all'oggetto
        this.handlers[type].push(handler as any);
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
    public off(type: 'open', handler?: (event: WebSocket.Event) => void): void
    public off(type: 'error', handler?: (event: WebSocket.ErrorEvent) => void): void
    public off(type: 'close', handler?: (event: WebSocket.CloseEvent) => void): void
    public off(type: '*', handler: (type: string, data: any) => void): void
    public off(type: string, handler?: (data: any, callback: (result: any) => Promise<void> | void) => any): void
    public off(type: string, handler?: (((event: WebSocket.Event) => void) | ((event: WebSocket.ErrorEvent) => void)) | ((event: WebSocket.CloseEvent) => void) | ((type: string, data: any) => void) | ((data: any, callback: (result: any) => Promise<void> | void) => any)): void {
        // Se non è presente un handler da eliminare
        if(handler == undefined) {
            // Rimuovo tutti gli handler del tipo specificato
            delete this.handlers[type];

            // Esco dalla funzione
            return;
        }

        // Estrapolo gli handlers del tipo specificato
        const handlers = this.handlers[type];

        // Trovo l'indice dell'handler
        const index = (handlers ?? []).findIndex(h => h === handler);

        // Se non l'ho trovato
        if(index === -1)
            throw new Error(`Attempted to remove an handler for ${type} event type but it wasn't found`);

        // Rimuovo l'handler
        handlers!.splice(index, 1);
    }

    /**
     * Funzione di supporto interna
     * Solleva un'evento richiamando tutti gli handler ad esso associati
     * @param type Il tipo di evento
     * @param data Il parametro da passare agli handler
     */
    private raise(type: 'open', data: WebSocket.Event): void;
    private raise(type: 'error', data: WebSocket.ErrorEvent): void;
    private raise(type: 'close', data: WebSocket.CloseEvent): void;
    private raise(type: 'open' | 'error' | 'close', data?: any): void {
        // Estrapolo gli handlers del tipo specificato
        const handlers = (this.handlers[type] ?? []);

        // Per ogni handler, lo richiamo con il testo specificato
        for(const handler of handlers)
            // Richiamo l'handler
            handler(data as any);


        // Estrapolo gli handlers generici
        const genericHandlers = (this.handlers['*'] ?? []);

        for(const handler of genericHandlers)
            handler(type, data as any);
    }
}