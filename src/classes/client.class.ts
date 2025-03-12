// Wrapper per la classe Websocket
let WebSocketClass: typeof WebSocket;

// Se WebSocket non è definito
if(typeof WebSocket === "undefined") {
    // Significa che siamo in un'ambiente NodeJS, importo dinamicamente il pacchetto
    import("ws").then(
        (ws) => {
            WebSocketClass = <unknown> ws.WebSocket as typeof WebSocket;
        }
    ).catch(
        () => {
            throw new Error("WebSocket is not available. Please install the 'ws' package with 'npm install ws'");
        }
    );
} else 
    // Altrimenti, se è definita, la assegno alla variabile wrapper
    WebSocketClass = WebSocket;


export default class Client {
    private heartbeatInterval: number = (5 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url?: string;
    private reconnectTimeout?: number | null = null;
    private socket?: WebSocket;

    private handshakeData?: any;
    private handshakeStatus: 'waiting' | 'sent-info' | 'completed' = 'waiting';
    private requestedDisconnected: boolean = false;

    private requestId: number = 1;
    private pendingRequests: { [id: number]: (data: Buffer | Error) => void } = {};

    private handlers: {
        open?: Array<(event: Event) => void>,
        error?: Array<(event: Event) => void>,
        close?: Array<(event: CloseEvent) => void>,
        '*'?: Array<(type: string, data: any) => void>
    } & {
        [eventName: string]: Array<(data: any) => any>
    } = {};


    /**
     * Connette il WebSocketClass
     * @param url L'url al quale connettersi. Obbligatorio alla prima connessione.
     * @param allowReject Opzionale, indica se sollevare eccezioni in caso di errore. Default: false
     * @param reconnectTimeout Opzionale, indica il periodo di tempo in ms prima di ritentare la connessione. Se non specificato, mantiene l'ultimo valore inserito.
     */
    public async connect({ url, allowReject, handshakeData, reconnectTimeout }: { url?: string, allowReject?: boolean, handshakeData?: any, reconnectTimeout?: number | null } = {}): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Verifico che il WebSocketClass non sia già istanziato OPPURE già connesso
                if(this.socket != undefined && this.socket.readyState === WebSocketClass.OPEN) {
                    // Se posso sollevare un'eccezione
                    if(allowReject !== true)
                        reject(new Error('The WebSocketClass is already connected'));
                    else
                        // Altrimenti termino la promise
                        resolve();
                }


                // Se è presente una vecchia istanza
                if(this.socket != undefined) {
                    // Rimuovo tutti i listener
                    this.socket.onopen = () => {};
                    this.socket.onerror = () => {};
                    this.socket.onmessage = () => {};
                    this.socket.onclose = () => {};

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


                // Inizializzo il WebSocketClass
                this.socket = new WebSocketClass(this.url);


                // Aggiungo i listener
                this.socket!.onopen = (event: Event) => {
                    // Sollevo l'evento
                    this.raise('open', event);
                }

                this.socket!.onerror = (event: Event) => {
                    // Sollevo l'evento
                    this.raise('error', event);
                }

                this.socket!.onmessage = (event: MessageEvent) => {
                    // Gestisco l'evento e lo decodifico
                    this.handle(event);

                    // Avvio o riavvio il timer per l'heartbeat
                    this.checkHeartbeat();
                }

                this.socket!.onclose = (event: CloseEvent) => {
                    // Se è presente un timeout per l'heartbeat
                    if(this.heartbeatTimeout != undefined)
                        // Lo rimuovo
                        clearTimeout(this.heartbeatTimeout);

                    // Se è presente un timeout di riconnessione e la disconnessione non è richiesta dal client
                    if(this.reconnectTimeout != undefined && !this.requestedDisconnected)
                        // Imposto il timeout per la riconnessione
                        setTimeout(() => this.connect(), this.reconnectTimeout!);

                    // Reimposto il flag
                    this.requestedDisconnected = false;
                    
                    // Sollevo l'evento
                    this.raise('close', event);
                }

                
                // Dichiaro le funzioni per la promise
                const connected = () => { resolve(); cleanup(); } // Termino la promise alla connessione effettuata e avvio l'heartbeat
                const error = (err: Event) => { allowReject ? reject(err) : resolve(); cleanup(); } // Sollevo un'errore nella promise
 
                // Aggiungo i listener per la promise
                this.socket!.addEventListener('open', connected, { once: true })
                this.socket!.addEventListener('error', error, { once: true });

                // Funzione di supporto per eliminare i listener correlati alla promise
                const cleanup = () => {
                    this.socket?.removeEventListener('open', connected);
                    this.socket?.removeEventListener('error', error);
                }
            }
        )
    }

    /**
     * Disconnette il WebSocketClass
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    public async disconnect(code?: number, reason?: string): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Mi assicuro che il WebSocketClass non sia già disconnesso
                if(this.socket == undefined || this.socket.readyState === WebSocketClass.CLOSING || this.socket.readyState === WebSocketClass.CLOSED)
                    return reject(new Error('The WebSocketClass isn\'t connected or is already trying to close the connection'));

                // Imposto il flag all'interno della classe
                this.requestedDisconnected = true;

                // Effettuo la richiesta di disconnessione
                this.socket.close(code, reason);


                // Dichiaro le funzioni per la promise
                const closed = () => { resolve(); cleanup(); } // Termino la promise alla disconnessione effettuata
                const error = (err: Event) => { reject(err); cleanup(); } // Sollevo un'errore nella promise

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
     * Ottiene lo stato attuale del WebSocketClass
     */
    get status(): 'connecting' | 'handshake' | 'open' | 'closing' | 'closed' {
        switch(this.socket?.readyState) {
            case WebSocketClass.CONNECTING:
                return 'connecting';

            case WebSocketClass.OPEN:
                return (this.handshakeStatus === 'completed') ? 'open' : 'handshake';

            case WebSocketClass.CLOSING:
                return 'closing';

            case WebSocketClass.CLOSED:
            default:
                return 'closed';
        }
    }


    /**
     * Funzione di supporto interna
     * Richiamata alla connessione o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il WebSocketClass sia ancora connesso.
     */
    private checkHeartbeat = () => {
        // Se è presente, rimuovo il timeout di heartbeat
        if(this.heartbeatTimeout != undefined)
            clearTimeout(this.heartbeatTimeout);

        // Imposto un nuovo timeout di heartbeat
        this.heartbeatTimeout = setTimeout(
            () => {
                // Verifico sia presente un socket connesso
                if(this.socket != undefined && this.socket.readyState !== WebSocketClass.OPEN)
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
        // Mi assicuro che il WebSocketClass sia connesso
        if(this.socket == undefined || this.status !== 'open')
            throw new Error('The WebSocketClass is not connected');
    
        // Mi assicuro che non sia un evento gestito dalla classe
        if(['handshake', 'open', 'error', 'close', '*'].includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');
    
        // Estrapolo il nome dell'evento e lo valido
        const eventNameBytes = new TextEncoder().encode(eventName);
    
        if(eventNameBytes.length > 255)
            throw new Error('Event name too long (max 255 bytes)');
    

        // Ottengo un id univoco
        const id = this.requestId;
    
        // Se è presente un callback
        if(callback != undefined) {
            // Incremento il requestId fino a 255
            this.requestId = (this.requestId + 1) % 256;
    
            // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
            const timeout = setTimeout(
                () => {
                    delete this.pendingRequests[id];
                    callback(new Error('Timeout'));
                },
            requestTimeout);
    
            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests[id] = (response: Uint8Array | Error) => {
                // Se la risposta è un'errore, rimuovo il timeout
                if(!(response instanceof Error))
                    clearTimeout(timeout);
    
                // Richiamo il callback con la risposta
                callback(response);
            };
        }
    
        // Encode il payload
        const payloadBytes = this.encode(payload);
    
        
        // Costruisco il frame
        const frame = new Uint8Array(2 + ((callback == undefined) ? 0 : 1) + eventNameBytes.length + payloadBytes.length);

        // Indico che si tratta di una richiesta con (3) o senza (2) callback
        frame[0] = (callback == undefined) ? 2 : 3;
        
        // Id univoco della richiesta; presente solo se è una funzione con callback
        if(callback != undefined)
            frame[1] = id;
        
        // La lunghezza del nome dell'evento (max 1 byte)
        frame[1 + ((callback != undefined) ? 1 : 0)] = eventNameBytes.length;
    
        // Copio i dati nel frame
        frame.set(eventNameBytes, 2 + ((callback != undefined) ? 1 : 0));
        frame.set(payloadBytes, 2 + ((callback != undefined) ? 1 : 0) + eventNameBytes.length);
    
        // Invio il frame
        this.socket!.send(frame);
    }

    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo e gestire richieste e risposte asincrone
     */
    private async handle({ data: rawData }: MessageEvent): Promise<void> {
        // Dichiaro la variabile che conterrà il payload del messaggio
        let data: Uint8Array = new Uint8Array();

        // Qualsiasi tipo di data che ricevo, lo trasformo in buffer
        if(typeof rawData === 'string')
            data = new TextEncoder().encode(rawData);
        else if(rawData instanceof Buffer)
            data = new Uint8Array(rawData.buffer, rawData.byteOffset, rawData.byteLength);
        else if(rawData instanceof ArrayBuffer)
            data = new Uint8Array(rawData);
        else if(rawData instanceof Blob)
            data = new Uint8Array(await rawData.arrayBuffer());
        else if(Array.isArray(rawData)) {
            // Concatenazione di più Buffer in un unico Uint8Array
            const totalLength = rawData.reduce((sum, chunk) => sum + chunk.length, 0);
            data = new Uint8Array(totalLength);
        
            let offset = 0;
            for(const chunk of rawData) {
                data.set(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength), offset);
                offset += chunk.length;
            }
        } else
            throw new Error('Unsupported data type');

        
        // Se non ho ancora ricevuto le informazioni sull'handshake
        if(this.handshakeStatus === 'waiting') {
            // Ottengo la frequenza con il quale il server invia i ping
            const { pingInterval } = this.decode(data) as { pingInterval: number };
            this.heartbeatInterval = pingInterval + 500; // Aggiungo 500ms per la latenza
    
            // Invio le informazioni di autenticazione, se presenti
            const handshakeFrame = this.encode(this.handshakeData ?? null);
            this.socket!.send(handshakeFrame);
    
            // Aggiorno il flag
            this.handshakeStatus = 'sent-info';
            return;
        }
    
        // Se ho già ricevuto il primo frame di handshake
        if(this.handshakeStatus === 'sent-info') {
            this.handshakeStatus = 'completed';
            return;
        }
    

        // Estrapolo il primo byte
        const firstByte = data[0];

        // Estrapolo il tipo di messaggio
        switch(firstByte) {
            case 0: { // Ping
                // Richiamo la funzione per verificare la connessione
                this.checkHeartbeat();

                // Modifico il payload per trasformarlo in un "pong"
                data[0] = 1;

                // Invio il payload
                this.socket!.send(data);

                break;
            }

            case 1: { // Pong

                break;
            }

            case 2: // Richiesta senza necessità di risposta
            case 3: { // Richiesta con necessità di risposta
                // Estrapolo l'id del messaggio
                const id = (firstByte === 2) ? Number.NaN : data[1];
            

                // Estraggo la lunghezza del nome dell'evento
                const offset = (firstByte === 2) ? 0 : 1;
                const eventNameLength = data[1 + offset];
        
                // Estraggo il nome dell'evento
                const eventName = new TextDecoder().decode(data.slice(2 + offset, 2 + offset + eventNameLength));
        
                
                // Mi assicuro che non sia un evento gestito dalla classe
                if(['handshake', 'open', 'error', 'close', '*'].includes(eventName)) {
                    // TODO: Sollevo un errore
                    return;
                }
            
                // Estraggo il payload
                const payload = this.decode(data.slice(2 + offset + eventNameLength));
        
                // Ottengo gli handler collegati a quell'evento
                const specificHandlers = this.handlers[eventName] ?? [];
        
                // Dichiaro il flag e il callback per gestire la risposta, se richiesta
                let answered = false;
        
                for(const handler of specificHandlers) {
                    // Richiamo l'handler
                    const result = handler.call(undefined, payload);

                    // Se è presente un risultato e la richiesta ha un id
                    if(!answered && result !== undefined && id !== 0) {
                        // Aggiorno il flag
                        answered = true;

                        // Invio il frame di risposta
                        const frame = Buffer.concat([ Buffer.from([ 4, id ]), this.encode(result) ]);
                        this.socket!.send(frame);
                    }
                }
        
                // Ottengo gli handler generici
                const genericHandlers = this.handlers['*'] ?? [];
        
                for(const handler of genericHandlers)
                    handler.call(undefined, eventName, payload);
        
                // Verifico se era necessaria una risposta ma non ho trovato nessun handler
                if(!answered && firstByte === 3) {
                    // TODO: Sollevo un errore
                }
        
                break;
            }

            case 4: { // Risposta ad un evento sollevato precedentemente
                // Estrapolo l'id della richiesta
                const id = data[1];

                // Estrapolo la funzione di risoluzione della richiesta in sospeso
                const resolve = this.pendingRequests[id];
                            
                if(resolve == undefined) {
                    // TODO: Sollevo un errore
                    return;
                }

                // Estrapolo il payload
                const payload = this.decode(data.slice(2));

                // Richiamo la funzione
                resolve(payload);
                break;
            }
        }
    }


    /**
     * Funzione di supporto interna
     * Richiamata prima di emettere un evento e convertire i dati in un JSON Buffer
     * @param data I dati da codificare in un buffer
     * @returns Il buffer rappresentante i dati in JSON
     */
    private encode(data: any): Uint8Array {
        return new TextEncoder().encode(JSON.stringify(data));
    }

    /**
     * Funzione di supporto interna
     * Richiamata dopo aver ricevuto una richiesta o una risposta dal WebSocketClass
     * @param data Il Buffer da decodificare 
     * @returns Il dato originale, tratto dal contenuto in JSON del Buffer
     */
    private decode(data: Uint8Array): any {
        return JSON.parse(new TextDecoder().decode(data));
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'open', handler: (event: Event) => void): void
    public on(type: 'error', handler: (event: Event) => void): void
    public on(type: 'close', handler: (event: CloseEvent) => void): void
    public on(type: '*', handler: (type: string, data: any) => void): void
    public on(type: string, handler: (data: any) => any): void
    public on(type: string, handler: (((event: Event) => void) | ((event: CloseEvent) => void)) | ((type: string, data: any) => void) | ((data: any) => any)): void {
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
    public off(type: 'open', handler?: (event: Event) => void): void
    public off(type: 'error', handler?: (event: Event) => void): void
    public off(type: 'close', handler?: (event: CloseEvent) => void): void
    public off(type: '*', handler: (type: string, data: any) => void): void
    public off(type: string, handler?: (data: any) => any): void
    public off(type: string, handler?: (((event: Event) => void) | ((event: CloseEvent) => void)) | ((type: string, data: any) => void) | ((data: any) => any)): void {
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
    private raise(type: 'open', data: Event): void;
    private raise(type: 'error', data: Event): void;
    private raise(type: 'close', data: CloseEvent): void;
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