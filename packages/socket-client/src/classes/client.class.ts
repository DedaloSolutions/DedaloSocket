export default class Client {
    private heartbeatInterval: number = (5 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private url?: string;
    private reconnectTimeout?: number | null = null;
    private socket?: WebSocket;

    private handshake?: any;
    private waitingForHandshake: boolean = false;

    private requestId: number = 1;
    private pendingRequests: { [id: number]: (data: Uint8Array | Error) => void } = {};

    private handlers: {
        open?: Array<(event: Event) => void>,
        error?: Array<(event: Event) => void>,
        close?: Array<(event: CloseEvent) => void>,
    } & {
        [eventName: string]: Array<(data: any) => any>
    } = {};


    /**
     * Connette il WebSocket
     * @param url L'url al quale connettersi. Obbligatorio alla prima connessione.
     * @param reconnectTimeout Opzionale, indica il periodo di tempo in ms prima di ritentare la connessione. Se non specificato, mantiene l'ultimo valore inserito.
     * @param handshake Opzionale, le informazioni da inviare all'handshake
     */
    public async connect(url: string | undefined = this.url, { handshake, reconnectTimeout }: { handshake?: any, reconnectTimeout?: number | null } = {}): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Verifico che il WebSocket non sia già istanziato OPPURE già connesso
                if(this.socket != undefined && this.socket.readyState === WebSocket.OPEN)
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


                // Aggiorno il flag per l'handshake
                this.waitingForHandshake = true;

                // Inizializzo il WebSocket
                this.socket = new WebSocket(this.url);

                // Aggiungo i listener
                this.socket!.onopen = (event: Event) => {
                    // Invio le informazioni di handshake
                    // this.socket!.send(this.encode(this.handshake ?? null));
                    
                    // Sollevo l'evento
                    this.raise('open', event);
                }
                
                this.socket!.onerror = (event: Event) => this.raise('error', event);
                this.socket!.onmessage = (event: MessageEvent) => this.handle(event);
                this.socket!.onclose = (event: CloseEvent) => {
                    // Se è presente un timeout per l'heartbeat
                    if(this.heartbeatTimeout != undefined)
                        // Lo rimuovo
                        clearTimeout(this.heartbeatTimeout);

                    // Se è presente un timeout di riconnessione e la disconnessione non è richiesta dal client
                    if(this.reconnectTimeout != undefined)
                        // Imposto il timeout per la riconnessione
                        setTimeout(() => this.connect(), this.reconnectTimeout!);
                    
                    // Sollevo l'evento
                    this.raise('close', event);
                }

                
                // Dichiaro le funzioni per la promise
                const connected = () => { resolve(); cleanup(); } // Termino la promise alla connessione effettuata e avvio l'heartbeat
                const error = (err: Event) => { reject(err); cleanup(); } // Sollevo un'errore nella promise
 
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
     * Disconnette il WebSocket
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    public async disconnect(code: number = 1000, reason: string = ''): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                // Mi assicuro che il WebSocket non sia già disconnesso
                if(this.socket == undefined || this.socket.readyState === WebSocket.CLOSING || this.socket.readyState === WebSocket.CLOSED)
                    return reject(new Error('The WebSocket isn\'t connected or is already trying to close the connection'));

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
        if(['handshake', 'open', 'error', 'close', '*'].includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');
    
        // Estrapolo il nome dell'evento e lo valido
        const eventNameBytes = new TextEncoder().encode(eventName);
    
        if(eventNameBytes.length > 255)
            throw new Error('Event name too long (max 255 bytes)');
    

        // Ottengo un id univoco
        const id = (callback == undefined) ? 0 : this.requestId;
    
        // Se è presente un callback
        if(callback != undefined) {
            // Incremento il requestId fino a 255, evitando lo zero
            this.requestId = ((this.requestId + 1) % 256) || 1;
    
            // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
            const timeout = setTimeout(
                () => {
                    // Elimino la richiesta in attesa
                    delete this.pendingRequests[id];

                    // Richiamo il callback con un errore di timeout
                    callback(new Error('Timeout'));
                },
            requestTimeout);
    
            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests[id] = (response: Uint8Array | Error) => {
                // Rimuovo il timeout
                clearTimeout(timeout);
    
                // Richiamo il callback con la risposta
                callback(response);
            };
        }
    
        // Converto il payload in un UInt8Array
        const payloadBytes = this.encode(payload);
    
        
        // Costruisco il frame
        const frame = new Uint8Array(3 + eventNameBytes.length + payloadBytes.length);
        frame[0] = 2; // Il primo byte definisce il tipo di pacchetto: richiesta (2)
        frame[1] = id; // Il secondo byte contiene l'id univoco della richiesta; se non è presente il callback, è zero
        frame[2] = eventNameBytes.length; // Il terzo byte indica la lunghezza del nome dell'evento (max 1 byte)
    
        // Copio il nome dell'evento e il payload
        frame.set(eventNameBytes, 3);
        frame.set(payloadBytes, 3 + eventNameBytes.length);
    
        // Invio il frame
        this.socket!.send(frame);
    }

    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo e gestire richieste e risposte asincrone
     */
    private async handle({ data: rawData }: MessageEvent): Promise<void> {
        // Dichiaro la variabile che conterrà il payload del messaggio
        let data: Uint8Array;

        // Converto i dati in arrivo in un UInt8Array
        if(typeof rawData === 'string') {
            // String --> Uint8Array
            data = new TextEncoder().encode(rawData);
        } else if(rawData instanceof Blob) {
            // Blob --> ArrayBuffer --> Uint8Array
            data = new Uint8Array(await rawData.arrayBuffer());
        } else {
            // Tipo sconosciuto di dato
            throw new Error('Unsupported data type');
        }
        
        // Se non ho ancora ricevuto le informazioni sull'handshake
        if(this.waitingForHandshake) {
            // Ottengo la frequenza con il quale il server invia i ping
            const { pingInterval } = this.decode(data) as { pingInterval: number };
            this.heartbeatInterval = pingInterval + 500; // Aggiungo 500ms per la latenza
    
            // Invio le informazioni di autenticazione, se presenti
            const handshakeFrame = this.encode(this.handshake ?? null);
            this.socket!.send(handshakeFrame);
    
            // Aggiorno il flag
            this.waitingForHandshake = false;

            // Esco dalla funzione
            return;
        }
    

        // Estrapolo il primo byte
        const firstByte = data[0];

        // Estrapolo il tipo di messaggio
        switch(firstByte) {
            case 0: { // Ping
                // Modifico il payload per trasformarlo in un "pong"
                data[0] = 1;

                // Invio il payload
                this.socket!.send(data);

                // Richiamo la funzione per verificare la connessione
                this.checkHeartbeat();
                break;
            }

            case 1: { // Pong

                break;
            }

            case 2: { // Richiesta
                // Estrapolo l'id del messaggio
                const id = data[1];
            

                // Estraggo la lunghezza del nome dell'evento
                const eventNameLength = data[2];
        
                // Estraggo il nome dell'evento
                const eventName = new TextDecoder().decode(data.slice(3, 3 + eventNameLength));
        
                
                // Mi assicuro che non sia un evento gestito dalla classe
                if(['handshake', 'open', 'error', 'close'].includes(eventName)) {
                    // TODO: Sollevo un errore
                    return;
                }
            
                // Estraggo il payload
                const payload = this.decode(data.slice(3 + eventNameLength));
        
                // Ottengo gli handler collegati a quell'evento
                const specificHandlers = this.handlers[eventName] ?? [];
        
                // Dichiaro il flag e il callback per gestire la risposta, se richiesta
                // Dichiaro la variabile che conterrà il risultato dell'handler richiamato
                let result: any;

                for(const handler of specificHandlers) {
                    // Richiamo l'handler
                    const handlerResult = await handler.call(undefined, payload);

                    // Se non è presente un risultato
                    if(result === undefined)
                        // Valorizzo la variabile
                        result = handlerResult;
                }

                // Se la richiesta ha un id
                if(id !== 0) {
                    // Converto il payload in Uint8Array
                    const payloadArray = this.encode(result ?? null);  

                    // Dichiaro il frame e imposto prefisso e payload al suo interno
                    const frame = new Uint8Array(2 + payloadArray.length);     
                    frame[0] = 3; // Il primo byte indica il tipo di pacchetto, Risposta (3)
                    frame[1] = id; // Il secondo byte contiene l'id della richiesta
                    frame.set(payloadArray, 2); // Il resto del frame contiene la risposta (payload)

                    // Invio il frame di risposta
                    this.socket!.send(frame);
                }

                break;
            }

            case 3: { // Risposta ad un evento sollevato precedentemente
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
     * Richiamata prima di emettere un evento e convertire i dati in un Uint8Array come JSON 
     * @param data I dati da codificare in un buffer
     * @returns L'Uint8Array rappresentante i dati in JSON
     */
    private encode(data: any): Uint8Array {
        return new TextEncoder().encode(JSON.stringify(data));
    }

    /**
     * Funzione di supporto interna
     * Richiamata dopo aver ricevuto una richiesta o una risposta dal WebSocket
     * @param data L'Uint8Array da decodificare 
     * @returns Il dato originale, tratto dal contenuto in JSON del messaggio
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
    public on(type: string, handler: (data: any) => any): void
    public on(type: string, handler: (((event: Event) => void) | ((event: CloseEvent) => void)) | ((data: any) => any)): void {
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
    public off(type: string, handler?: (data: any) => any): void
    public off(type: string, handler?: (((event: Event) => void) | ((event: CloseEvent) => void)) | ((data: any) => any)): void {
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
    }
}