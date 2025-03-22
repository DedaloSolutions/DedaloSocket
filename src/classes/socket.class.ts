import { IncomingMessage } from 'http';
import internal from 'stream';
import crypto from 'crypto';

export default class Socket {
    private _status: 'handshake' | 'open' | 'closing' | 'closed' = 'handshake';
    
    private readonly pingInterval: number = 10 * 1000;  // Ogni quanto inviare un segnale di ping, in ms, dall'ultimo messaggio ricevuto
    private readonly pingTimeout: number = 9 * 1000;   // Quanto attendere per una risposta pong, in ms; Dev'essere minore del pingInterval
    private pingRequests: { [id: number]: () => void } = {};
    private pingId: number = 1;

    private requestId: number = 1;
    private pendingRequests: { [id: number]: (data: any) => void } = {};

    private handlers: {
        handshake?: Array<(data: any) => boolean>,
        error?: Array<(text: string) => void>,
        close?: Array<(data: { code: number, reason: string }) => void>,
        '*'?: Array<(type: string, data: any) => void>
    } & {
        [eventName: string]: Array<(data: any) => any>
    } = {};


    constructor(private socket: internal.Duplex) {
        // Aggiungo gli eventi al socket
        this.socket.on('data', (data) => this.receive(data));
        this.socket.on('error', (err) => this.raise('error', err));

        // Invio le informazioni di handshake
        this.send('binary', this.encode({ pingInterval: this.pingInterval }));

        // Avvio il ping per controllare la stabilità della connessione
        this.checkHeartbeat();
    }

    /**
     * Disconnette il websocket
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     * @param timeout Opzionale. Il tempo massimo, in ms, per attendere il pacchetto di chiusura di risposta.
     *                Se minore o uguale a 0, allora la connessione non attende il pacchetto di risposta e chiude immediatamente la connessione. 
     */
    public async disconnect(code: number = 1000, reason: string = '', timeout: number = 5000): Promise<void> {
        return new Promise(
            async (resolve, reject) => {
                // Se il websocket è già disconnesso
                if(this._status === 'closing' || this._status === 'closed')
                    return reject(new Error('The websocket is already disconnected'));

                // Creo il buffer contenente la ragione della chiusura
                const reasonBuffer = Buffer.from(reason, 'utf-8');

                // Costruisco il frame di chiusura
                const payload = Buffer.alloc(2 + reasonBuffer.length); // 2 Byte per il codice di chiusura + la lunghezza della ragione
                payload.writeUInt16BE(code, 0); // Inserisco il codice di chiusura
                reasonBuffer.copy(payload, 2); // Inserisco la ragione della chiusura

                // Calcolo la lunghezza del payload
                const payloadLength = payload.length;
                const lengthByte = payloadLength < 126 ? payloadLength : payloadLength < 65536 ? 126 : 127;
                
                // Costruisco l'header WebSocket
                const header = lengthByte === 126
                    ? Buffer.from([ 0x88, 126, (payloadLength >> 8) & 0xff, payloadLength & 0xff ])
                    : lengthByte === 127
                    ? Buffer.from([ 0x88, 127, 0, 0, 0, 0, 0, 0, (payloadLength >> 8) & 0xff, payloadLength & 0xff ])
                    : Buffer.from([ 0x88, payloadLength ]);

                // Unisco header e payload
                const frame = Buffer.concat([ header, payload ]);

                // Invio il frame
                this.socket.write(frame);

                // Aggiorno lo stato del socket
                this._status = 'closing';
        
                // Mi metto in ascolto per attendere il pacchetto di chiusura
                this.socket.once('data',
                    async (data) => {
                        // Controllo se è già scattato il timeout
                        if(this._status === 'closed')
                            return;

                        // Controllo se il dato ricevuto è un frame di chiusura (opcode 0x88)
                        if(data[0] === 0x88) {
                            // Chiudo la connessione
                            this.close(code, reason);

                            // Termino la promise
                            resolve();
                        } else {
                            // Altrimenti sollevo un'errore
                            reject(new Error('Failed to receive valid close frame from server.'));
                        }
                    }
                );

                // Se è presente un timeout
                if(timeout > 0) {
                    setTimeout(
                        () => {
                            // Chiudo la connessione
                            this.close(code, reason);

                            // Sollevo un'eccezione
                            reject(new Error('Timeout waiting for close frame acknowledgment.'));
                        },
                    timeout);
                } else {
                    // Altrimenti chiudo immediatamente la connessione
                    this.close(code, reason);

                    // Termino la promise
                    resolve();
                }
            }
        );
    }

    /**
     * Funzione di supporto interna.
     * Disconnette immediatamente il websocket, senza inviare alcun pacchetto di conferma.
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     */
    private async close(code: number = 1000, reason: string = ''): Promise<void> {
        // Se il socket è già chiuso
        if(this._status === 'closed')
            // Esco dalla funzione
            return;

        // Aggiorno lo stato
        this._status = 'closed';

        // Chiudo la connessione
        await new Promise<void>((resolve) => this.socket.end(() => resolve()));

        // Sollevo l'evento di chiusura
        this.raise('close', { code, reason });
    }


    /**
     * Ottiene lo stato attuale del websocket
     */
    get status() {
        return this._status;
    }

    /**
     * Funzione di supporto interna
     * Richiamata al termine dell'handshake o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il websocket sia ancora connesso.
     */
    private async checkHeartbeat(): Promise<boolean> {
        return new Promise<boolean>(
            (resolve, reject) => {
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
                        this.close();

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
                            this.checkHeartbeat();
                        },
                    this.pingInterval)
                }


                // Costruisco il frame da inviare
                const frame = Buffer.alloc(2);
                frame.writeUInt8(0, 0);
                frame.writeUInt8(id, 1);

                // Invio il frame
                this.send('binary', frame);
            }
        );
    }


    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo secondo il protocollo websocket
     * @param rawData I dati in arrivo dal websocket
     */
    private async receive(rawData: Buffer): Promise<void> {
        // Verifico che il socket sia aperto
        if(this._status === 'closed')
            // Ignoro il pacchetto
            return;


        // Il primo byte contiene il bit di FIN e l'opcode
        const firstByte = rawData[0];
        const fin = (firstByte & 0x80) !== 0; // Ottengo il bit di FIN (1 se è un frame finale)
        const opcode = firstByte & 0x0F; // Estraggo l'opcode (gli ultimi 4 bit)
    
        // Il secondo byte contiene il bit di MASK e la lunghezza del payload
        const secondByte = rawData[1];
        const masked = (secondByte & 0x80) !== 0; // Ottengo il bit di MASK (1 se il payload è mascherato)
        let payloadLength = secondByte & 0x7F; // Estraggo la lunghezza del payload (ultimi 7 bit)
    
        let offset = 2;
    
        // Determino la lunghezza effettiva del payload
        if (payloadLength === 126) {
            payloadLength = rawData.readUInt16BE(offset);
            offset += 2;
        } else if (payloadLength === 127) {
            payloadLength = Number(rawData.readBigUInt64BE(offset)); // Uso BigInt per evitare shifting
            offset += 8;
        }
    
        // Estraggo la maschera se presente
        const maskKey = masked ? rawData.subarray(offset, offset + 4) : Buffer.alloc(0);
        if(masked)
            offset += 4;
    
        // Estraggo il payload
        let data = rawData.subarray(offset, offset + payloadLength);
    
        // Se la maschera è presente, la applico al payload
        if(masked) {
            const unmaskedPayload = Buffer.alloc(data.length);

            for(let i=0; i<data.length; i++)
                unmaskedPayload[i] = data[i] ^ maskKey[i % 4];

            data = unmaskedPayload;
        }

        // Gestione dei frame in base all'opcode
        switch (opcode) {
            case 0x1: // Text
                // Non sono previsti messaggi di tipo testuale: loggo un'errore
                this.raise('error', new Error('Received non-standard text message: ' + data.toString('utf-8')))
                break;

            case 0x2: { // Binary
                // Se sto aspettando l'handshake
                if(this._status === 'handshake') {
                    // Decodivido il payload
                    const handshakeData = this.decode(data);

                    // Sollevo l'evento
                    this.raise('handshake', handshakeData);

                    // Aggiorno lo stato
                    this._status = 'open';

                    // Esco dalla funzione
                    return;
                }


                // Estrapolo il primo byte
                const firstByte = data.readUInt8(0);

                // Estrapolo il tipo di messaggio
                switch(firstByte) {
                    case 0: { // Ping
                        // Ottengo il payload associato al ping
                        const payload = data.subarray(1);

                        // Costruisco un frame di risposta
                        const frame = Buffer.alloc(1 + payload.length);
                        frame.writeUInt8(1, 0); // Il primo byte indica il tipo di pacchetto; 1 per un Pong
                        payload.copy(frame, 1); // Il resto del frame contiene il payload inviato con il ping

                        // Invio il payload
                        this.send('binary', frame);
                        break;
                    }

                    case 1: { // Pong
                        // Estrapolo l'id corrispondente al ping
                        const id = data.readUInt8(1);

                        // Cerco il callback per terminare la richiesta di ping con successo
                        const resolve = this.pingRequests[id];

                        // Se non ho trovato la richiesta corrispondente
                        if(resolve == undefined) {
                            // Sollevo un'errore
                            this.raise('error', new Error('Received a pong, but it doesn\'t match any ping'));

                            // Esco dallo switch
                            break;
                        }

                        // Richiamo la funzione di risoluzione del ping
                        resolve();
                        break;
                    }

                    case 2: { // Richiesta
                        // Estrapolo l'id del messaggio, se è presente
                        const id = data.readUInt8(1);
                    

                        // Estraggo la lunghezza del nome dell'evento
                        const eventNameLength = data.readUInt8(2);
                
                        // Estraggo il nome dell'evento
                        const eventName = data.subarray(3, 3 + eventNameLength).toString('utf-8');
                
                        
                        // Mi assicuro che non sia un evento gestito dalla classe
                        if(['handshake', 'open', 'error', 'close', '*'].includes(eventName)) {
                            // Sollevo un'errore
                            this.raise('error', new Error(`Received emit from client for a reserved event: ${eventName}`));
                            
                            // Esco dallo switch
                            break;
                        }
                    

                        // Estraggo il payload
                        const payloadBuffer = data.subarray(3 + eventNameLength);
                        const payload = this.decode(payloadBuffer);
                
                        // Ottengo gli handler collegati a quell'evento
                        const specificHandlers = this.handlers[eventName] ?? [];
                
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


                        // Se l'id è diverso da 0, ovvero è necessaria la risposta
                        if(id !== 0) {
                            // Se non è presente una risposta
                            if(result === undefined)
                                // Sollevo un'errore
                                this.raise('error', new Error(`No handler returns a value for event ${eventName}, that requires a response.`));

                            
                            // Converto il valore restituito dall'handler in un Buffer
                            const resultBuffer = this.encode(result ?? null);

                            // Costruisco il frame da inviare
                            const frame = Buffer.alloc(2 + resultBuffer.length);
                            frame.writeUInt8(3, 0); // Il quinto byte indica il tipo di messaggio; 3 indica una Risposta
                            frame.writeUInt8(id, 1); // Il sesto byte contiene l'id della risposta
                            resultBuffer.copy(frame, 2); // Il resto del frame è la risposta

                            // Invio il frame
                            await this.send('binary', frame);
                        }
                

                        // Ottengo gli handler generici
                        const genericHandlers = this.handlers['*'] ?? [];
                
                        for(const handler of genericHandlers)
                            handler.call(undefined, eventName, data);
                
                        break;
                    }

                    case 3: { // Risposta
                        // Estrapolo l'id della richiesta
                        const id = data.readUInt8(1);

                        // Estrapolo la funzione di risoluzione della richiesta in sospeso
                        const resolve = this.pendingRequests[id];
                                    
                        if(resolve == undefined) {
                            // Sollevo un errore
                            this.raise('error', new Error(`Received a response for id ${id} but to pending request was found`));

                            // Esco dallo switch
                            break;
                        }

                        // Estrapolo il payload
                        const payload = this.decode(data.subarray(2));

                        // Richiamo la funzione
                        resolve(payload);
                        break;
                    }
                }

                break;
            }
    
            case 0x9: {
                // La richiesta è di tipo 'Ping', rispondo con un 'Pong' con lo stesso payload
                this.send('pong', data);
                break;
            }

            case 0xA: {
                
                break;
            }

            case 0x8: {
                // La richiesta è di tipo 'Close': se sto già procedendo alla chiusura
                if(this._status === 'closing')
                    // Ignoro il pacchetto
                    return;

                // Estraggo il codice di chiusura e il payload associato
                let closeCode = 1000;
                let closeReason = '';

                // Se sono presenti, valorizzo closeCode e closeReason
                if(data.length >= 2) {
                    closeCode = data.readUInt16BE(0);
                    closeReason = data.slice(2).toString('utf-8');
                }

                // Invio un pacchetto di chiusura con le stesse informazioni e termino la connessione TCP
                this.disconnect(closeCode, closeReason, 0);
                break;
            }
            
            default:
                this.raise('error', new Error(`Received message with unsupported opcode: ${opcode}`));
        }

        // Se sono disponibili ulteriori dati nel buffer in arrivo
        if(rawData.length > offset + payloadLength)
            // Richiamo la funzione in modo ricorsivo, ignorando il buffer che verrà gestito in questa chiamata
            this.receive(rawData.subarray(offset + payloadLength));
    }

    /**
     * Funzione di supporto interna
     * @param type Il tipo di pacchetto da inviare; Determina l'opcode
     * @param data Il payload
     */
    private async send(type: 'text', data: string): Promise<void>;
    private async send(type: 'binary', data: Buffer): Promise<void>;
    private async send(type: 'ping' | 'pong', data: Buffer): Promise<void>;
    private async send(type: 'text' | 'binary' | 'ping' | 'pong', data?: string | Buffer): Promise<void> {
        // Dichiaro le variabili di supporto per il payload e l'opcode per il tipo di messaggio
        let payload: Buffer;
        let opcode: number;

        // Inizializzo il payload e l'opcode
        switch(type) {
            case 'text':
                payload = Buffer.from(data as string, 'utf-8');
                opcode = 0x1;
                break;
                
            case 'binary':
                payload = data as Buffer;
                opcode = 0x2;
                break;

            case 'ping':
                payload = data as Buffer;
                opcode = 0x9;
                break;

            case 'pong':
                payload = data as Buffer;
                opcode = 0xA;
                break;
        }

    
        // Calcolo la lunghezza del payload
        const payloadLength: number[] = [];
    
        // A seconda della lunghezza del payload, inserisco l'opportuno header
        if(payload.length < 126) {
            payloadLength.push(payload.length); // Mask bit set + payload length
        } else if(payload.length < 65536) {
            payloadLength.push(126, (payload.length >> 8) & 0xff, payload.length & 0xff);
        } else {
            payloadLength.push(127);

            for(let i=7; i>=0; i--)
                payloadLength.push((payload.length >> (i * 8)) & 0xff);
        }
    

        // Unisco tutte le informazioni per creare il frame da inviare
        const frame = Buffer.concat([
            Buffer.from([
                0x80 | opcode,      // BIT di FIN, indica che questo non è l'ultimo messaggio + OPCODE, indica il tipo del messaggio (text, binary, ping, pong)
                ...payloadLength    // La lunghezza del payload
            ]),
            payload                 // Il payload
        ]);

        // Scrivo il frame sul socket
        return new Promise<void>(
            async (resolve, reject) => {
                // Scrivo il buffer, verificando se il buffer è troppo grosso e il socket sta "drain-ando"
                const isDraining = this.socket.write(frame, undefined,
                    (err) => {
                        // Se nessun errore è presente
                        if(err == undefined)
                            return;

                        // Sollevo un'errore nella promise
                        reject(err);
                    }
                );

                // Se il buffer sta ancora scrivendo
                if(!isDraining)
                    // Attendo che il drain sia finito
                    await new Promise(resolve => this.socket.once('drain', resolve));

                // Termino la promise
                resolve();
            }
        );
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
     * Solleva un'evento e invia la richiesta al client
     * @param eventName Il nome dell'evento
     * @param payload Il payload da mandare con l'evento; Sarà il primo parametro della funzione richiamata dal server
     * @param callback La funzione di callback; se presente, richiede una risposta al server e richiama il callback con la risposta come parametro
     * @param requestTimeout Opzionale, il tempo in ms dopo il quale considerare la richiesta in timeout
     */
    public async emit(eventName: string, payload: any, callback?: (response: any) => void, requestTimeout: number = 5 * 1000): Promise<void> {
        // Mi assicuro che il websocket sia connesso
        if(this.socket == undefined || this.status !== 'open')
            throw new Error('The websocket is not connected');
    
        // Mi assicuro che non sia un evento gestito dalla classe
        if(['handshake', 'open', 'error', 'close', '*'].includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');
    
        // Estrapolo il nome dell'evento e lo valido
        const eventNameBytes = Buffer.from(eventName, 'utf-8');
    
        if(eventNameBytes.length > 255)
            throw new Error('Event name too long (max 255 bytes)');
    

        // Ottengo un id univoco
        const id = (callback == undefined) ? 0 : this.requestId;
    
        if(callback != undefined) {
            // Incremento il requestId fino a 255, evitando lo zero
            this.requestId = ((this.requestId + 1) % 256) || 1
        
            // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
            const timeout = setTimeout(
                () => {
                    // Elimino la richiesta in sospeso
                    delete this.pendingRequests[id];

                    // Richiamo il callback con un'errore
                    callback.call(undefined, new Error('Timeout'));
                },
            requestTimeout);

            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests[id] = (response: any) => {
                // Elimino il timeout
                clearTimeout(timeout);

                // Richiamo il callback con la risposta
                callback.call(undefined, response);
            };
        }
            
        // Encode il payload
        const payloadBytes = this.encode(payload);
    
        
        // Costruisco il frame
        const frame = Buffer.alloc(3 + eventNameBytes.length + payloadBytes.length);
        frame.writeUInt8(2, 0); // Il tipo di pacchetto, 2 per una richiesta (1 byte)
        frame.writeUInt8(id, 1); // L'id della richiesta (1 byte)
        frame.writeUInt8(eventNameBytes.length, 2); // La lunghezza del nome dell'evento (1 byte)
        eventNameBytes.copy(frame, 3); // Il nome dell'evento
        payloadBytes.copy(frame, 3 + eventNameBytes.length); // Il payload
        
        // Invio il frame
        return this.send('binary', frame);
    }

    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'handshake', handler: (data: any) => void): void;
    public on(type: 'error', handler: (error: Error) => void): void;
    public on(type: 'close', handler: (data: { code: number, reason: string }) => void): void;
    public on(type: '*', handler: (type: string, data: any) => void): void;
    public on(type: string, handler: (data: any) => any): void;
    public on(type: string, handler: ((data: any) => void) | ((error: Error) => void) | ((data: { code: number, reason: string }) => void) | ((type: string, data: any) => void) | ((data: any) => any)): void {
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
    public off(type: 'handshake', handler?: (data: any) => void): void;
    public off(type: 'error', handler?: (error: Error) => void): void;
    public off(type: 'close', handler?: (data: { code: number, reason: string }) => void): void;
    public off(type: '*', handler?: (type: string, data: any) => any): void;
    public off(type: string, handler?: (data: any) => any): void;
    public off(type: string, handler?: ((data: any) => void) | ((error: Error) => void) | ((data: { code: number, reason: string }) => void) | ((type: string, data: any) => any) | ((data: any) => any)): void {
        // Se non è presente un handler da eliminare
        if(handler == undefined) {
            // Rimuovo tutti gli handler del tipo specificato
            this.handlers[type] = [];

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
    private raise(type: 'handshake', data: any): void;
    private raise(type: 'error', data: Error): void;
    private raise(type: 'close', data: { code: number, reason: string }): void;
    private raise(type: 'handshake' | 'error' | 'close', data: Error | { code: number, reason: string } | any): void {
        // Estrapolo gli handlers del tipo specificato
        const specificHandlers = (this.handlers[type] ?? []);

        // Per ogni handler, lo richiamo con il testo specificato
        for(const handler of specificHandlers)
            // Richiamo l'handler
            handler(data as any);

        
        // Estrapolo gli handlers generici
        const genericHandlers = (this.handlers['*'] ?? []);

        for(const handler of genericHandlers)
            handler(type, data as any);
    }


    /**
     * Crea un'istanza di websocket a partire da una richiesta di upgrade
     * @param req La richiesta HTTP dal server HTTP
     * @param socket Il socket al quale la richiesta arriva
     * @returns L'istanza di websocket o null, se la richiesta non è valida
     */
    public static fromUpgradeRequest(req: IncomingMessage, socket: internal.Duplex): Socket | null {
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
        return new Socket(socket);
    }
}