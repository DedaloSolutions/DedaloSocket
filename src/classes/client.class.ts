import internal from 'stream';
import crypto from 'crypto';
import net from 'net';
import tls from 'tls';

export default class Client {
    private socket: internal.Duplex;
    private _status: 'connecting' | 'open' | 'closing' | 'closed' = 'closed';

    private heartbeatInterval: number = (5 * 1000) + 500;  // L'intervallo nel quale il server manda un ping + l'intervallo di trasporto dal client al server
    private heartbeatTimeout?: NodeJS.Timeout;

    private requestId: number = 1;
    private pendingRequests: { [id: number]: (data: any) => void } = {};

    private partialBuffer?: { expectedLength: number, buffer: Buffer };
    public handshakeData: { [key: string]: any } = {};

    private handlers: {
        error?: Array<(text: string) => void>,
        close?: Array<(data: { code: number, reason: string }) => void>,
        '*'?: Array<(type: string, data: any) => void>
    } & {
        [eventName: string]: Array<(data: any) => any>
    } = {};


    /**
     * 
     * @param url 
     */
    public async connect(url: string): Promise<void> {
        return new Promise<void>(
            (resolve, reject) => {
                const isSecure = url.startsWith('wss://');
                const urlWithoutProtocol = url.replace(/^wss?:\/\//, '');
                const [hostWithPort, ...pathParts] = urlWithoutProtocol.split('/');
                const [hostname, portString] = hostWithPort.split(':');
                const port = portString ? Number.parseInt(portString) : isSecure ? 443 : 80;
                const path = '/' + pathParts.join('/');

                // Aggiorno lo stato
                this._status = 'connecting';

                // Creo la connessione
                const connection = isSecure ? tls.connect(port, hostname) : net.createConnection(port, hostname);


                // Creo una chiave esadecimale di 16 bytes
                const key = crypto.randomBytes(16).toString('base64');

                // Invio l'handshake secondo i protocollo HTTP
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
                connection.once('data',
                    (data: Buffer) => {
                        // Converto la risposta in stringa
                        const responseHeaders = data.toString().split('\r\n');

                        // Se la risposta inizia con l'header corretto
                        if(responseHeaders[0] === 'HTTP/1.1 101 Switching Protocols') {
                            // TODO: Verificare che la chiave restituita coincida con la chiave generata


                            // Inizializzo il socket
                            this.socket = connection;

                            // Aggiungo gli eventi al socket
                            this.socket.on('data', (data) => this.rawHandle(data));
                            this.socket.on('error', (err) => this.raise('error', err));

                            // Aggiorno lo stato
                            this._status = 'open';

                            // Termino la promise
                            resolve();
                        } else {
                            // Sollevo l'evento
                            const exception = new Error('WebSocket handshake failed');
                            this.raise('error', exception);

                            // Sollevo l'errore nella promise
                            reject(exception);

                            // Aggiorno lo stato
                            this._status = 'closed';

                            // Distruggo la connessione
                            connection.end();
                        }
                    }
                );
            }
        )
    }

    /**
     * Disconnette il websocket
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     * @param timeout Opzionale. Il tempo massimo, in ms, per attendere il pacchetto di chiusura di risposta.
     */
    public async disconnect(code: number = 1000, reason: string = '', timeout: number | null = 5000): Promise<void> {
        return new Promise(
            (resolve, reject) => {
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
        
                // Se non è specificato un timeout 
                if(timeout === null) {
                    // Chiudo la connessione
                    this.socket.end();

                    if(this.status !== 'closed') {
                        // Sollevo l'evento di chiusura
                        this.raise('close', { code, reason });

                        // Aggiorno lo stato
                        this._status = 'closed';
                    }

                    // Termino la promise
                    resolve();
                } else {
                    // Altrimenti attendo una risposta per conferma della chiusura (opcode 0x8)
                    let wait: boolean = true;

                    this.socket.once('data',
                        (data) => {
                            // Controllo se è già scattato il timeout
                            if(!wait)
                                return;

                            // Controllo se il dato ricevuto è un frame di chiusura (opcode 0x88)
                            if(data[0] === 0x88) {
                                // TODO: Ottengo codice di chiusura e ragione e li confronto


                                // Aggiorno lo stato
                                this._status = 'closed';

                                // Chiudo la connessione
                                this.socket.end();

                                // Sollevo l'evento di chiusura
                                this.raise('close', { code, reason });

                                // Termino la promise
                                resolve();
                            } else {
                                // Altrimenti sollevo un'errore
                                reject(new Error('Failed to receive valid close frame from server.'));
                            }
                        }
                    );
            
                    // Imposto il timeout
                    setTimeout(
                        () => {
                            // Aggiorno il flag per evitare di disconnettersi dopo il timeout
                            wait = false;

                            // Sollevo un'eccezione
                            reject(new Error('Timeout waiting for close frame acknowledgment.'));

                            // Chiudo il socket
                            this.socket.end();
                        },
                    timeout);
                }
            }
        );
    }


    /**
     * Ottiene lo stato attuale del websocket
     */
    get status(): 'connecting' | 'open' | 'closing' | 'closed' {
        return this._status;
    }


    /**
     * Funzione di supporto interna
     * @param type Il tipo di pacchetto da inviare; Determina l'opcode
     * @param data Il payload
     */
    private async send(type: 'text', data: string): Promise<void>;
    private async send(type: 'binary', data: Uint8Array): Promise<void>;
    private async send(type: 'ping' | 'pong', data: Uint8Array): Promise<void>;
    private async send(type: 'text' | 'binary' | 'ping' | 'pong', data?: string | Uint8Array): Promise<void> {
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
        let payloadLength: Buffer;

        if(payload.length <= 125) {
            payloadLength = Buffer.from([0x80 | payload.length]);
        } else if(payload.length <= 65535) {
            payloadLength = Buffer.concat([
                Buffer.from([0x80 | 126]),
                Buffer.alloc(2)
            ]);

            payloadLength.writeUInt16BE(payload.length, 1);
        } else {
            payloadLength = Buffer.concat([
                Buffer.from([0x80 | 127]),
                Buffer.alloc(8)
            ]);

            payloadLength.writeBigUInt64BE(BigInt(payload.length), 1);
        }

        // Applico una maschera al payload
        const mask = crypto.randomBytes(4);
        const maskedPayload = Buffer.alloc(payload.length);

        for (let i = 0; i < payload.length; i++)
            maskedPayload[i] = payload[i] ^ mask[i % 4];


        // Unisco tutte le informazioni per creare il frame da inviare
        const frame = Buffer.concat([
            Buffer.from([ 0x80 | opcode ]),      // BIT di FIN, indica che questo non è l'ultimo messaggio + OPCODE, indica il tipo del messaggio (text, binary, ping, pong)
            payloadLength,                       // La lunghezza del payload
            mask,                                // La maschera applicata al payload
            maskedPayload                        // Il payload mascherato
        ]);

        // Scrivo il frame sul socket
        return new Promise<void>(
            (resolve, reject) => {
                this.socket.write(frame, undefined,
                    (err) => {
                        if(err != undefined)
                            return reject(err);

                        resolve();
                    }
                );
            }
        );
    }

    /**
     * Solleva un'evento e invia la richiesta al client
     * @param eventName Il nome dell'evento
     * @param payload Il payload da mandare con l'evento; Sarà il primo parametro della funzione richiamata dal server
     * @param callback La funzione di callback; se presente, richiede una risposta al server e richiama il callback con la risposta come parametro
     * @param requestTimeout Opzionale, il tempo in ms dopo il quale considerare la richiesta in timeout
     */
    public async emit(eventName: string, payload: any, callback?: (response: any) => void, requestTimeout: number = 5 * 1000): Promise<any> {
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
        const id = this.requestId;
    
        // Incremento il requestId fino a 255
        this.requestId = (this.requestId + 1) % 256;
    

        // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
        const timeout = setTimeout(
            () => {
                // Elimino la richiesta in sospeso
                delete this.pendingRequests[id];

                // Richiamo il callback con un'errore
                const exception = new Error('Timeout');
                callback?.call(undefined, exception);
            },
        requestTimeout);

        // Inserisco la richiesta in sospeso con la funzione di callback
        this.pendingRequests[id] = (response: any) => {
            // Elimino il timeout
            clearTimeout(timeout);

            // Richiamo il callback con la risposta
            callback?.call(undefined, response);
        };
        
    
        // Trasformo il payload in Buffer
        const payloadBytes = this.encode(payload);
        
        // Costruisco il frame
        const frame = Buffer.alloc(7 + eventNameBytes.length + payloadBytes.length);
        frame.writeUInt32BE(3 + eventNameBytes.length + payloadBytes.length, 0);  // La lunghezza del payload
        frame.writeUInt8(2, 4); // Il tipo di pacchetto, 2 per una richiesta (1 byte)
        frame.writeUInt8(id, 5); // L'id della richiesta (1 byte)
        frame.writeUInt8(eventNameBytes.length, 6); // La lunghezza del nome dell'evento (1 byte)
        eventNameBytes.copy(frame, 7); // Il nome dell'evento
        payloadBytes.copy(frame, 7 + eventNameBytes.length); // Il payload
        
        // Invio il frame
        await this.send('binary', frame);
    }


    /**
     * Funzione di supporto interna
     * Decodifica i dati in arrivo secondo il protocollo websocket
     * @param rawData I dati in arrivo dal websocket
     */
    private rawHandle(payload: Buffer): void {
        // Il primo byte contiene il bit di FIN e l'opcode
        const firstByte = payload[0];
        const fin = (firstByte & 0x80) !== 0; // Ottengo il bit di FIN (1 se è un frame finale)
        const opcode = firstByte & 0x0F; // Estraggo l'opcode (gli ultimi 4 bit)
    
        // Il secondo byte contiene il bit di MASK e la lunghezza del payload
        const secondByte = payload[1];
        const masked = (secondByte & 0x80) !== 0; // Ottengo il bit di MASK (1 se il payload è mascherato)
        let payloadLength = secondByte & 0x7F; // Estraggo la lunghezza del payload (ultimi 7 bit)
    
        let offset = 2;
    
        // Determino la lunghezza effettiva del payload
        if (payloadLength === 126) {
            payloadLength = payload.readUInt16BE(offset);
            offset += 2;
        } else if (payloadLength === 127) {
            payloadLength = Number(payload.readBigUInt64BE(offset)); // Uso BigInt per evitare shifting
            offset += 8;
        }
    
        // Estraggo la maschera se presente
        const maskKey = masked ? payload.slice(offset, offset + 4) : Buffer.alloc(0);
        if(masked)
            offset += 4;
    
        // Estraggo il payload
        let data = payload.slice(offset, offset + payloadLength);
    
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
                let offset = 0;

                // Se c'è un buffer parziale
                if(this.partialBuffer != undefined) {
                    // Estrapolo lunghezza attesa e la lunghezza effettiva (dalla somma del vecchio e nuovo buffer)
                    const expectedLength = this.partialBuffer.expectedLength;
                    const actualLength = data.length + this.partialBuffer.buffer.length;
            
                    // Se la grandezza corrisponde
                    if(expectedLength === actualLength) {
                        // Unisco il vecchio e il nuovo buffer
                        const payload = Buffer.concat([ this.partialBuffer.buffer, data ]);

                        // Rimuovo il buffer parziale
                        delete this.partialBuffer;

                        // Gestisco il payload
                        this.handle(payload);

                        // Esco dalla funzione
                        return;
                    } else if (expectedLength > actualLength) {
                        // Se la nuova lunghezza non soddisfa la lunghezza attesa, aggiorno il buffer in sospeso
                        this.partialBuffer.buffer = Buffer.concat([ this.partialBuffer.buffer, data ]);

                        // Esco dalla funzione
                        return;
                    } else {
                        // Se sono presenti più dati rispetto alla lunghezza attesa
                        // Ottengo la lunghezza in eccesso
                        const missingLength = expectedLength - this.partialBuffer.buffer.length;

                        // Imposto l'offset a partire dai dati in eccesso
                        offset = missingLength;


                        // Costuisco il payload completo
                        const payload = Buffer.concat([ this.partialBuffer.buffer, data.subarray(0, missingLength) ]);

                        // Elimino il buffer temporaneo
                        delete this.partialBuffer;

                        // Gestisco il payload
                        this.handle(payload);
                    }
                }
            
                // Processo i dati rimanenti, assicurandomi che ci siano almeno i 4 byte di lunghezza
                while(offset + 4 <= data.length) {
                    // Leggo la lunghezza attesa
                    const expectedLength = data.readUInt32BE(offset);
                    offset += 4;
            
                    // Se non sono disponibili abbastanza dati
                    if(offset + expectedLength > data.length) {
                        // Significa che è un messaggio incompleto, salvo il buffer
                        this.partialBuffer = {
                            expectedLength,
                            buffer: data.subarray(offset)
                        };

                        // Esco dal ciclo
                        break;
                    }
            
                    // Altrimenti estrapolo il payload
                    const payload = data.subarray(offset, offset + expectedLength);

                    // Gestitisco il payload
                    this.handle(payload);

                    // Aggiorno l'offset di lettura
                    offset += expectedLength;
                }

                break;
            }

            case 0x9: 
                // La richiesta è di tipo 'Ping', rispondo con un 'Pong' con lo stesso payload
                this.send('pong', data);
                break;
    
            case 0xA:
                
                break;
    
            case 0x8:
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
                    closeReason = data.subarray(2).toString('utf-8');
                }

                // Invio un pacchetto di chiusura con le stesse informazioni e termino la connessione TCP
                this.disconnect(closeCode, closeReason, null);
                break;
    
            default:
                this.raise('error', new Error(`Received message with unsupported opcode: ${opcode}`));
        }
    }

    /**
     * Funzione di supporto interna
     * Decodifica i dati secondo il procollo proprietario
     * @param data Il payload estrapolato dai dati in arrivo dal websocket
     */
    private handle(data: Buffer): void {
        // Estrapolo il primo byte
        const firstByte = data.readUInt8(0);

        // Estrapolo il tipo di messaggio
        switch(firstByte) {
            case 0: { // Ping
                // Ottengo il payload associato al ping
                const payload = data.subarray(1);

                // Costruisco un frame di risposta
                const frame = Buffer.alloc(5 + data.length);
                frame.writeUInt32BE(payload.length + 1, 0); // I primi 4 byte indicano la lunghezza nel payload
                frame.writeUInt8(1, 4); // Il quinto byte indica il tipo di pacchetto; 4 per un Pong
                payload.copy(frame, 5); // Il resto del frame contiene il payload inviato con il ping

                // Invio il payload
                this.send('binary', frame);

                break;
            }

            case 1: { // Pong
                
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
                    
                    // Esco dalla funzione
                    return;
                }
            

                // Estraggo il payload
                const payload = this.decode(data.subarray(3 + eventNameLength));
        
                // Ottengo gli handler collegati a quell'evento
                const specificHandlers = this.handlers[eventName] ?? [];
        
                // Dichiaro la variabile che conterrà il risultato dell'handler richiamato
                let result: any;

                for(const handler of specificHandlers) {
                    // Richiamo l'handler
                    const handlerResult = handler.call(undefined, payload);

                    // Se non è presente un risultato
                    if(result === undefined)
                        // Valorizzo la variabile
                        result = handlerResult;
                }


                // Converto il valore restituito dall'handler in un Buffer
                const resultBuffer = this.encode(result ?? null);

                // Costruisco il frame da inviare
                const frame = Buffer.alloc(6 + resultBuffer.length);
                frame.writeUInt32BE(2 + resultBuffer.length, 0); // I primi 4 byte indicano la lunghezza del buffer
                frame.writeUInt8(4, 4); // Il quinto byte indica il tipo di messaggio; 4 indica una Risposta
                frame.writeUInt8(id, 5); // Il sesto byte contiene l'id della risposta
                resultBuffer.copy(frame, 6); // Il resto del frame è la risposta

                // Invio il frame
                this.send('binary', frame);

        
                // Ottengo gli handler generici
                const genericHandlers = this.handlers['*'] ?? [];
        
                for(const handler of genericHandlers)
                    handler.call(undefined, eventName, data);
        
                break;
            }

            case 4: { // Risposta
                // Estrapolo l'id della richiesta
                const id = data.readUInt8(1);

                // Estrapolo la funzione di risoluzione della richiesta in sospeso
                const resolve = this.pendingRequests[id];
                            
                if(resolve == undefined) {
                    // TODO: Sollevo un errore
                    return;
                }

                // Estrapolo il payload
                const payload = this.decode(data.subarray(2));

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
     * Funzione di supporto interna
     * Richiamata al termine dell'handshake o all'arrivo di ping o messaggi.
     * Verifica che i ping del server arrivino e che, quindi, il websocket sia ancora connesso.
     */
    private async checkHeartbeat(): Promise<boolean> {
        return new Promise<boolean>(
            (resolve, reject) => {
                // Se il socket non è connesso
                if(this._status !== 'open')
                    return;

            }
        );
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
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
}