import { Duplex } from 'stream';
import { Frame, OPCODE, encodeFrame } from './frame';
import FrameReader from './frame-reader.class';
import { MAX_ID, MESSAGE, RESERVED_EVENTS, decodeData, decodeRequest, decodeResponse, encodeData, encodeFailure, encodeRequest, encodeResponse } from './message';
import ProtocolError from './protocol-error';
import toError from './to-error';

// Dimensione massima di un messaggio ricevuto, in byte, se non specificata
export const DEFAULT_MAX_PAYLOAD = 1024 * 1024;

// Tempo concesso all'altro lato per terminare la connessione TCP dopo la chiusura, in ms
const TCP_CLOSE_TIMEOUT = 1000;

export type Status = 'connecting' | 'handshake' | 'open' | 'closing' | 'closed';

/**
 * Classe interna, base di Socket (lato server) e Client (lato client).
 * Contiene tutto ciò che non dipende dal lato della connessione: lettura e scrittura dei frame, eventi, richieste e chiusura.
 */
export default abstract class Connection {
    protected _status: Status = 'closed';
    protected socket?: Duplex;
    protected maxPayload: number = DEFAULT_MAX_PAYLOAD;
    private reader?: FrameReader;

    private requestId: number = 1;
    private pendingRequests: Map<number, (data: any) => void> = new Map();

    // Una Map, a differenza di un oggetto, non contiene proprietà ereditate come "constructor"
    private handlers: Map<string, Array<(data: any) => any>> = new Map();


    /**
     * @param masked Indica se mascherare i frame inviati, come richiesto ai client
     */
    constructor(private readonly masked: boolean) {}

    /**
     * Funzione di supporto interna
     * Richiamata all'arrivo del primo messaggio, che contiene i dati di handshake
     * @param data I dati ricevuti
     */
    protected abstract receiveHandshake(data: any): void;

    /**
     * Funzione di supporto interna
     * Richiamata all'arrivo di un messaggio di ping
     * @param payload Il contenuto del ping, da restituire nel pong
     */
    protected receivePing(payload: Buffer): void {
        this.post(Buffer.concat([Buffer.from([MESSAGE.PONG]), payload]));
    }

    /**
     * Funzione di supporto interna
     * Richiamata all'arrivo di un messaggio di pong
     * @param _payload Il contenuto del ping al quale il pong risponde
     */
    protected receivePong(_payload: Buffer): void {}


    /**
     * Disconnette il websocket
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     * @param timeout Opzionale. Il tempo massimo, in ms, per attendere il pacchetto di chiusura di risposta.
     *                Se minore o uguale a 0, allora la connessione non attende il pacchetto di risposta e chiude immediatamente la connessione.
     */
    public async disconnect(code: number = 1000, reason: string = '', timeout: number = 5000): Promise<void> {
        return this.shutdown(code, reason, timeout);
    }

    /**
     * Funzione di supporto interna
     * Chiude la connessione; A differenza di disconnect può essere richiamata anche dalla libreria, senza che l'utente l'abbia richiesto
     * @param code Il codice di stato con il quale chiudere la connessione
     * @param reason La ragione per il quale la connessione è stata chiusa
     * @param timeout Il tempo massimo, in ms, per attendere il pacchetto di chiusura di risposta, o 0 per non attenderlo
     */
    protected shutdown(code: number, reason: string, timeout: number): Promise<void> {
        return new Promise(
            (resolve, reject) => {
                // Se il websocket è già disconnesso
                if(this.socket == undefined || this._status === 'closing' || this._status === 'closed')
                    return reject(new Error('The websocket is already disconnected'));

                // Costruisco il frame di chiusura: 2 byte per il codice, seguiti dalla ragione
                const reasonBuffer = Buffer.from(reason, 'utf-8');
                const payload = Buffer.alloc(2 + reasonBuffer.length);
                payload.writeUInt16BE(code, 0);
                reasonBuffer.copy(payload, 2);

                // Invio il frame
                this.socket.write(encodeFrame(OPCODE.CLOSE, payload, this.masked));

                // Aggiorno lo stato del socket
                this._status = 'closing';

                // Mi metto in ascolto per attendere il pacchetto di chiusura
                this.socket.once('data',
                    (data) => {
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
    protected close(code: number = 1000, reason: string = ''): void {
        const socket = this.socket;

        // Se il socket è già chiuso
        if(socket == undefined || this._status === 'closed')
            // Esco dalla funzione
            return;

        // Aggiorno lo stato
        this._status = 'closed';

        // Gli eventi che il socket solleverà da ora in poi non devono riguardare un'eventuale nuova connessione
        this.socket = undefined;

        // Chiudo la connessione dopo l'invio dei dati in sospeso; Se l'altro lato non collabora, la interrompo
        const timeout = setTimeout(() => socket.destroy(), TCP_CLOSE_TIMEOUT);
        socket.once('close', () => clearTimeout(timeout));
        socket.end();

        if(socket.destroyed)
            clearTimeout(timeout);

        // Sollevo l'evento di chiusura
        this.raise('close', { code, reason });
    }

    /**
     * Funzione di supporto interna
     * Associa un socket TCP, sul quale l'handshake HTTP è già avvenuto, e si mette in ascolto dei suoi eventi
     * @param socket Il socket TCP
     */
    protected attach(socket: Duplex): void {
        this.socket = socket;
        this.reader = new FrameReader(this.maxPayload);
        this._status = 'handshake';

        // Dopo una riconnessione gli eventi del vecchio socket non riguardano più questa istanza
        const isCurrent = () => this.socket === socket && this._status !== 'closed';

        socket.on('data', (data) => { if(isCurrent()) this.receive(data); });
        socket.on('error', (error) => { if(isCurrent()) this.raise('error', error); });

        // La connessione TCP è terminata senza un frame di chiusura; Secondo la RFC 6455 questo caso è indicato dal codice 1006
        socket.on('end', () => { if(isCurrent()) this.close(1006, ''); });
        socket.on('close', () => { if(isCurrent()) this.close(1006, ''); });
    }

    /**
     * Funzione di supporto interna
     * Ricompone i frame a partire dai dati in arrivo e li gestisce
     * @param data I dati in arrivo dal socket TCP
     */
    protected receive(data: Buffer): void {
        this.reader!.push(data);
        this.receiveFrames();
    }

    /**
     * Funzione di supporto interna
     * Gestisce tutti i frame disponibili; Un errore in uno di essi non impedisce la lettura dei successivi.
     * La lettura è sincrona e non attende gli handler, altrimenti uno lento bloccherebbe i messaggi successivi
     */
    private receiveFrames(): void {
        // Dopo la chiusura i dati vengono ignorati
        while(this._status !== 'closed') {
            try {
                const frame = this.reader!.next();

                if(frame === null)
                    return;

                this.receiveFrame(frame);
            } catch (error) {
                this.fail(error as Error);
            }
        }
    }

    /**
     * Funzione di supporto interna
     * Gestisce un errore avvenuto durante la lettura o la scrittura dei dati.
     * Se la causa sono dati non validi chiude la connessione, perché quelli successivi non sarebbero attendibili.
     * @param error L'errore
     */
    protected fail(error: Error): void {
        this.raise('error', error);

        if(!(error instanceof ProtocolError))
            return;

        // Se stavo già attendendo la chiusura non potrei comunque leggere la risposta
        if(this._status === 'closing')
            this.close(error.code, error.message);
        else if(this._status !== 'closed')
            this.shutdown(error.code, error.message, 0).catch((error) => this.raise('error', error));
    }

    /**
     * Funzione di supporto interna
     * Gestisce un frame
     * @param frame Il frame ricevuto
     */
    private receiveFrame({ opcode, payload }: Pick<Frame, 'opcode' | 'payload'>): void {
        // Gestione dei frame in base all'opcode
        switch(opcode) {
            case OPCODE.TEXT:
                // Non sono previsti messaggi di tipo testuale: loggo un'errore
                this.raise('error', new Error(`Received non-standard text message: ${payload.toString('utf-8')}`));
                break;

            case OPCODE.BINARY:
                // Il primo messaggio contiene i dati di handshake
                if(this._status === 'handshake') {
                    this.receiveHandshake(decodeData(payload));
                    return;
                }

                this.receiveMessage(payload);
                break;

            case OPCODE.PING:
                // La richiesta è di tipo 'Ping', rispondo con un 'Pong' con lo stesso payload
                this.send(OPCODE.PONG, payload).catch((error) => this.fail(error));
                break;

            case OPCODE.PONG:
                break;

            case OPCODE.CLOSE: {
                // La richiesta è di tipo 'Close': se sto già procedendo alla chiusura
                if(this._status === 'closing')
                    // Ignoro il pacchetto
                    return;

                // Estraggo il codice di chiusura e la ragione, se sono presenti
                const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1000;
                const reason = payload.subarray(2).toString('utf-8');

                // Invio un pacchetto di chiusura con le stesse informazioni e termino la connessione TCP
                this.shutdown(code, reason, 0).catch((error) => this.fail(error));
                break;
            }

            default:
                this.raise('error', new Error(`Received message with unsupported opcode: ${opcode}`));
        }
    }

    /**
     * Funzione di supporto interna
     * Gestisce un messaggio ricevuto dopo l'handshake
     * @param message Il messaggio ricevuto
     */
    private receiveMessage(message: Buffer): void {
        // Il primo byte contiene il tipo di messaggio
        switch(message[0]) {
            case MESSAGE.PING:
                this.receivePing(message.subarray(1));
                break;

            case MESSAGE.PONG:
                this.receivePong(message.subarray(1));
                break;

            case MESSAGE.REQUEST:
                this.receiveRequest(message);
                break;

            case MESSAGE.RESPONSE:
            case MESSAGE.FAILURE:
                this.receiveResponse(message);
                break;

            default:
                throw new ProtocolError(1002, message.length === 0 ? 'Empty message' : 'Unknown message type');
        }
    }

    /**
     * Funzione di supporto interna
     * Legge una richiesta e avvia gli handler del suo evento
     * @param message Il messaggio ricevuto
     */
    private receiveRequest(message: Buffer): void {
        const { id, eventName, payload: rawPayload } = decodeRequest(message);

        // Mi assicuro che non sia un evento gestito dalla classe
        if(RESERVED_EVENTS.includes(eventName)) {
            this.raise('error', new Error(`Received emit for a reserved event: ${eventName}`));
            return;
        }

        this.runHandlers(id, eventName, decodeData(rawPayload)).catch((error) => this.fail(error));
    }

    /**
     * Funzione di supporto interna
     * Richiama gli handler di un evento e, se necessario, invia la risposta
     * @param id L'id della richiesta; 0 se la risposta non è richiesta
     * @param eventName Il nome dell'evento
     * @param payload Il dato ricevuto con l'evento
     */
    private async runHandlers(id: number, eventName: string, payload: any): Promise<void> {
        // Se un handler fallisce, l'errore completo resta locale: chi attende la risposta sa solo che la richiesta non è riuscita
        let response: Buffer;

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

            // Se non è presente una risposta
            if(result === undefined)
                this.raise('error', new Error(`No handler returns a value for event ${eventName}, that requires a response.`));

            response = encodeResponse(id, result);
        } catch (error) {
            this.raise('error', toError(error));

            if(id === 0)
                return;

            response = encodeFailure(id);
        }

        await this.send(OPCODE.BINARY, response);
    }

    /**
     * Funzione di supporto interna
     * Consegna una risposta a chi ha effettuato la richiesta
     * @param message Il messaggio ricevuto
     */
    private receiveResponse(message: Buffer): void {
        const { id, payload } = decodeResponse(message);

        // Cerco la richiesta in sospeso
        const resolve = this.pendingRequests.get(id);

        if(resolve == undefined) {
            this.raise('error', new Error(`Received a response for id ${id} but no pending request was found`));
            return;
        }

        resolve(message[0] === MESSAGE.FAILURE ? new Error('The remote handler failed') : decodeData(payload));
    }

    /**
     * Funzione di supporto interna
     * Invia un frame
     * @param opcode Il tipo di frame da inviare
     * @param payload Il contenuto del frame
     */
    protected async send(opcode: number, payload: Buffer): Promise<void> {
        const socket = this.socket;

        // Verifico che il socket sia presente
        if(socket == undefined || this._status === 'closed')
            return;

        return new Promise<void>(
            (resolve, reject) => {
                // La promise termina quando il frame è stato consegnato al sistema operativo.
                // Se la connessione cade il callback riceve un errore, mentre l'evento "drain" non arriverebbe mai
                socket.write(encodeFrame(opcode, payload, this.masked), (error) => error != undefined ? reject(error) : resolve());
            }
        );
    }

    /**
     * Funzione di supporto interna
     * Invia un messaggio senza attendere il termine dell'invio; Un eventuale errore viene notificato con l'evento "error"
     * @param message Il messaggio da inviare
     */
    protected post(message: Buffer): void {
        this.send(OPCODE.BINARY, message).catch((error) => this.fail(error));
    }

    /**
     * Funzione di supporto interna
     * Invia i dati di handshake
     * @param data I dati da inviare
     */
    protected sendHandshake(data: any): void {
        this.post(encodeData(data));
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
     * Solleva un'evento e invia la richiesta all'altro lato della connessione
     * @param eventName Il nome dell'evento
     * @param payload Il payload da mandare con l'evento; Sarà il primo parametro della funzione richiamata
     * @param callback La funzione di callback; se presente, richiede una risposta e richiama il callback con la risposta come parametro
     * @param requestTimeout Opzionale, il tempo in ms dopo il quale considerare la richiesta in timeout
     */
    public async emit(eventName: string, payload: any, callback?: (response: any) => Promise<void> | void, requestTimeout: number = 5 * 1000): Promise<void> {
        // Mi assicuro che il websocket sia connesso
        if(this.socket == undefined || this._status !== 'open')
            throw new Error('The websocket is not connected');

        // Mi assicuro che non sia un evento gestito dalla classe
        if(RESERVED_EVENTS.includes(eventName))
            throw new Error('Cannot emit a class internal event as handshake, open, error, close or "*"');

        if(Buffer.byteLength(eventName, 'utf-8') > 255)
            throw new Error('Event name too long (max 255 bytes)');


        // Ottengo un id univoco; 0 se non è presente un callback
        const id = (callback == undefined) ? 0 : this.nextRequestId();

        // Costruisco il messaggio prima di registrare la richiesta, perché il payload potrebbe non essere convertibile in JSON
        const message = encodeRequest(id, eventName, payload);

        // Se è presente un callback
        if(callback != undefined) {
            // Imposto il timeout per sollevare un'errore nel caso non ci fosse una risposta
            const timeout = setTimeout(
                () => {
                    // Elimino la richiesta in sospeso
                    this.pendingRequests.delete(id);

                    // Richiamo il callback con un'errore
                    this.guard(() => callback(new Error('Timeout')));
                },
            requestTimeout);

            // Inserisco la richiesta in sospeso con la funzione di callback
            this.pendingRequests.set(id, (response: any) => {
                // Elimino il timeout
                clearTimeout(timeout);

                // Richiamo il callback con la risposta
                this.guard(() => callback(response));
            });
        }

        // Invio il frame
        return this.send(OPCODE.BINARY, message);
    }

    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: string, handler: (data: any) => any): void {
        // Aggiungo l'handler a quelli già presenti
        this.handlers.set(type, [...this.handlers.get(type) ?? [], handler]);
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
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
     * @internal
     * @param run La funzione da eseguire, che può restituire una promise
     */
    public guard(run: () => any): void {
        const notify = (error: unknown) => this.raise('error', toError(error));

        try {
            Promise.resolve(run()).catch(notify);
        } catch (error) {
            notify(error);
        }
    }

    /**
     * Funzione di supporto interna
     * Solleva un'evento richiamando tutti gli handler ad esso associati
     * @param type Il tipo di evento
     * @param data Il parametro da passare agli handler
     */
    protected raise(type: 'handshake', data: any): void;
    protected raise(type: 'error', data: Error): void;
    protected raise(type: 'close', data: { code: number, reason: string }): void;
    protected raise(type: string, data: any): void {
        for(const handler of this.handlers.get(type) ?? []) {
            if(type !== 'error') {
                this.guard(() => handler(data));
                continue;
            }

            // Un errore nell'evento "error" non può essere notificato con lo stesso evento, che si ripeterebbe all'infinito
            try {
                Promise.resolve(handler(data)).catch((error) => process.emitWarning(toError(error)));
            } catch (error) {
                process.emitWarning(toError(error));
            }
        }
    }
}
