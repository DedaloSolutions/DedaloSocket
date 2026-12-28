import ProtocolError from './protocol-error';

/**
 * I tipi di messaggio scambiati dopo l'handshake; Ognuno viaggia in un messaggio websocket binario ed è indicato dal primo byte
 */
export const MESSAGE = {
    PING: 0,
    PONG: 1,
    REQUEST: 2,
    RESPONSE: 3,
    FAILURE: 4
} as const;

/**
 * I nomi degli eventi gestiti dalle classi, che non possono essere usati per le richieste
 */
export const RESERVED_EVENTS = ['handshake', 'open', 'error', 'close', '*'];

/**
 * Converte un dato in un Buffer contenente il suo JSON
 * @param data Il dato da codificare; undefined, che non è rappresentabile, diventa null
 */
export function encodeData(data: any): Buffer {
    return Buffer.from(JSON.stringify(data) ?? 'null', 'utf-8');
}

/**
 * Ottiene il dato originale a partire dal Buffer contenente il suo JSON
 * @param data Il Buffer da decodificare
 */
export function decodeData(data: Buffer): any {
    try {
        return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data));
    } catch {
        throw new ProtocolError(1007, 'Invalid JSON');
    }
}

/**
 * Verifica che un messaggio contenga almeno i byte richiesti
 * @param message Il messaggio ricevuto
 * @param length Il numero minimo di byte
 */
function assertLength(message: Buffer, length: number): void {
    if(message.length < length)
        throw new ProtocolError(1002, 'Truncated message');
}

/**
 * Costruisce una richiesta: tipo (1 byte), id (1 byte), lunghezza del nome (1 byte), nome dell'evento, payload
 * @param id L'id della richiesta; 0 se non serve una risposta
 * @param eventName Il nome dell'evento
 * @param payload Il dato da inviare con l'evento
 */
export function encodeRequest(id: number, eventName: string, payload: any): Buffer {
    const name = Buffer.from(eventName, 'utf-8');

    return Buffer.concat([Buffer.from([MESSAGE.REQUEST, id, name.length]), name, encodeData(payload)]);
}

/**
 * Legge una richiesta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeRequest(message: Buffer): { id: number, eventName: string, payload: Buffer } {
    assertLength(message, 3);

    const id = message.readUInt8(1);
    const nameEnd = 3 + message.readUInt8(2);

    assertLength(message, nameEnd);

    return { id, eventName: message.subarray(3, nameEnd).toString('utf-8'), payload: message.subarray(nameEnd) };
}

/**
 * Costruisce una risposta: tipo (1 byte), id della richiesta (1 byte), payload
 * @param id L'id della richiesta alla quale si risponde
 * @param payload Il dato da inviare come risposta
 */
export function encodeResponse(id: number, payload: any): Buffer {
    return Buffer.concat([Buffer.from([MESSAGE.RESPONSE, id]), encodeData(payload)]);
}

/**
 * Legge una risposta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeResponse(message: Buffer): { id: number, payload: Buffer } {
    assertLength(message, 2);

    return { id: message.readUInt8(1), payload: message.subarray(2) };
}

/**
 * Costruisce la risposta ad una richiesta il cui handler è fallito: tipo (1 byte), id della richiesta (1 byte).
 * Non contiene dettagli sull'errore, che potrebbero rivelare informazioni interne
 * @param id L'id della richiesta alla quale si risponde
 */
export function encodeFailure(id: number): Buffer {
    return Buffer.from([MESSAGE.FAILURE, id]);
}
