import ProtocolError from './protocol-error';

// Il formato dei messaggi dev'essere allineato a quello di packages/socket/src/common/message.ts

/**
 * I tipi di messaggio scambiati dopo l'handshake; Ognuno viaggia in un messaggio WebSocket binario ed è indicato dal primo byte
 */
export const MESSAGE = {
    PING: 0,
    PONG: 1,
    REQUEST: 2,
    RESPONSE: 3,
    FAILURE: 4
} as const;

/**
 * L'id più alto, che occupa 4 byte
 */
export const MAX_ID = 0xffffffff;

// Tipo (1 byte) e id (4 byte), presenti in richieste e risposte
const HEADER_LENGTH = 5;

/**
 * I nomi degli eventi gestiti dalla classe, che non possono essere usati per le richieste
 */
export const RESERVED_EVENTS = ['handshake', 'open', 'error', 'close', '*'];

/**
 * Unisce più parti in un unico messaggio
 * @param parts Le parti da unire
 */
export function concat(...parts: Array<Uint8Array | number[]>): Uint8Array<ArrayBuffer> {
    const result = new Uint8Array(parts.reduce((length, part) => length + part.length, 0));
    let offset = 0;

    for(const part of parts) {
        result.set(part, offset);
        offset += part.length;
    }

    return result;
}

/**
 * Converte un dato in un Uint8Array contenente il suo JSON
 * @param data Il dato da codificare; undefined, che non è rappresentabile, diventa null
 */
export function encodeData(data: any): Uint8Array<ArrayBuffer> {
    return new TextEncoder().encode(JSON.stringify(data) ?? 'null');
}

/**
 * Ottiene il dato originale a partire dall'Uint8Array contenente il suo JSON
 * @param data L'Uint8Array da decodificare
 */
export function decodeData(data: Uint8Array): any {
    try {
        return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data));
    } catch {
        throw new ProtocolError(4007, 'Invalid JSON');
    }
}

/**
 * Verifica che un messaggio contenga almeno i byte richiesti
 * @param message Il messaggio ricevuto
 * @param length Il numero minimo di byte
 */
function assertLength(message: Uint8Array, length: number): void {
    if(message.length < length)
        throw new ProtocolError(4002, 'Truncated message');
}

/**
 * Costruisce la parte iniziale di richieste e risposte: tipo (1 byte) e id (4 byte, big endian)
 */
function encodeHeader(type: number, id: number): Uint8Array {
    const header = new Uint8Array(HEADER_LENGTH);

    header[0] = type;
    new DataView(header.buffer).setUint32(1, id);

    return header;
}

/**
 * Legge l'id di una richiesta o di una risposta
 */
function decodeId(message: Uint8Array): number {
    return new DataView(message.buffer, message.byteOffset, message.byteLength).getUint32(1);
}

/**
 * Costruisce una richiesta: tipo (1 byte), id (4 byte), lunghezza del nome (1 byte), nome dell'evento, payload
 * @param id L'id della richiesta; 0 se non serve una risposta
 * @param eventName Il nome dell'evento
 * @param payload Il dato da inviare con l'evento
 */
export function encodeRequest(id: number, eventName: string, payload: any): Uint8Array<ArrayBuffer> {
    const name = new TextEncoder().encode(eventName);

    return concat(encodeHeader(MESSAGE.REQUEST, id), [name.length], name, encodeData(payload));
}

/**
 * Legge una richiesta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeRequest(message: Uint8Array): { id: number, eventName: string, payload: Uint8Array } {
    assertLength(message, HEADER_LENGTH + 1);

    const nameStart = HEADER_LENGTH + 1;
    const nameEnd = nameStart + message[HEADER_LENGTH];

    assertLength(message, nameEnd);

    return { id: decodeId(message), eventName: new TextDecoder().decode(message.subarray(nameStart, nameEnd)), payload: message.subarray(nameEnd) };
}

/**
 * Costruisce una risposta: tipo (1 byte), id della richiesta (4 byte), payload
 * @param id L'id della richiesta alla quale si risponde
 * @param payload Il dato da inviare come risposta
 */
export function encodeResponse(id: number, payload: any): Uint8Array<ArrayBuffer> {
    return concat(encodeHeader(MESSAGE.RESPONSE, id), encodeData(payload));
}

/**
 * Legge una risposta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeResponse(message: Uint8Array): { id: number, payload: Uint8Array } {
    assertLength(message, HEADER_LENGTH);

    return { id: decodeId(message), payload: message.subarray(HEADER_LENGTH) };
}

/**
 * Costruisce la risposta ad una richiesta il cui handler è fallito: tipo (1 byte), id della richiesta (4 byte).
 * Non contiene dettagli sull'errore, che potrebbero rivelare informazioni interne
 * @param id L'id della richiesta alla quale si risponde
 */
export function encodeFailure(id: number): Uint8Array<ArrayBuffer> {
    return concat(encodeHeader(MESSAGE.FAILURE, id));
}
