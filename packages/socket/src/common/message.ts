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
 * L'id più alto, che occupa 4 byte
 */
export const MAX_ID = 0xffffffff;

// Tipo (1 byte) e id (4 byte), presenti in richieste e risposte
const HEADER_LENGTH = 5;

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
 * Costruisce la parte iniziale di richieste e risposte: tipo (1 byte) e id (4 byte, big endian)
 */
function encodeHeader(type: number, id: number): Buffer {
    const header = Buffer.alloc(HEADER_LENGTH);

    header.writeUInt8(type, 0);
    header.writeUInt32BE(id, 1);

    return header;
}

/**
 * Costruisce una richiesta: tipo (1 byte), id (4 byte), lunghezza del nome (1 byte), nome dell'evento, payload
 * @param id L'id della richiesta; 0 se non serve una risposta
 * @param eventName Il nome dell'evento
 * @param payload Il dato da inviare con l'evento
 */
export function encodeRequest(id: number, eventName: string, payload: any): Buffer {
    const name = Buffer.from(eventName, 'utf-8');

    return Buffer.concat([encodeHeader(MESSAGE.REQUEST, id), Buffer.from([name.length]), name, encodeData(payload)]);
}

/**
 * Legge una richiesta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeRequest(message: Buffer): { id: number, eventName: string, payload: Buffer } {
    assertLength(message, HEADER_LENGTH + 1);

    const id = message.readUInt32BE(1);
    const nameStart = HEADER_LENGTH + 1;
    const nameEnd = nameStart + message.readUInt8(HEADER_LENGTH);

    assertLength(message, nameEnd);

    return { id, eventName: message.subarray(nameStart, nameEnd).toString('utf-8'), payload: message.subarray(nameEnd) };
}

/**
 * Costruisce una risposta: tipo (1 byte), id della richiesta (4 byte), payload
 * @param id L'id della richiesta alla quale si risponde
 * @param payload Il dato da inviare come risposta
 */
export function encodeResponse(id: number, payload: any): Buffer {
    return Buffer.concat([encodeHeader(MESSAGE.RESPONSE, id), encodeData(payload)]);
}

/**
 * Legge una risposta; Il payload va decodificato con decodeData
 * @param message Il messaggio ricevuto
 */
export function decodeResponse(message: Buffer): { id: number, payload: Buffer } {
    assertLength(message, HEADER_LENGTH);

    return { id: message.readUInt32BE(1), payload: message.subarray(HEADER_LENGTH) };
}

/**
 * Costruisce la risposta ad una richiesta il cui handler è fallito: tipo (1 byte), id della richiesta (4 byte).
 * Non contiene dettagli sull'errore, che potrebbero rivelare informazioni interne
 * @param id L'id della richiesta alla quale si risponde
 */
export function encodeFailure(id: number): Buffer {
    return encodeHeader(MESSAGE.FAILURE, id);
}
