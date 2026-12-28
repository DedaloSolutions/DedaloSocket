import crypto from 'crypto';
import ProtocolError from './protocol-error';

/**
 * Gli opcode previsti dalla RFC 6455
 */
export const OPCODE = {
    CONTINUATION: 0x0,
    TEXT: 0x1,
    BINARY: 0x2,
    CLOSE: 0x8,
    PING: 0x9,
    PONG: 0xA
} as const;

const SUPPORTED_OPCODES: number[] = Object.values(OPCODE);

/**
 * Indica se è un frame di controllo (chiusura, ping o pong), che può arrivare anche tra i frammenti di un messaggio
 */
export const isControl = (opcode: number) => opcode >= 0x8;

export interface Frame {
    fin: boolean;       // Indica se è l'ultimo frame del messaggio
    opcode: number;     // Il tipo di frame
    masked: boolean;    // Indica se il payload era mascherato
    payload: Buffer;    // Il contenuto, già privo di maschera
    size: number;       // I byte occupati dall'intero frame, header compreso
}

/**
 * Applica la maschera ad un payload; Applicandola una seconda volta si ottiene il payload originale
 * @param payload Il payload, che non viene modificato
 * @param mask La maschera, di 4 byte
 */
export function applyMask(payload: Buffer, mask: Buffer): Buffer {
    const result = Buffer.allocUnsafe(payload.length);

    for(let i = 0; i < payload.length; i++)
        result[i] = payload[i] ^ mask[i % 4];

    return result;
}

/**
 * Costruisce un frame websocket
 * @param opcode Il tipo di frame
 * @param payload Il contenuto del frame
 * @param masked Indica se mascherare il payload, come richiesto ai client
 */
export function encodeFrame(opcode: number, payload: Buffer, masked: boolean = false): Buffer {
    // Il secondo byte contiene il bit di MASK e la lunghezza del payload
    const maskBit = masked ? 0x80 : 0;
    let header: Buffer;

    if(payload.length < 126) {
        header = Buffer.from([0, maskBit | payload.length]);
    } else if(payload.length < 65536) {
        header = Buffer.from([0, maskBit | 126, 0, 0]);
        header.writeUInt16BE(payload.length, 2);
    } else {
        header = Buffer.from([0, maskBit | 127, 0, 0, 0, 0, 0, 0, 0, 0]);

        header.writeBigUInt64BE(BigInt(payload.length), 2);
    }

    // Il primo byte contiene il bit di FIN, che indica che il messaggio termina con questo frame, e l'opcode
    header[0] = 0x80 | opcode;

    // Se la maschera non è richiesta, il payload viene inviato così com'è
    if(!masked)
        return Buffer.concat([header, payload]);

    const mask = crypto.randomBytes(4);
    return Buffer.concat([header, mask, applyMask(payload, mask)]);
}

/**
 * Legge il frame websocket che si trova all'inizio di un buffer
 * @param data I dati in arrivo
 * @param maxPayload La dimensione massima del payload, in byte; Non riguarda i frame di controllo, che hanno un limite proprio
 * @param expectMask Se i frame devono essere mascherati, come quelli dei client, o non devono esserlo, come quelli dei server; Se assente non viene controllato
 * @returns Il frame, con una copia del payload, o null se i dati non lo contengono per intero
 */
export function decodeFrame(data: Buffer, maxPayload: number = Infinity, expectMask?: boolean): Frame | null {
    if(data.length < 2)
        return null;

    // Il primo byte contiene il bit di FIN e l'opcode
    const fin = (data[0] & 0x80) !== 0;
    const opcode = data[0] & 0x0F;

    // Il secondo byte contiene il bit di MASK e la lunghezza del payload
    const masked = (data[1] & 0x80) !== 0;
    let payloadLength = data[1] & 0x7F;
    let offset = 2;

    // I bit riservati sono usati solo dalle estensioni, che non sono supportate
    if((data[0] & 0x70) !== 0)
        throw new ProtocolError(1002, 'Unexpected reserved bits');

    if(!SUPPORTED_OPCODES.includes(opcode))
        throw new ProtocolError(1002, 'Unknown opcode');

    if(expectMask !== undefined && masked !== expectMask)
        throw new ProtocolError(1002, expectMask ? 'Frames must be masked' : 'Frames must not be masked');

    // Verifico che l'header sia completo
    const headerLength = 2 + (payloadLength === 126 ? 2 : payloadLength === 127 ? 8 : 0) + (masked ? 4 : 0);

    if(data.length < headerLength)
        return null;

    // Determino la lunghezza effettiva del payload
    if(payloadLength === 126) {
        payloadLength = data.readUInt16BE(offset);
        offset += 2;
    } else if(payloadLength === 127) {
        payloadLength = Number(data.readBigUInt64BE(offset));
        offset += 8;
    }

    // Controllo la lunghezza dichiarata prima di accumulare i dati, altrimenti l'altro lato potrebbe esaurire la memoria
    if(isControl(opcode)) {
        // Un frame di controllo dev'essere breve e non può essere diviso
        if(!fin || payloadLength > 125)
            throw new ProtocolError(1002, 'Invalid control frame');
    } else if(payloadLength > maxPayload)
        throw new ProtocolError(1009, 'Message too big');

    // Estraggo la maschera, se presente
    const mask = masked ? data.subarray(offset, offset + 4) : undefined;

    if(mask != undefined)
        offset += 4;

    const size = offset + payloadLength;

    // Verifico che il payload sia completo
    if(data.length < size)
        return null;

    // Estraggo il payload e rimuovo la maschera
    const payload = data.subarray(offset, size);

    return { fin, opcode, masked, payload: mask != undefined ? applyMask(payload, mask) : Buffer.from(payload), size };
}
