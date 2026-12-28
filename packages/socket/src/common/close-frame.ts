import ProtocolError from './protocol-error';

// Un frame di controllo contiene al massimo 125 byte, 2 dei quali occupati dal codice
const MAX_REASON_LENGTH = 123;

/**
 * Indica se un codice può comparire in un frame di chiusura.
 * 1004, 1005, 1006 e 1015 sono riservati, da 1016 a 2999 non sono assegnati, da 3000 a 4999 sono a disposizione di librerie e applicazioni
 */
function isValidCode(code: number): boolean {
    return Number.isInteger(code) && ((code >= 1000 && code <= 1014 && ![1004, 1005, 1006].includes(code)) || (code >= 3000 && code <= 4999));
}

/**
 * Costruisce il contenuto di un frame di chiusura: codice (2 byte) e ragione
 * @param code Il codice di stato
 * @param reason La ragione, al massimo 123 byte in UTF-8
 * @throws RangeError se il codice o la ragione non sono validi
 */
export function encodeClose(code: number, reason: string): Buffer {
    if(!isValidCode(code))
        throw new RangeError(`Invalid close code: ${code}`);

    const reasonBuffer = Buffer.from(reason, 'utf-8');

    if(reasonBuffer.length > MAX_REASON_LENGTH)
        throw new RangeError(`The close reason is too long (max ${MAX_REASON_LENGTH} bytes)`);

    const codeBuffer = Buffer.alloc(2);
    codeBuffer.writeUInt16BE(code, 0);

    return Buffer.concat([codeBuffer, reasonBuffer]);
}

/**
 * Legge il contenuto di un frame di chiusura; Se è vuoto la chiusura è considerata normale
 * @param payload Il contenuto del frame
 */
export function decodeClose(payload: Buffer): { code: number, reason: string } {
    if(payload.length === 0)
        return { code: 1000, reason: '' };

    if(payload.length === 1 || !isValidCode(payload.readUInt16BE(0)))
        throw new ProtocolError(1002, 'Invalid close code');

    try {
        return { code: payload.readUInt16BE(0), reason: new TextDecoder('utf-8', { fatal: true }).decode(payload.subarray(2)) };
    } catch {
        throw new ProtocolError(1007, 'Invalid close reason');
    }
}
