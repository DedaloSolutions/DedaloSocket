/**
 * Costruisce i messaggi del protocollo senza usare il codice della libreria
 */
export const request = (id: number, eventName: string, payload: any = null) =>
    Buffer.concat([Buffer.from([2, id, Buffer.byteLength(eventName)]), Buffer.from(eventName), Buffer.from(JSON.stringify(payload))]);

export const response = (id: number, payload: any = null) => Buffer.concat([Buffer.from([3, id]), Buffer.from(JSON.stringify(payload))]);

/**
 * Legge una risposta
 */
export const readResponse = (message: Buffer) => ({ id: message[1], payload: JSON.parse(message.subarray(2).toString()) });
