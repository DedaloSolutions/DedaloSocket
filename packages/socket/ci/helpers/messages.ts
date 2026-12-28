/**
 * Costruisce i messaggi del protocollo senza usare il codice della libreria
 */
const withId = (type: number, id: number) => {
    const header = Buffer.alloc(5);
    header[0] = type;
    header.writeUInt32BE(id, 1);
    return header;
};

export const request = (id: number, eventName: string, payload: any = null) => rawRequest(id, eventName, Buffer.from(JSON.stringify(payload)));

/** Una richiesta con un payload qualunque, anche non valido */
export const rawRequest = (id: number, eventName: string, payload: Buffer | string) =>
    Buffer.concat([withId(2, id), Buffer.from([Buffer.byteLength(eventName)]), Buffer.from(eventName), Buffer.from(payload)]);

export const response = (id: number, payload: any = null) => Buffer.concat([withId(3, id), Buffer.from(JSON.stringify(payload))]);

/**
 * Legge una risposta
 */
export const readResponse = (message: Buffer) => ({ id: message.readUInt32BE(1), payload: JSON.parse(message.subarray(5).toString()) });

/**
 * Messaggi che non rispettano il protocollo e codice con il quale va chiusa la connessione
 */
export const INVALID_MESSAGES: Array<[string, Buffer, number]> = [
    ['un frame binario vuoto', Buffer.alloc(0), 1002],
    ['una richiesta troncata', Buffer.from([2, 0, 0, 0, 0]), 1002],
    ['una richiesta con il nome troncato', Buffer.from([2, 0, 0, 0, 0, 5, 97]), 1002],
    ['una risposta con l\'id troncato', Buffer.from([3, 0, 0, 0]), 1002],
    ['un errore con l\'id troncato', Buffer.from([4, 0]), 1002],
    ['un pong vuoto', Buffer.from([1]), 1002],
    ['un tipo di messaggio sconosciuto', Buffer.from([200, 1, 2]), 1002],
    ['una richiesta con un JSON non valido', rawRequest(0, 'a', '{"b":'), 1007],
    ['una richiesta con un UTF-8 non valido', rawRequest(0, 'a', Buffer.from([0x22, 0xff, 0x22])), 1007]
];
