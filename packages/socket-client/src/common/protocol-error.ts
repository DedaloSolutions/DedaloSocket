/**
 * Errore causato da dati ricevuti che non rispettano il protocollo; Comporta la chiusura della connessione
 */
export default class ProtocolError extends Error {
    /**
     * @param code Il codice con il quale chiudere la connessione.
     *             Un browser non può usare quelli della RFC 6455, quindi 1002 e 1007 diventano 4002 e 4007
     * @param message La descrizione dell'errore, inviata anche al server come ragione della chiusura
     */
    constructor(public readonly code: number, message: string) {
        super(message);
        this.name = 'ProtocolError';
    }
}
