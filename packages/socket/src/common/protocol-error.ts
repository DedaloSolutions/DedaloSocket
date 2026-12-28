/**
 * Errore causato da dati ricevuti che non rispettano il protocollo; Comporta la chiusura della connessione
 */
export default class ProtocolError extends Error {
    /**
     * @param code Il codice con il quale chiudere la connessione
     * @param message La descrizione dell'errore, inviata anche all'altro lato come ragione della chiusura
     */
    constructor(public readonly code: number, message: string) {
        super(message);
        this.name = 'ProtocolError';
    }
}
