import { Server } from 'http';
import crypto from 'crypto';
import WebsocketClientServer from './websocket-client-server.class';

export default class WebsocketServer {
    public clients: { [uuid: string]: WebsocketClientServer } = {};
    private handlers: { open?: Array<(client: WebsocketClientServer) => void> } = {};

    constructor(server: Server) {
        // Aggiungo l'evento di upgrade, per l'handshake standard tra WebSocket
        server.on('upgrade',
            (req, socket) => {
                // Creo un client e genero un uuid identificativo
                const client = WebsocketClientServer.fromUpgradeRequest(req, socket);
                const uuid = crypto.randomUUID();

                // Se la creazione del client non va a buon fine, esco dalla funzione
                if(client === null)
                    return;

                // Salvo il client
                this.clients[uuid] = client;

                // Aggiungo l'handler per rimuovere il client alla disconnessione
                client.on('close',
                    () => {
                        // Rimuovo il client
                        delete this.clients[uuid];
                    }
                )

                // Sollevo l'evento per il websocket appena connesso
                this.raise('open', client);
            }
            
        )
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'open', handler: (client: WebsocketClientServer) => void): void {
        // Mi assicuro che l'array sia inizializzato
        if(this.handlers[type] == undefined)
            this.handlers[type] = [];

        // Aggiungo l'handler all'oggetto
        this.handlers[type].push(handler as any);
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
    public off(type: 'open', handler: (client: WebsocketClientServer) => void): void {
        // Se non è presente un handler da eliminare
        if(handler == undefined) {
            // Rimuovo tutti gli handler del tipo specificato
            this.handlers[type] = [];

            // Esco dalla funzione
            return;
        }

        // Estrapolo gli handlers del tipo specificato
        const handlers = this.handlers[type];

        // Trovo l'indice dell'handler
        const index = (handlers ?? []).findIndex(h => h === handler);

        // Se non l'ho trovato
        if(index === -1)
            throw new Error(`Attempted to remove an handler for ${type} event type but it wasn't found`);

        // Rimuovo l'handler
        handlers!.splice(index, 1);
    }

    /**
     * Funzione di supporto interna
     * Solleva un'evento richiamando tutti gli handler ad esso associati
     * @param type Il tipo di evento
     * @param data Il parametro da passare agli handler
     */
    private raise(type: 'open', client: WebsocketClientServer): void {
        // Estrapolo gli handlers del tipo specificato
        const handlers = (this.handlers[type] ?? []);

        // Per ogni handler, lo richiamo con il testo specificato
        for(const handler of handlers) {
            // Richiamo l'handler
            handler(client as any);
        }
    }
}