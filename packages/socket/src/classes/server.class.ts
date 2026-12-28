import { Server as ServerHTTP } from 'http';
import crypto from 'crypto';
import Socket, { SocketOptions } from './socket.class';

/** Le opzioni applicate ad ogni connessione */
export type ServerOptions = SocketOptions;

export default class Server {
    public sockets: { [uuid: string]: Socket } = {};
    private handlers: { connection?: Array<(uuid: string, client: Socket, handshakeData: any) => Promise<void> | void> } = {};


    /**
     * @param options Opzionale. Le opzioni applicate ad ogni connessione
     */
    constructor(private readonly options: ServerOptions = {}) {}

    /**
     * Si mette in ascolto delle richieste di upgrade
     * @param server Il server HTTP o HTTPS
     */
    listen(server: ServerHTTP) {
        // Aggiungo l'evento di upgrade, per l'handshake standard tra WebSocket
        server.on('upgrade',
            (req, socket, head) => {
                // Se insieme alla richiesta sono arrivati altri dati, li rimetto in coda per farli leggere al client
                if(head.length > 0)
                    socket.unshift(head);

                // Creo un client e genero un uuid identificativo
                const client = Socket.fromUpgradeRequest(req, socket, this.options);
                const uuid = crypto.randomUUID();

                // Se la creazione del client non va a buon fine, esco dalla funzione
                if(client === null)
                    return;

                // Salvo il client
                this.sockets[uuid] = client;

                // Aggiungo l'handler per sollevare l'evento della connessione all'handshake
                client.on('handshake',
                    (handshakeData) => {
                        // Sollevo l'evento per il websocket appena connesso
                        this.raise('connection', [uuid, client, handshakeData]);
                    }
                )

                // Aggiungo l'handler per rimuovere il client alla disconnessione
                client.on('close',
                    () => {
                        // Rimuovo il client
                        delete this.sockets[uuid];
                    }
                )
            }

        )
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'connection', handler: (uuid: string, client: Socket, handshakeData: any) => Promise<void> | void): void {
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
    public off(type: 'connection', handler: (uuid: string, client: Socket, handshakeData: any) => Promise<void> | void): void {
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
    private raise(type: 'connection', [uuid, client, handshakeData]: [string, Socket, any]): void {
        // Un errore in un handler viene notificato con l'evento "error" del socket e non impedisce di richiamare gli altri
        for(const handler of this.handlers[type] ?? [])
            client.guard(() => handler(uuid, client, handshakeData));
    }
}