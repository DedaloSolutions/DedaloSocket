import { IncomingMessage, Server as ServerHTTP } from 'http';
import crypto from 'crypto';
import Socket, { HandshakeResult, SocketOptions } from './socket.class';

/** Le opzioni applicate ad ogni connessione */
export type ServerOptions = SocketOptions;

type HandshakeHandler = (handshakeData: any, req: IncomingMessage) => HandshakeResult;
type ConnectionHandler = (uuid: string, client: Socket, handshakeData: any) => Promise<void> | void;

export default class Server {
    public sockets: { [uuid: string]: Socket } = {};
    private handlers: { handshake: HandshakeHandler[], connection: ConnectionHandler[] } = { handshake: [], connection: [] };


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

                // Gli handler dell'evento "handshake" possono rifiutare la connessione, in base ai dati o alla richiesta HTTP
                client.on('handshake', (handshakeData) => this.verify(handshakeData, req));

                // Quando la connessione è completa sollevo l'evento
                client.on('open',
                    () => {
                        // Un errore in un handler viene notificato con l'evento "error" del socket e non impedisce di richiamare gli altri
                        for(const handler of this.handlers.connection)
                            client.guard(() => handler(uuid, client, client.handshake));
                    }
                );

                // Aggiungo l'handler per rimuovere il client alla disconnessione
                client.on('close',
                    () => {
                        // Rimuovo il client
                        delete this.sockets[uuid];
                    }
                );
            }
        )
    }

    /**
     * Funzione di supporto interna
     * Richiama gli handler dell'evento "handshake"
     * @param handshakeData I dati inviati dal client
     * @param req La richiesta HTTP di upgrade
     * @returns false se almeno un handler ha restituito false
     */
    private async verify(handshakeData: any, req: IncomingMessage): Promise<boolean> {
        for(const handler of this.handlers.handshake)
            if(await handler(handshakeData, req) === false)
                return false;

        return true;
    }


    /**
     * Aggiunge un handler ad un dato evento
     * @param type Il tipo di evento:
     *             - "handshake", sollevato quando un client invia i suoi dati; Se un handler restituisce false, anche tramite una promise, la connessione viene rifiutata
     *             - "connection", sollevato quando la connessione è stata accettata e il socket è utilizzabile
     * @param handler La funzione da richiamare all'emmissione dell'evento
     */
    public on(type: 'handshake', handler: HandshakeHandler): void;
    public on(type: 'connection', handler: ConnectionHandler): void;
    public on(type: 'handshake' | 'connection', handler: HandshakeHandler | ConnectionHandler): void {
        // Creo una copia, per non alterare un'eventuale iterazione in corso
        this.handlers = { ...this.handlers, [type]: [...this.handlers[type], handler] };
    }

    /**
     * Rimuove un handler da un dato evento
     * @param type Il tipo di evento
     * @param handler La funzione da rimuovere o, se non specificata, rimuove tutti gli handler
     */
    public off(type: 'handshake', handler?: HandshakeHandler): void;
    public off(type: 'connection', handler?: ConnectionHandler): void;
    public off(type: 'handshake' | 'connection', handler?: HandshakeHandler | ConnectionHandler): void {
        const handlers: Array<HandshakeHandler | ConnectionHandler> = this.handlers[type];

        // Se è presente un handler da eliminare, mi assicuro che esista
        if(handler != undefined && !handlers.includes(handler))
            throw new Error(`Attempted to remove an handler for ${type} event type but it wasn't found`);

        // Rimuovo l'handler o, se non è specificato, tutti; Se è stato aggiunto più volte ne rimuovo solo uno
        const index = handler == undefined ? -1 : handlers.indexOf(handler);
        this.handlers = { ...this.handlers, [type]: handler == undefined ? [] : handlers.filter((_, i) => i !== index) };
    }
}
