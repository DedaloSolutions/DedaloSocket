import ByteQueue from './byte-queue.class';
import ProtocolError from './protocol-error';
import { Frame, OPCODE, decodeFrame, isControl } from './frame';

/**
 * Ricompone i messaggi a partire dai dati di una connessione TCP, che possono contenere una parte di un frame, uno o più di uno.
 * Un messaggio, a sua volta, può essere diviso in più frame
 */
export default class FrameReader {
    private queue: ByteQueue = new ByteQueue();

    // Il messaggio frammentato in corso: il tipo, indicato dal primo frame, e il contenuto ricevuto finora
    private fragmentsOpcode: number | null = null;
    private fragments: ByteQueue = new ByteQueue();


    /**
     * @param maxPayload La dimensione massima di un messaggio, in byte
     * @param expectMask Se i frame ricevuti devono essere mascherati
     */
    constructor(private readonly maxPayload: number, private readonly expectMask?: boolean) {}

    /**
     * Aggiunge i dati appena ricevuti
     */
    public push(data: Buffer): void {
        this.queue.push(data);
    }

    /**
     * Estrae il prossimo messaggio o frame di controllo
     * @returns Il tipo e il contenuto, o null se non è ancora arrivato per intero
     * @throws ProtocolError se i dati non sono validi; I successivi non sono più leggibili
     */
    public next(): Pick<Frame, 'opcode' | 'payload'> | null {
        for(;;) {
            // Il limite vale per l'intero messaggio, quindi tolgo ciò che è già stato ricevuto
            const frame = decodeFrame(this.queue.pending, this.maxPayload - this.fragments.pending.length, this.expectMask);

            if(frame === null)
                return null;

            this.queue.discard(frame.size);

            // Un frame di controllo è sempre completo e non altera il messaggio in corso
            if(isControl(frame.opcode))
                return frame;

            // Una continuazione è valida solo se c'è un messaggio in corso, un nuovo messaggio solo se non c'è
            if((frame.opcode === OPCODE.CONTINUATION) !== (this.fragmentsOpcode !== null))
                throw new ProtocolError(1002, 'Unexpected fragment');

            if(this.fragmentsOpcode === null) {
                if(frame.fin)
                    return frame;

                this.fragmentsOpcode = frame.opcode;
            }

            this.fragments.push(frame.payload);

            // Se era l'ultimo frammento, il messaggio è completo
            if(frame.fin) {
                const message = { opcode: this.fragmentsOpcode, payload: Buffer.from(this.fragments.pending) };

                this.fragments.discard(message.payload.length);
                this.fragmentsOpcode = null;

                return message;
            }
        }
    }
}
